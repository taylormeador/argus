use rand::RngExt;
use rand::SeedableRng;
use rand::rngs::StdRng;
use rand::seq::IteratorRandom;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::{Duration, Instant};
use tracing::{debug, error, info};

const PROTOCOL_PERIOD: Duration = Duration::from_millis(1000);
const PING_TIMEOUT: Duration = Duration::from_millis(75);
const PROBING_SUBGROUP_SIZE: usize = 3;
const PIGGYBACK_LAMBDA: u32 = 4;

type ProtocolSequence = u64;

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq)]
pub struct PingReq {
    seq: ProtocolSequence,
    target: Peer,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq)]
pub struct MembershipUpdate {
    address: SocketAddr,
    is_member: bool, // true = added, false = removed
    #[serde(skip)] // local bookkeeping only. decodes as 0
    piggyback_count: u32, // count of piggyback messages this update was included in
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq)]
pub enum Message {
    Ping(ProtocolSequence),
    Ack(ProtocolSequence),
    PingReq(PingReq),
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Envelope {
    message: Message,
    piggyback: Vec<MembershipUpdate>,
}

#[derive(Debug, PartialEq)]
pub struct Outgoing {
    pub to: Peer,
    pub envelope: Envelope,
}

#[derive(Debug, PartialEq)]
pub struct Incoming {
    pub from: Peer,
    pub envelope: Envelope,
}

// TODO constructor? maybe this is just an alias?
#[derive(Serialize, Deserialize, Copy, Clone, PartialEq, Debug)]
pub struct Peer {
    pub address: SocketAddr,
}

#[derive(Copy, Clone, Debug)]
struct ProtocolPing {
    peer: Peer,
    ping_sequence: u64,             // this node's ping_sequence
    req: Option<Peer>,              // If no peer requested the ping, it was us
    req_ping_sequence: Option<u64>, // the ping_sequence of the node who requested the ping
    ack: bool,
}

pub struct Node {
    advertised_address: SocketAddr,
    protocol_period: Duration,
    protocol_start: Instant,
    ping_sequence: u64, // incremented each time a ping is sent, direct or on behalf of another peer
    protocol_pings: Vec<ProtocolPing>, // the peers that we pinged this period
    members: Vec<Peer>, // piggyback in equal amounts from each list of members
    membership_updates: BTreeMap<SocketAddr, MembershipUpdate>, // buffer of recent updates to membership list
    rng: StdRng,
}

impl Node {
    pub fn new(advertised_address: SocketAddr, now: Instant, seed: u64, peers: Vec<Peer>) -> Self {
        let rng = StdRng::seed_from_u64(seed);
        Node {
            advertised_address,
            protocol_period: PROTOCOL_PERIOD,
            protocol_start: now,
            ping_sequence: 0,
            protocol_pings: Vec::new(),
            members: peers,
            membership_updates: BTreeMap::new(),
            rng,
        }
    }

    pub fn members(&self) -> &[Peer] {
        &self.members
    }

    pub fn handle_time(&mut self, i: Instant) -> Vec<Outgoing> {
        let elapsed = i - self.protocol_start;
        // If the protocol has ended, handle unacked ping and start the new protocol
        if elapsed > self.protocol_period {
            debug!("protocol_period ended");
            // The first ping is always our direct probe
            if let Some(ping) = self.protocol_pings.first() {
                if !ping.ack {
                    for i in 0..self.members.len() {
                        if self.members[i].address == ping.peer.address {
                            // TODO suspicion protocol
                            info!("member suspected: {}", ping.peer.address);
                            self.members.swap_remove(i);

                            self.membership_updates.insert(
                                ping.peer.address,
                                MembershipUpdate {
                                    address: ping.peer.address,
                                    is_member: false,
                                    piggyback_count: 0,
                                },
                            );
                            break;
                        }
                    }
                }
            }

            // Start new protocol
            self.protocol_start = self.protocol_start + self.protocol_period; // TODO what if we are really slow/behind?
            self.ping_sequence = self.ping_sequence + 1;
            self.protocol_pings = Vec::new();

            // Ping a random peer, if one exists
            if let Some(random_peer) = self.get_random_peer() {
                let random_ping = ProtocolPing {
                    peer: random_peer,
                    ping_sequence: self.ping_sequence,
                    req: None,
                    req_ping_sequence: None,
                    ack: false,
                };
                self.protocol_pings.push(random_ping);

                let payload = Outgoing {
                    to: random_peer,
                    envelope: Envelope {
                        message: Message::Ping(self.ping_sequence),
                        piggyback: self.get_piggyback(),
                    },
                };
                return vec![payload];
            }
        }
        // If elapsed is greater than ping timeout, we send PingReq to up to k members if we haven't already.
        // self.protocol_pings.len() should be either `1` or `1 + min(PROBING_SUBGROUP_SIZE, self.members.len())`
        // This is because the first item is always populated immediately when a new protocol starts.
        // Later in the protocol, we would check here that it's `1` and then add k more pings.
        if elapsed > PING_TIMEOUT && self.protocol_pings.len() == 1 && !self.protocol_pings[0].ack {
            debug!("ping timed out for {:?}", self.protocol_pings[0].peer);
            let k = std::cmp::min(PROBING_SUBGROUP_SIZE, self.members.len());
            // TODO dont target the suspected node
            let subgroup = self.members.iter().copied().sample(&mut self.rng, k);
            let mut pings = Vec::new();
            for peer in subgroup {
                self.ping_sequence = self.ping_sequence + 1;
                let ping = ProtocolPing {
                    peer: peer.clone(),
                    ping_sequence: self.ping_sequence,
                    req: None,
                    req_ping_sequence: None,
                    ack: false,
                };
                self.protocol_pings.push(ping);

                let ping_req = PingReq {
                    target: self.protocol_pings[0].peer,
                    seq: self.protocol_pings[0].ping_sequence,
                };
                let payload = Outgoing {
                    to: peer.clone(),
                    envelope: Envelope {
                        message: Message::PingReq(ping_req),
                        piggyback: self.get_piggyback(),
                    },
                };
                pings.push(payload);
            }
            return pings;
        }
        return Vec::new();
    }

    pub fn handle_message(&mut self, incoming: Incoming) -> Option<Outgoing> {
        match incoming.envelope.message {
            Message::Ping(seq) => {
                self.handle_incoming_piggyback(&incoming);
                self.add_member_if_not_exists(&incoming);

                return Some(Outgoing {
                    to: incoming.from,
                    envelope: Envelope {
                        message: Message::Ack(seq),
                        piggyback: self.get_piggyback(),
                    },
                });
            }
            Message::Ack(seq) => {
                self.handle_incoming_piggyback(&incoming);
                self.add_member_if_not_exists(&incoming); // TODO what if this is a late packet

                // The Ack could be from a node we probed either directly or indirectly.
                // It could also be from a sequence other than the one it was created in.
                // We need to find the ProtocolPing info associated with this sequence since we have a unique sequence for every ping we have sent.
                // If it was a direct probe, we update our state.
                // If it was indirect, we forward the Ack to the requestor.
                for ping in &mut self.protocol_pings {
                    if ping.ping_sequence == seq {
                        // This is a valid Ack
                        if let Some(requestor) = ping.req {
                            // This ping was requested by a peer, forward it to them
                            // ping.req_ping_sequence should never be None here since we always store the requestor and their sequence in the ping
                            if let Some(req_ping_sequence) = ping.req_ping_sequence {
                                let payload = Outgoing {
                                    to: requestor,
                                    envelope: Envelope {
                                        message: Message::Ack(req_ping_sequence),
                                        piggyback: self.get_piggyback(),
                                    },
                                };
                                return Some(payload);
                            }
                        } else {
                            // This ping was sent by us, update our internal state
                            ping.ack = true;
                        }
                    }
                }
                None
            }
            Message::PingReq(req) => {
                self.handle_incoming_piggyback(&incoming);
                self.add_member_if_not_exists(&incoming);

                self.ping_sequence = self.ping_sequence + 1;
                let ping = ProtocolPing {
                    peer: req.target,
                    ping_sequence: self.ping_sequence,
                    req: Some(incoming.from),
                    req_ping_sequence: Some(req.seq),
                    ack: false,
                };
                self.protocol_pings.push(ping);

                Some(Outgoing {
                    to: req.target,
                    envelope: Envelope {
                        message: Message::Ping(self.ping_sequence),
                        piggyback: self.get_piggyback(),
                    },
                })
            }
        }
    }

    // return a random peer, if any exist
    fn get_random_peer(&mut self) -> Option<Peer> {
        if self.members.len() == 0 {
            debug!("cannot randomly select peer, none exist");
            return None;
        }
        let idx = self.rng.random_range(0..self.members.len());
        Some(self.members[idx])
    }

    // This figures out which updates to piggyback on an outgoing message and updates state accordingly
    fn get_piggyback(&mut self) -> Vec<MembershipUpdate> {
        // read self's updates into a Vec, sort, and increment the updates that are being piggybacked
        let mut values: Vec<MembershipUpdate> =
            self.membership_updates.clone().into_values().collect();
        values.sort_by_key(|update| update.piggyback_count);

        // loop through all updates checking if they need pruning, only adding up to `num_updates` to the return value.
        let num_updates = std::cmp::min(values.len(), 10); // TODO what is the upper bound for piggybacks?
        let mut piggyback = Vec::new();
        let piggyback_limit = PIGGYBACK_LAMBDA * ((self.members.len() + 1).ilog2());
        for update in values {
            match self.membership_updates.get_mut(&update.address) {
                Some(membership_update) => {
                    if membership_update.piggyback_count > piggyback_limit {
                        self.membership_updates.remove(&update.address);
                    } else if piggyback.len() < num_updates {
                        membership_update.piggyback_count = membership_update.piggyback_count + 1;
                        piggyback.push(update);
                    }
                }
                None => error!("membership update not found"), // This should never happen
            };
        }
        piggyback
    }

    // update our local state if the incoming piggyback has updates we havent seen
    fn handle_incoming_piggyback(&mut self, incoming: &Incoming) {
        for update in &incoming.envelope.piggyback {
            let peer = Peer {
                address: update.address,
            };

            // Ignore updates about ourself
            if peer.address == self.advertised_address {
                continue;
            }

            // if the update matches our current state, nothing to do
            if update.is_member && self.members.contains(&peer)
                || !update.is_member && !self.members.contains(&peer)
            {
                continue;
            }

            // TODO eventually there will be an incarnation number that we can compare
            // for now we just follow one simple rule: only accept the update if it overrides ours
            if let Some(existing_update) = self.membership_updates.get(&update.address) {
                if existing_update.is_member == update.is_member {
                    continue;
                }
            }

            // if we got here then we know this is an update we actually need to process
            self.membership_updates
                .insert(update.address, update.clone());
            if update.is_member {
                self.members.push(Peer {
                    address: update.address,
                })
            } else {
                if let Some(idx) = self
                    .members
                    .iter()
                    .position(|&x| x.address == update.address)
                {
                    self.members.remove(idx);
                }
            }
        }
    }

    fn add_member_if_not_exists(&mut self, incoming: &Incoming) {
        if !self.members.contains(&incoming.from) {
            self.members.push(incoming.from);
            self.membership_updates.insert(
                incoming.from.address,
                MembershipUpdate {
                    address: incoming.from.address,
                    is_member: true,
                    piggyback_count: 0,
                },
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NODE_A: Peer = Peer {
        address: SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 8080),
    };
    const NODE_B: Peer = Peer {
        address: SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)), 8080),
    };
    const NODE_C: Peer = Peer {
        address: SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 3)), 8080),
    };

    /// Node A, whose only peer is node B.
    fn test_node(now: Instant) -> Node {
        Node::new(NODE_A.address, now, 42, vec![NODE_B])
    }

    #[test]
    fn no_ping_before_protocol_period() {
        let t0 = Instant::now();
        let mut node = test_node(t0);

        let resp_exp = Vec::new();
        let resp = node.handle_time(t0 + Duration::from_millis(999));

        assert_eq!(resp, resp_exp);
    }

    #[test]
    fn pings_seed_after_protocol_period() {
        let t0 = Instant::now();
        let mut node = test_node(t0);

        let resp_exp = vec![Outgoing {
            to: NODE_B,
            envelope: Envelope {
                message: Message::Ping(1),
                piggyback: Vec::new(),
            },
        }];
        let resp = node.handle_time(t0 + Duration::from_millis(1001));

        assert_eq!(resp, resp_exp);
    }

    #[test]
    fn ack_when_pinged() {
        let t0 = Instant::now();
        let mut node = test_node(t0);

        let req = Incoming {
            from: NODE_B,
            envelope: Envelope {
                message: Message::Ping(7),
                piggyback: Vec::new(),
            },
        };
        let payload_exp = Outgoing {
            to: NODE_B,
            envelope: Envelope {
                message: Message::Ack(7),
                piggyback: Vec::new(),
            },
        };
        let resp = node.handle_message(req);

        assert_eq!(resp, Some(payload_exp));
    }

    #[test]
    fn sole_member_removed_after_ping_not_acked() {
        let t0 = Instant::now();
        let mut node = test_node(t0);

        // seed the ping
        let _ = node.handle_time(t0 + Duration::from_millis(1001));

        // let the period expire without ack
        let _ = node.handle_time(t0 + Duration::from_millis(2001));

        assert_eq!(node.members.len(), 0);
        assert!(node.protocol_pings.is_empty());
    }

    #[test]
    fn member_removed_after_previous_member_ack() {
        let t0 = Instant::now();
        let mut node = test_node(t0);

        // seed the ping
        let _ = node.handle_time(t0 + Duration::from_millis(1001));

        // B acks the ping
        let payload = Incoming {
            from: NODE_B,
            envelope: Envelope {
                message: Message::Ack(1),
                piggyback: Vec::new(),
            },
        };
        let _ = node.handle_message(payload);

        // seed a new ping
        let _ = node.handle_time(t0 + Duration::from_millis(2001));

        // let the period expire without ack, member is removed
        let _ = node.handle_time(t0 + Duration::from_millis(3001));

        assert_eq!(node.members.len(), 0);
    }

    #[test]
    fn add_peer_on_ping() {
        let t0 = Instant::now();
        let mut node = test_node(t0);

        let payload = Incoming {
            from: NODE_C,
            envelope: Envelope {
                message: Message::Ping(7),
                piggyback: Vec::new(),
            },
        };
        let _ = node.handle_message(payload);

        assert_eq!(node.members, vec![NODE_B, NODE_C]);
    }

    #[test]
    fn dont_duplicate_peer_on_ping() {
        let t0 = Instant::now();
        let mut node = test_node(t0);

        let payload = Incoming {
            from: NODE_C,
            envelope: Envelope {
                message: Message::Ping(7),
                piggyback: Vec::new(),
            },
        };
        let _ = node.handle_message(payload);

        let payload = Incoming {
            from: NODE_C,
            envelope: Envelope {
                message: Message::Ping(8),
                piggyback: Vec::new(),
            },
        };
        let _ = node.handle_message(payload);

        assert_eq!(node.members, vec![NODE_B, NODE_C]);
    }

    #[test]
    fn two_nodes_find_each_other() {
        // A knows about B but B should find out about A
        let t0 = Instant::now();
        let mut node_a = test_node(t0);
        let mut node_b = Node::new(NODE_B.address, t0, 42, Vec::new());

        // let A ping B
        let payload = node_a.handle_time(t0 + Duration::from_millis(1001));
        let req = Incoming {
            from: NODE_A,
            envelope: Envelope {
                message: payload[0].envelope.message,
                piggyback: Vec::new(),
            },
        };

        let _ = node_b.handle_message(req);

        // B should have A in the peer list
        assert_eq!(node_b.members, vec![NODE_A]);
    }

    #[test]
    fn ping_req_begets_ping() {
        let t0 = Instant::now();
        let mut node_a = test_node(t0);

        // B sends a PingReq to A targeting C
        let ping_req = PingReq {
            seq: 50,
            target: NODE_C,
        };
        let req = Incoming {
            from: NODE_B,
            envelope: Envelope {
                message: Message::PingReq(ping_req),
                piggyback: Vec::new(),
            },
        };

        let resp_exp = Some(Outgoing {
            to: NODE_C,
            envelope: Envelope {
                message: Message::Ping(1),
                piggyback: Vec::new(),
            },
        });

        let resp = node_a.handle_message(req);

        assert_eq!(resp, resp_exp)
    }

    #[test]
    fn node_forwards_ack_for_ping_req() {
        let t0 = Instant::now();
        let mut node_a = test_node(t0);

        // B sends a PingReq to A targeting C
        let ping_req = PingReq {
            seq: 50,
            target: NODE_C,
        };
        let req = Incoming {
            from: NODE_B,
            envelope: Envelope {
                message: Message::PingReq(ping_req),
                piggyback: Vec::new(),
            },
        };

        // node A should remember this indirect ping
        let _ = node_a.handle_message(req);

        // C sends Ack to A with it's sequence, A should forward to B with B's sequence
        let req = Incoming {
            from: NODE_C,
            envelope: Envelope {
                message: Message::Ack(1),
                piggyback: Vec::new(),
            },
        };

        let resp_to_exp = NODE_B;
        let resp_message_exp = Message::Ack(50);
        let resp = node_a.handle_message(req);

        let (resp_to, resp_message) = match resp {
            Some(r) => (r.to, r.envelope.message),
            None => panic!(),
        };
        assert_eq!(resp_to, resp_to_exp);
        assert_eq!(resp_message, resp_message_exp);
    }

    // ---- dissemination ----

    /// A peer at 10.0.0.n:8080.
    fn peer(n: u8) -> Peer {
        Peer {
            address: SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, n)), 8080),
        }
    }

    fn update(peer: Peer, is_member: bool) -> MembershipUpdate {
        MembershipUpdate {
            address: peer.address,
            is_member,
            piggyback_count: 0,
        }
    }

    fn incoming(from: Peer, message: Message, piggyback: Vec<MembershipUpdate>) -> Incoming {
        Incoming {
            from,
            envelope: Envelope { message, piggyback },
        }
    }

    /// The (address, action) pairs gossiped on a message, ignoring local counts.
    fn gossip(out: &Outgoing) -> Vec<(SocketAddr, bool)> {
        out.envelope
            .piggyback
            .iter()
            .map(|u| (u.address, u.is_member))
            .collect()
    }

    #[test]
    fn new_member_is_gossiped() {
        let t0 = Instant::now();
        let mut node = test_node(t0);

        let resp = node
            .handle_message(incoming(NODE_C, Message::Ping(7), Vec::new()))
            .unwrap();

        assert!(gossip(&resp).contains(&(NODE_C.address, true)));
    }

    #[test]
    fn failed_member_is_gossiped() {
        let t0 = Instant::now();
        let mut node = Node::new(NODE_A.address, t0, 42, vec![NODE_B, NODE_C]);

        // probe someone, and never ack
        let first = node.handle_time(t0 + Duration::from_millis(1001));
        let target = first[0].to;

        // the next period's ping (to the remaining member) announces the failure
        let second = node.handle_time(t0 + Duration::from_millis(2001));

        assert!(gossip(&second[0]).contains(&(target.address, false)));
    }

    #[test]
    fn received_updates_are_regossiped() {
        let t0 = Instant::now();
        let mut node = test_node(t0);

        let resp = node
            .handle_message(incoming(
                NODE_B,
                Message::Ping(7),
                vec![update(NODE_C, true)],
            ))
            .unwrap();

        assert!(gossip(&resp).contains(&(NODE_C.address, true)));
    }

    #[test]
    fn received_join_adds_member() {
        let t0 = Instant::now();
        let mut node = test_node(t0);

        let _ = node.handle_message(incoming(
            NODE_B,
            Message::Ping(7),
            vec![update(NODE_C, true)],
        ));

        assert!(node.members.contains(&NODE_C));
    }

    #[test]
    fn received_failure_removes_member() {
        let t0 = Instant::now();
        let mut node = Node::new(NODE_A.address, t0, 42, vec![NODE_B, NODE_C]);

        let _ = node.handle_message(incoming(
            NODE_B,
            Message::Ping(7),
            vec![update(NODE_C, false)],
        ));

        assert!(!node.members.contains(&NODE_C));
    }

    #[test]
    fn updates_on_acks_are_applied() {
        let t0 = Instant::now();
        let mut node = test_node(t0);

        // A pings B with seq 1; B's ack carries news of C
        let _ = node.handle_time(t0 + Duration::from_millis(1001));
        let _ = node.handle_message(incoming(
            NODE_B,
            Message::Ack(1),
            vec![update(NODE_C, true)],
        ));

        assert!(node.members.contains(&NODE_C));
    }

    #[test]
    fn latest_update_per_member_wins() {
        let t0 = Instant::now();
        let mut node = test_node(t0);

        let _ = node.handle_message(incoming(
            NODE_B,
            Message::Ping(7),
            vec![update(NODE_C, true)],
        ));
        let resp = node
            .handle_message(incoming(
                NODE_B,
                Message::Ping(8),
                vec![update(NODE_C, false)],
            ))
            .unwrap();

        let about_c: Vec<_> = gossip(&resp)
            .into_iter()
            .filter(|(addr, _)| *addr == NODE_C.address)
            .collect();
        assert_eq!(about_c, vec![(NODE_C.address, false)]);
    }

    #[test]
    fn piggyback_is_capped() {
        let t0 = Instant::now();
        let mut node = test_node(t0);
        for n in 10..25 {
            node.membership_updates
                .insert(peer(n).address, update(peer(n), true));
        }

        let resp = node
            .handle_message(incoming(NODE_B, Message::Ping(7), Vec::new()))
            .unwrap();

        assert_eq!(gossip(&resp).len(), 10);
    }

    #[test]
    fn least_sent_updates_go_first() {
        let t0 = Instant::now();
        let mut node = test_node(t0);
        for n in 10..25 {
            node.membership_updates
                .insert(peer(n).address, update(peer(n), true));
        }

        // two messages of 10 should cover all 15 updates between them
        let first = node
            .handle_message(incoming(NODE_B, Message::Ping(7), Vec::new()))
            .unwrap();
        let second = node
            .handle_message(incoming(NODE_B, Message::Ping(8), Vec::new()))
            .unwrap();

        let mut sent: Vec<SocketAddr> = gossip(&first)
            .into_iter()
            .chain(gossip(&second))
            .map(|(addr, _)| addr)
            .collect();
        sent.sort();
        sent.dedup();
        assert_eq!(sent.len(), 15);
    }

    #[test]
    fn update_stops_after_enough_sends() {
        let t0 = Instant::now();
        let mut node = test_node(t0);
        node.membership_updates
            .insert(NODE_C.address, update(NODE_C, true));

        let mut times_sent = 0;
        let mut last = None;
        for seq in 0..50 {
            let resp = node
                .handle_message(incoming(NODE_B, Message::Ping(seq), Vec::new()))
                .unwrap();
            if gossip(&resp).contains(&(NODE_C.address, true)) {
                times_sent += 1;
            }
            last = Some(resp);
        }

        // sent enough to spread, then retired
        assert!(times_sent >= PIGGYBACK_LAMBDA);
        assert!(!gossip(&last.unwrap()).contains(&(NODE_C.address, true)));
    }

    #[test]
    fn known_update_received_again_does_not_restart() {
        let t0 = Instant::now();
        let mut node = test_node(t0);

        // B keeps re-gossiping the same news about C
        let mut last = None;
        for seq in 0..50 {
            let resp = node
                .handle_message(incoming(
                    NODE_B,
                    Message::Ping(seq),
                    vec![update(NODE_C, true)],
                ))
                .unwrap();
            last = Some(resp);
        }

        // old news shouldn't keep resetting its count, so A eventually stops sending it
        assert!(!gossip(&last.unwrap()).contains(&(NODE_C.address, true)));
    }

    #[test]
    fn node_ignores_gossip_about_itself() {
        let t0 = Instant::now();
        // A knows its own address and has B as a peer
        let mut node = Node::new(NODE_A.address, t0, 42, vec![NODE_B]);

        // B gossips the news that A joined, back to A
        let _ = node.handle_message(incoming(NODE_B, Message::Ping(7), vec![update(NODE_A, true)]));

        assert!(!node.members.contains(&NODE_A));
    }
}
