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

#[repr(u8)]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
enum MemberState {
    Dead = 0,
    Alive = 1,
    Suspect = 2,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq)]
pub struct MembershipUpdate {
    peer: Peer,
    state: MemberState,
    incarnation: u64,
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

#[derive(Serialize, Deserialize, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Debug)]
pub struct Peer {
    pub address: SocketAddr,
}

#[derive(Serialize, Deserialize, Copy, Clone, PartialEq, Debug)]
struct Member {
    peer: Peer,
    state: MemberState,
    incarnation: u64,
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
    is_protocol_peer_suspected: bool,
    ping_sequence: u64, // incremented each time a ping is sent, direct or on behalf of another peer
    protocol_pings: Vec<ProtocolPing>, // the pings + ping-reqs we sent this period
    members: BTreeMap<Peer, Member>,
    membership_updates: BTreeMap<Peer, MembershipUpdate>, // buffer of recent updates to membership list
    incarnation: u64, // incremented according to suspicion protocol
    rng: StdRng,
}

impl Node {
    pub fn new(advertised_address: SocketAddr, now: Instant, seed: u64, peers: Vec<Peer>) -> Self {
        let mut members = BTreeMap::new();
        for peer in peers {
            members.insert(
                peer,
                Member {
                    peer: peer,
                    state: MemberState::Alive,
                    incarnation: 0,
                },
            );
        }

        let rng = StdRng::seed_from_u64(seed);
        Node {
            advertised_address,
            protocol_period: PROTOCOL_PERIOD,
            protocol_start: now,
            is_protocol_peer_suspected: false,
            ping_sequence: 0,
            protocol_pings: Vec::new(),
            members: members,
            membership_updates: BTreeMap::new(),
            incarnation: 0,
            rng,
        }
    }

    pub fn handle_time(&mut self, i: Instant) -> Vec<Outgoing> {
        let elapsed = i - self.protocol_start;
        // TODO handle suspect timeouts

        // If the protocol has ended, handle unacked ping and start the new protocol
        if elapsed > self.protocol_period {
            debug!("protocol_period ended");
            // The first ping is always our direct probe
            if let Some(ping) = self.protocol_pings.first() {
                if !ping.ack {
                    // If we haven't marked it as ack = true, then we start the suspicion subprotocol.
                    info!("member suspected: {}", ping.peer.address);
                    match self.members.get(&ping.peer) {
                        Some(member) => self.membership_updates.insert(
                            ping.peer,
                            MembershipUpdate {
                                peer: ping.peer,
                                state: MemberState::Suspect,
                                incarnation: member.incarnation,
                                piggyback_count: 0,
                            },
                        ),
                        None => {
                            error!("no member found for protocol suspect");
                            None
                        }
                    };
                }
            }

            // Start new protocol
            self.protocol_start = self.protocol_start + self.protocol_period; // TODO what if we are really slow/behind?
            self.ping_sequence = self.ping_sequence + 1;
            self.protocol_pings = Vec::new();
            self.is_protocol_peer_suspected = false;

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
        if elapsed > PING_TIMEOUT
            && self.protocol_pings.len() > 0
            && !self.protocol_pings[0].ack
            && !self.is_protocol_peer_suspected
        {
            debug!("ping timed out for {:?}", self.protocol_pings[0].peer);
            self.is_protocol_peer_suspected = true;

            let k = std::cmp::min(PROBING_SUBGROUP_SIZE, self.members.len());
            let non_dead_members = self
                .members
                .values()
                .filter(|&m| m.state != MemberState::Dead);
            let subgroup = non_dead_members.copied().sample(&mut self.rng, k);
            let mut pings = Vec::new();
            for member in subgroup {
                let peer = member.peer;
                // TODO this removes the suspected node from the subgroup but means the subgroup will be one member smaller.
                //  maybe inconsequential? The subgroup size was chosen arbitrarily in the first place
                if peer == self.protocol_pings[0].peer {
                    continue;
                }
                self.ping_sequence = self.ping_sequence + 1;
                let ping = ProtocolPing {
                    peer: peer,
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
                    to: peer,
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
                // TODO what if this is a late packet, so we still consider the node healthy and therefore a member?
                self.add_member_if_not_exists(&incoming);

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
        let non_dead_members = self
            .members
            .values()
            .filter(|&m| m.state != MemberState::Dead);
        match non_dead_members.choose(&mut self.rng) {
            Some(random_member) => Some(random_member.peer),
            None => {
                debug!("cannot randomly select peer, none exist");
                None
            }
        }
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
            match self.membership_updates.get_mut(&update.peer) {
                Some(membership_update) => {
                    if membership_update.piggyback_count > piggyback_limit {
                        self.membership_updates.remove(&update.peer);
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

    /// Update our local state if the incoming piggyback has updates we haven't seen.
    ///
    /// The SWIM paper outlines the rules for which messages (here called "updates") override other messages:
    /// `alive` overrides `suspect` and `alive` if the incarnation is higher.
    /// `suspect` overrides `suspect` if incarnation is higher.
    /// `suspect` overrides `alive` if incarnation is greater than or equal to.
    /// `dead` overrides everything, regardless of incarnation.
    ///
    /// However this does not allow for a node to be resurrected. Once marked `dead` a Member can never change state.
    /// My understanding is that in production, an `alive` message with a higher incarnation is allowed to override a `dead` message.
    /// So when a node gets a `dead` udpate about itself, it needs to increment its incarnation to be greater than the update's, and send an alive.
    fn handle_incoming_piggyback(&mut self, incoming: &Incoming) {
        for update in &incoming.envelope.piggyback {
            // If there's a non-stale update saying we are `suspect` or `dead`, send an `alive` about ourself.
            if update.peer.address == self.advertised_address {
                if update.incarnation < self.incarnation || update.state == MemberState::Alive {
                    continue;
                }
                self.incarnation = update.incarnation + 1;
                self.membership_updates.insert(
                    update.peer,
                    MembershipUpdate {
                        peer: update.peer,
                        state: MemberState::Alive,
                        incarnation: self.incarnation,
                        piggyback_count: 0,
                    },
                );
                continue;
            }

            // See if we have this member. If we don't, we only care about `alive` updates.
            let Some(member) = self.members.get(&update.peer).copied() else {
                if update.state == MemberState::Alive {
                    self.process_update(update);
                }
                continue;
            };

            // If the update is older than our state, we can ignore it.
            if update.incarnation < member.incarnation {
                continue;
            }

            // If the update is newer than our state, we process the update.
            if update.incarnation > member.incarnation {
                self.process_update(update);
            }

            // If the incarnations are equal, `dead` overrides `suspect` which overrides `alive`.
            if update.incarnation == member.incarnation {
                // We don't want to reset piggyback count if we already have this `dead` update
                if update.state == MemberState::Dead && member.state != MemberState::Dead {
                    self.process_update(update);
                    continue;
                } else if update.state == MemberState::Alive {
                    continue;
                }
                // Here we know that the update is `suspect` which only overrides `alive`.
                else if member.state == MemberState::Alive {
                    self.process_update(update);
                }
            }
        }
    }

    /// Helper function for `handle_incoming_piggyback` which makes updates to the member list and change buffer.
    fn process_update(&mut self, update: &MembershipUpdate) {
        self.membership_updates.insert(
            update.peer,
            MembershipUpdate {
                peer: update.peer,
                state: update.state,
                incarnation: update.incarnation,
                piggyback_count: 0,
            },
        );
        self.members.insert(
            update.peer,
            Member {
                peer: update.peer,
                state: update.state,
                incarnation: update.incarnation,
            },
        );
    }

    fn add_member_if_not_exists(&mut self, incoming: &Incoming) {
        let previous_value = self.members.insert(
            incoming.from,
            Member {
                peer: incoming.from,
                state: MemberState::Alive,
                incarnation: 0,
            },
        );
        match previous_value {
            Some(_) => {}
            None => {
                self.membership_updates.insert(
                    incoming.from,
                    MembershipUpdate {
                        peer: incoming.from,
                        state: MemberState::Alive,
                        incarnation: 0, // TODO is this right?
                        piggyback_count: 0,
                    },
                );
            }
        }
    }
}

// Test-only accessor so tests outside this module can inspect the member list.
#[cfg(test)]
impl Node {
    pub fn member_peers(&self) -> Vec<Peer> {
        self.members.keys().copied().collect()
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

    /// The peers in a node's member list, in key order.
    fn member_peers(node: &Node) -> Vec<Peer> {
        node.members.keys().copied().collect()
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

        assert_eq!(member_peers(&node), vec![NODE_B, NODE_C]);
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

        assert_eq!(member_peers(&node), vec![NODE_B, NODE_C]);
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
        assert_eq!(member_peers(&node_b), vec![NODE_A]);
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

    fn update(peer: Peer, state: MemberState) -> MembershipUpdate {
        MembershipUpdate {
            peer,
            state,
            incarnation: 0,
            piggyback_count: 0,
        }
    }

    fn incoming(from: Peer, message: Message, piggyback: Vec<MembershipUpdate>) -> Incoming {
        Incoming {
            from,
            envelope: Envelope { message, piggyback },
        }
    }

    /// The (peer, state) pairs gossiped on a message, ignoring local counts.
    fn gossip(out: &Outgoing) -> Vec<(Peer, MemberState)> {
        out.envelope
            .piggyback
            .iter()
            .map(|u| (u.peer, u.state))
            .collect()
    }

    #[test]
    fn new_member_is_gossiped() {
        let t0 = Instant::now();
        let mut node = test_node(t0);

        let resp = node
            .handle_message(incoming(NODE_C, Message::Ping(7), Vec::new()))
            .unwrap();

        assert!(gossip(&resp).contains(&(NODE_C, MemberState::Alive)));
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

        assert!(gossip(&second[0]).contains(&(target, MemberState::Dead)));
    }

    #[test]
    fn received_updates_are_regossiped() {
        let t0 = Instant::now();
        let mut node = test_node(t0);

        let resp = node
            .handle_message(incoming(
                NODE_B,
                Message::Ping(7),
                vec![update(NODE_C, MemberState::Alive)],
            ))
            .unwrap();

        assert!(gossip(&resp).contains(&(NODE_C, MemberState::Alive)));
    }

    #[test]
    fn received_join_adds_member() {
        let t0 = Instant::now();
        let mut node = test_node(t0);

        let _ = node.handle_message(incoming(
            NODE_B,
            Message::Ping(7),
            vec![update(NODE_C, MemberState::Alive)],
        ));

        assert!(node.members.contains_key(&NODE_C));
    }

    #[test]
    fn received_failure_removes_member() {
        let t0 = Instant::now();
        let mut node = Node::new(NODE_A.address, t0, 42, vec![NODE_B, NODE_C]);

        let _ = node.handle_message(incoming(
            NODE_B,
            Message::Ping(7),
            vec![update(NODE_C, MemberState::Dead)],
        ));

        assert!(!node.members.contains_key(&NODE_C));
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
            vec![update(NODE_C, MemberState::Alive)],
        ));

        assert!(node.members.contains_key(&NODE_C));
    }

    #[test]
    fn latest_update_per_member_wins() {
        let t0 = Instant::now();
        let mut node = test_node(t0);

        let _ = node.handle_message(incoming(
            NODE_B,
            Message::Ping(7),
            vec![update(NODE_C, MemberState::Alive)],
        ));
        let resp = node
            .handle_message(incoming(
                NODE_B,
                Message::Ping(8),
                vec![update(NODE_C, MemberState::Dead)],
            ))
            .unwrap();

        let about_c: Vec<_> = gossip(&resp)
            .into_iter()
            .filter(|(p, _)| *p == NODE_C)
            .collect();
        assert_eq!(about_c, vec![(NODE_C, MemberState::Dead)]);
    }

    #[test]
    fn piggyback_is_capped() {
        let t0 = Instant::now();
        let mut node = test_node(t0);
        for n in 10..25 {
            node.membership_updates
                .insert(peer(n), update(peer(n), MemberState::Alive));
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
                .insert(peer(n), update(peer(n), MemberState::Alive));
        }

        // two messages of 10 should cover all 15 updates between them
        let first = node
            .handle_message(incoming(NODE_B, Message::Ping(7), Vec::new()))
            .unwrap();
        let second = node
            .handle_message(incoming(NODE_B, Message::Ping(8), Vec::new()))
            .unwrap();

        let mut sent: Vec<Peer> = gossip(&first)
            .into_iter()
            .chain(gossip(&second))
            .map(|(p, _)| p)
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
            .insert(NODE_C, update(NODE_C, MemberState::Alive));

        let mut times_sent = 0;
        let mut last = None;
        for seq in 0..50 {
            let resp = node
                .handle_message(incoming(NODE_B, Message::Ping(seq), Vec::new()))
                .unwrap();
            if gossip(&resp).contains(&(NODE_C, MemberState::Alive)) {
                times_sent += 1;
            }
            last = Some(resp);
        }

        // sent enough to spread, then retired
        assert!(times_sent >= PIGGYBACK_LAMBDA);
        assert!(!gossip(&last.unwrap()).contains(&(NODE_C, MemberState::Alive)));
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
                    vec![update(NODE_C, MemberState::Alive)],
                ))
                .unwrap();
            last = Some(resp);
        }

        // old news shouldn't keep resetting its count, so A eventually stops sending it
        assert!(!gossip(&last.unwrap()).contains(&(NODE_C, MemberState::Alive)));
    }

    #[test]
    fn node_ignores_gossip_about_itself() {
        let t0 = Instant::now();
        // A knows its own address and has B as a peer
        let mut node = Node::new(NODE_A.address, t0, 42, vec![NODE_B]);

        // B gossips the news that A joined, back to A
        let _ = node.handle_message(incoming(
            NODE_B,
            Message::Ping(7),
            vec![update(NODE_A, MemberState::Alive)],
        ));

        assert!(!node.members.contains_key(&NODE_A));
    }
}
