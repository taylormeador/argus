use crate::targets;
use rand::RngExt;
use rand::SeedableRng;
use rand::rngs::StdRng;
use rand::seq::IteratorRandom;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::{Duration, Instant};
use tracing::{debug, error, info};

type ProtocolSequence = u64;

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq)]
pub struct PingReq {
    seq: ProtocolSequence,
    target: Peer,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq)]
pub enum Message {
    Ping(ProtocolSequence),
    Ack(ProtocolSequence),
    PingReq(PingReq),
    Sync,
    SyncAck,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Envelope {
    message: Message,
    piggyback: Vec<Member>,
}

#[derive(Debug, PartialEq)]
pub struct Outgoing {
    pub to: Peer,
    pub envelope: Envelope,
}

#[derive(Debug, PartialEq, Clone)]
pub struct Incoming {
    pub from: Peer,
    pub envelope: Envelope,
}

#[derive(Serialize, Deserialize, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Debug)]
pub struct Peer {
    pub address: SocketAddr,
}

#[derive(Serialize, Deserialize, Copy, Clone, PartialEq, Debug)]
pub(crate) struct Member {
    peer: Peer,
    pub state: MemberState,
    incarnation: u64,
}

#[repr(u8)]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemberState {
    Dead = 0,
    Alive = 1,
    Suspect = 2,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct UpdateBufferEntry {
    member: Member,
    piggyback_count: u32, // count of piggyback messages this update was included in
}

#[derive(Copy, Clone, Debug)]
struct ProtocolPing {
    peer: Peer,
    ping_sequence: u64,             // this node's ping_sequence
    req: Option<Peer>,              // If no peer requested the ping, it was us
    req_ping_sequence: Option<u64>, // the ping_sequence of the node who requested the ping
    ack: bool,
}

/// Holds tunable parameters
#[derive(Debug, Clone, Copy)]
pub struct SWIMConfig {
    pub protocol_period: Duration,
    pub ping_timeout: Duration,
    pub sync_interval: Duration,
    pub piggyback_lambda: u32,
    pub suspect_timeout_lambda: u32,
    pub probing_subgroup_size: usize,
}

#[derive(Debug)]
pub struct Node {
    pub advertised_address: Peer,
    config: SWIMConfig,
    protocol_start: Instant,
    is_protocol_indirect_probe_started: bool,
    ping_sequence: u64, // incremented each time a ping is sent, direct or on behalf of another peer
    protocol_pings: Vec<ProtocolPing>, // the pings + ping-reqs we sent this period
    members: BTreeMap<Peer, Member>,
    membership_updates: BTreeMap<Peer, UpdateBufferEntry>, // buffer of recent updates to membership list
    suspect_instants: BTreeMap<Peer, Instant>, // keeps track of when we marked a Peer as suspect
    incarnation: u64,                          // incremented according to suspicion protocol
    last_sync: Option<Instant>, // time when the last Sync message was sent, if any have been sent
    rng: StdRng,
}

impl Node {
    pub fn new(
        advertised_address: SocketAddr,
        now: Instant,
        rng_seed: u64,
        peers: Vec<Peer>,
        swim_config: SWIMConfig,
    ) -> Self {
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
        let self_peer = Peer {
            address: advertised_address,
        };

        let rng = StdRng::seed_from_u64(rng_seed);
        Node {
            advertised_address: self_peer,
            config: swim_config,
            protocol_start: now,
            is_protocol_indirect_probe_started: false,
            ping_sequence: 0,
            protocol_pings: Vec::new(),
            members: members,
            membership_updates: BTreeMap::new(),
            suspect_instants: BTreeMap::new(),
            incarnation: 0,
            last_sync: None,
            rng,
        }
    }

    pub fn members(&self) -> BTreeMap<Peer, Member> {
        self.members.clone()
    }

    /// This node's own incarnation number.
    pub fn incarnation(&self) -> u64 {
        self.incarnation
    }

    /// The buffer of recent membership updates waiting to be piggybacked.
    pub fn update_buffer(&self) -> &BTreeMap<Peer, UpdateBufferEntry> {
        &self.membership_updates
    }

    pub fn member_states(&self) -> BTreeMap<Peer, MemberState> {
        let mut member_states = BTreeMap::new();
        for (peer, member) in self.members.iter() {
            member_states.insert(*peer, member.state);
        }
        member_states
    }

    fn start_protocol(
        &mut self,
        protocol_ping: Option<ProtocolPing>,
        now: Instant,
    ) -> Vec<Outgoing> {
        let mut outgoing_messages = Vec::new();
        // We need to handle the old protocol ping, if it exists.
        // The first ping is always our direct probe
        if let Some(ping) = protocol_ping {
            if !ping.ack {
                match self.members.get(&ping.peer) {
                    Some(member) => {
                        // If we haven't marked it as ack = true, and we previously thought it was alive,
                        // then we start the suspicion subprotocol.
                        // There's a case where the current target is already marked dead since we could have drawn it in a prior
                        // protocol and it completed the suspicion subprotocol during this period.
                        // Checking the existing state also prevents us from restarting the timer every time it is selected as the protocol peer.
                        if member.state == MemberState::Alive {
                            info!("member suspected: {}", ping.peer.address);
                            let updated_member = Member {
                                peer: ping.peer,
                                state: MemberState::Suspect,
                                incarnation: member.incarnation,
                            };
                            self.update_member(updated_member, now);
                        }
                    }
                    None => {
                        error!("no member found for protocol suspect");
                    }
                };
            }
        }

        // Start new protocol
        self.protocol_start = self.protocol_start + self.config.protocol_period; // TODO what if we are really slow/behind?
        self.ping_sequence = self.ping_sequence + 1;
        self.protocol_pings = Vec::new();
        self.is_protocol_indirect_probe_started = false;

        // Ping a random peer, if one exists
        if let Some(random_peer) = self.get_random_non_dead_peer() {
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
            outgoing_messages.push(payload);
        }
        outgoing_messages
    }

    /// Given a target, build a collection of peers to send PingReq messages to.
    fn get_ping_reqs(&mut self, probe: ProtocolPing) -> Vec<Outgoing> {
        let mut outgoing_messages = Vec::new();
        self.is_protocol_indirect_probe_started = true;

        // The probing subgroup consists of a predetermined minimum amount of non-dead members
        let k = std::cmp::min(self.config.probing_subgroup_size, self.members.len());
        let non_dead_members = self
            .members
            .values()
            .filter(|&m| m.state != MemberState::Dead);

        let subgroup = non_dead_members.copied().sample(&mut self.rng, k);
        for member in subgroup {
            // Don't send PingReq to target
            if member.peer == probe.peer {
                continue;
            }

            let ping_req = PingReq {
                target: probe.peer,
                seq: probe.ping_sequence,
            };
            let payload = Outgoing {
                to: member.peer,
                envelope: Envelope {
                    message: Message::PingReq(ping_req),
                    piggyback: self.get_piggyback(),
                },
            };
            outgoing_messages.push(payload);
        }

        outgoing_messages
    }

    fn handle_suspects(&mut self, now: Instant) {
        let timeout_duration = self.config.suspect_timeout_lambda
            * ((self.members.len() + 1).ilog2())
            * self.config.protocol_period;
        for (suspect, time_suspected) in self.suspect_instants.clone().iter() {
            if (now - *time_suspected) > timeout_duration {
                // This Member has been suspected for longer than the timeout, mark it `dead`
                if let Some(member) = self.members.get(suspect) {
                    // TODO add info log here
                    info!("member dead: {}", member.peer.address);
                    let updated_member = Member {
                        peer: member.peer,
                        state: MemberState::Dead,
                        incarnation: member.incarnation,
                    };
                    self.update_member(updated_member, now);
                }
            }
        }
    }

    /// At each tick, there are a few things we have to check.
    /// If the protocol period has ended, we need to start a new protocol.
    /// If our ping has timed out, we need to indrectly probe.
    /// If a suspect has timed out, we need to mark it dead.
    /// If it has been longer than the sync timeout, we send a sync message.
    pub fn handle_tick(&mut self, now: Instant) -> Vec<Outgoing> {
        let elapsed = now - self.protocol_start;
        let mut outgoing_messages = Vec::new();
        let first_ping = self.protocol_pings.first().copied();

        if let Some(ping) = first_ping {
            if !ping.ack
                && elapsed > self.config.ping_timeout
                && !self.is_protocol_indirect_probe_started
            {
                debug!("ping timed out for {:?}", ping.peer);
                outgoing_messages.extend(self.get_ping_reqs(ping))
            }
        }

        self.handle_suspects(now);

        // start_protocol() needs to be called after the above helpers because it can alter first_ping and then the other cases will have stale data
        if elapsed > self.config.protocol_period {
            debug!("protocol_period ended");
            outgoing_messages.extend(self.start_protocol(first_ping, now))
        }

        // Build sync message and send to a random alive peer
        let sync_due = self
            .last_sync
            .is_none_or(|ts| now - ts > self.config.sync_interval);
        if sync_due {
            if let Some(alive_peer) = self.get_random_alive_peer() {
                let piggyback = self.get_sync_piggyback();
                let outgoing = Outgoing {
                    to: alive_peer,
                    envelope: Envelope {
                        message: Message::Sync,
                        piggyback,
                    },
                };
                self.last_sync = Some(now);
                outgoing_messages.push(outgoing);
            }
        }
        outgoing_messages
    }

    pub fn handle_message(&mut self, incoming: Incoming, now: Instant) -> Vec<Outgoing> {
        match incoming.envelope.message {
            Message::Ping(seq) => {
                self.handle_incoming_piggyback(&incoming, now);

                return vec![Outgoing {
                    to: incoming.from,
                    envelope: Envelope {
                        message: Message::Ack(seq),
                        piggyback: self.get_piggyback(),
                    },
                }];
            }
            Message::Ack(seq) => {
                self.handle_incoming_piggyback(&incoming, now);

                // The Ack could be from a node we probed either directly or indirectly.
                // It could also be from a sequence other than the one it was created in.
                // We need to find the ProtocolPing info associated with this sequence since we have a unique sequence for every ping we have sent.
                // If it was a direct probe, we update our state.
                // If it was indirect, we forward the Ack to the requestor.
                for ping in &mut self.protocol_pings {
                    if ping.ping_sequence == seq {
                        // This is a valid Ack
                        // Figure out if this was direct or indirect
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
                                return vec![payload];
                            }
                        } else {
                            // This ping was sent by us, update our internal state
                            ping.ack = true;
                        }
                    }
                }
                Vec::new()
            }
            Message::PingReq(req) => {
                self.handle_incoming_piggyback(&incoming, now);

                self.ping_sequence = self.ping_sequence + 1;
                let ping = ProtocolPing {
                    peer: req.target,
                    ping_sequence: self.ping_sequence,
                    req: Some(incoming.from),
                    req_ping_sequence: Some(req.seq),
                    ack: false,
                };
                self.protocol_pings.push(ping);

                vec![Outgoing {
                    to: req.target,
                    envelope: Envelope {
                        message: Message::Ping(self.ping_sequence),
                        piggyback: self.get_piggyback(),
                    },
                }]
            }
            Message::Sync => {
                self.handle_incoming_piggyback(&incoming, now);
                let piggyback = self.get_sync_piggyback();
                let outgoing = Outgoing {
                    to: incoming.from,
                    envelope: Envelope {
                        message: Message::SyncAck,
                        piggyback,
                    },
                };
                vec![outgoing]
            }
            Message::SyncAck => {
                self.handle_incoming_piggyback(&incoming, now);
                Vec::new()
            }
        }
    }

    // return a random non-dead peer, if any exist
    fn get_random_non_dead_peer(&mut self) -> Option<Peer> {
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

    // return a random alive peer, if any exist
    fn get_random_alive_peer(&mut self) -> Option<Peer> {
        let alive_members = self
            .members
            .values()
            .filter(|&m| m.state == MemberState::Alive);
        match alive_members.choose(&mut self.rng) {
            Some(random_member) => Some(random_member.peer),
            None => {
                debug!("cannot randomly select peer, none exist");
                None
            }
        }
    }

    // This figures out which updates to piggyback on an outgoing message and updates state accordingly
    fn get_piggyback(&mut self) -> Vec<Member> {
        // read self's updates into a Vec, sort, and increment the updates that are being piggybacked
        let mut update_buffer: Vec<UpdateBufferEntry> =
            self.membership_updates.clone().into_values().collect();
        update_buffer.sort_by_key(|update| update.piggyback_count);

        // loop through all updates checking if they need pruning, only adding up to `num_updates` to the return value.
        let num_updates = std::cmp::min(update_buffer.len(), 10); // TODO what is the upper bound for piggybacks?
        let mut piggyback = Vec::new();
        let piggyback_limit = self.config.piggyback_lambda * ((self.members.len() + 1).ilog2());
        for update in update_buffer {
            match self.membership_updates.get_mut(&update.member.peer) {
                Some(membership_update) => {
                    if membership_update.piggyback_count > piggyback_limit {
                        self.membership_updates.remove(&update.member.peer);
                    } else if piggyback.len() < num_updates {
                        membership_update.piggyback_count = membership_update.piggyback_count + 1;
                        piggyback.push(update.member);
                    }
                }
                None => error!("membership update not found. this should never happen"),
            };
        }
        piggyback
    }

    fn get_sync_piggyback(&self) -> Vec<Member> {
        let mut piggyback: Vec<Member> = self.members.clone().into_values().collect();
        let me = Member {
            peer: self.advertised_address,
            state: MemberState::Alive,
            incarnation: self.incarnation,
        };
        piggyback.push(me);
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
    /// So when a node gets a `dead` or `suspect` udpate about itself, it needs to increment its incarnation to be greater than the update's, and send an alive.
    fn handle_incoming_piggyback(&mut self, incoming: &Incoming, now: Instant) {
        for update in &incoming.envelope.piggyback {
            // If there's a non-stale update saying we are `suspect` or `dead`, send an `alive` about ourself.
            if update.peer == self.advertised_address {
                if update.incarnation < self.incarnation || update.state == MemberState::Alive {
                    continue;
                }
                self.incarnation = update.incarnation + 1;
                debug!(
                    target: targets::MEMBER_TRANSITION,
                    peer = %update.peer,
                    from = %format!("{} #{}", update.state, update.incarnation),
                    to = %format!("{} #{}", MemberState::Alive, self.incarnation),
                    refute = true,
                );
                self.membership_updates.insert(
                    update.peer,
                    UpdateBufferEntry {
                        member: Member {
                            peer: update.peer,
                            state: MemberState::Alive,
                            incarnation: self.incarnation,
                        },
                        piggyback_count: 0,
                    },
                );
                continue;
            }

            // See if we have this member. If we don't, we only care about `alive` updates.
            let Some(member) = self.members.get(&update.peer).copied() else {
                if update.state == MemberState::Alive {
                    self.update_member(update.clone(), now);
                }
                continue;
            };

            // If the update is older than our state, we can ignore it.
            if update.incarnation < member.incarnation {
                continue;
            }

            // If the update is newer than our state, we process the update.
            if update.incarnation > member.incarnation {
                self.update_member(update.clone(), now);
            }

            // If the incarnations are equal, `dead` overrides `suspect` which overrides `alive`.
            if update.incarnation == member.incarnation {
                // We don't want to reset piggyback count if we already have this `dead` update
                if update.state == MemberState::Dead && member.state != MemberState::Dead {
                    self.update_member(update.clone(), now);
                    continue;
                } else if update.state == MemberState::Alive {
                    continue;
                }
                // Here we know that the update is `suspect` which only overrides `alive`.
                else if member.state == MemberState::Alive {
                    self.update_member(update.clone(), now);
                }
            }
        }
    }

    /// Helper function which makes updates to the member list, change buffer, and suspect timer.
    fn update_member(&mut self, member: Member, now: Instant) {
        let previous = self.members.get(&member.peer).copied();
        if previous.map(|p| (p.state, p.incarnation)) != Some((member.state, member.incarnation)) {
            debug!(
                target: targets::MEMBER_TRANSITION,
                peer = %member.peer,
                from = %previous.map_or("new".to_string(), |p| format!("{} #{}", p.state, p.incarnation)),
                to = %format!("{} #{}", member.state, member.incarnation),
            );
        }
        if member.state == MemberState::Alive || member.state == MemberState::Dead {
            // clear any `suspect` timer since the node is not `suspect`
            self.suspect_instants.remove(&member.peer);
        } else {
            // We know this is a `suspect` update but we don't want to overwrite our timer, if we have one
            if self.suspect_instants.get(&member.peer).is_none() {
                self.suspect_instants.insert(member.peer, now);
            }
        }
        self.membership_updates.insert(
            member.peer,
            UpdateBufferEntry {
                member: member,
                piggyback_count: 0,
            },
        );
        self.members.insert(member.peer, member);
    }
}

// Test-only accessor so tests outside this module can inspect the member list.
// Short, human-readable forms used in logs and traces. `Debug` still shows everything.

impl std::fmt::Display for Peer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.address)
    }
}

impl std::fmt::Display for Message {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Message::Ping(seq) => write!(f, "Ping({seq})"),
            Message::Ack(seq) => write!(f, "Ack({seq})"),
            Message::PingReq(req) => write!(f, "PingReq({} -> {})", req.seq, req.target),
            Message::Sync => write!(f, "Sync"),
            Message::SyncAck => write!(f, "SyncAck"),
        }
    }
}

impl std::fmt::Display for MemberState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            MemberState::Alive => "Alive",
            MemberState::Suspect => "Suspect",
            MemberState::Dead => "Dead",
        };
        write!(f, "{name}")
    }
}

impl std::fmt::Display for Member {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {} #{}", self.peer, self.state, self.incarnation)
    }
}

impl std::fmt::Display for UpdateBufferEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} sent:{}", self.member, self.piggyback_count)
    }
}

impl std::fmt::Display for Envelope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)?;
        for member in &self.piggyback {
            write!(
                f,
                " [{} {} #{}]",
                member.peer, member.state, member.incarnation
            )?;
        }
        Ok(())
    }
}

#[cfg(test)]
impl Node {
    pub fn member_peers(&self) -> Vec<Peer> {
        self.members.keys().copied().collect()
    }
}

/// Protocol parameters for unit tests, matching the sim and daemon configs.
#[cfg(test)]
pub(crate) fn test_config() -> SWIMConfig {
    SWIMConfig {
        protocol_period: Duration::from_millis(1000),
        ping_timeout: Duration::from_millis(500),
        sync_interval: Duration::from_secs(15),
        piggyback_lambda: 4,
        suspect_timeout_lambda: 5,
        probing_subgroup_size: 3,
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
        Node::new(NODE_A.address, now, 42, vec![NODE_B], test_config())
    }

    /// The peers in a node's member list, in key order.
    fn member_peers(node: &Node) -> Vec<Peer> {
        node.members.keys().copied().collect()
    }

    /// Only the pings in a batch of outgoing messages.
    fn pings(resp: Vec<Outgoing>) -> Vec<Outgoing> {
        resp.into_iter()
            .filter(|out| matches!(out.envelope.message, Message::Ping(_)))
            .collect()
    }

    #[test]
    fn no_ping_before_protocol_period() {
        let t0 = Instant::now();
        let mut node = test_node(t0);

        let resp_exp = Vec::new();
        let resp = node.handle_tick(t0 + Duration::from_millis(999));

        assert_eq!(pings(resp), resp_exp);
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
        let resp = node.handle_tick(t0 + Duration::from_millis(1001));

        assert_eq!(pings(resp), resp_exp);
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
        let resp = node.handle_message(req, t0);

        assert_eq!(resp, vec![payload_exp]);
    }

    /// Tick the node every 100ms from `from_ms` to `to_ms` after t0, like the driver does.
    fn tick(node: &mut Node, t0: Instant, from_ms: u64, to_ms: u64) {
        for ms in (from_ms..=to_ms).step_by(100) {
            let _ = node.handle_tick(t0 + Duration::from_millis(ms));
        }
    }

    #[test]
    fn sole_member_suspected_after_ping_not_acked() {
        let t0 = Instant::now();
        let mut node = test_node(t0);

        // seed the ping
        let _ = node.handle_tick(t0 + Duration::from_millis(1001));

        // let the period expire without ack
        let _ = node.handle_tick(t0 + Duration::from_millis(2001));

        // B is suspected, not removed
        assert_eq!(node.members[&NODE_B].state, MemberState::Suspect);
    }

    #[test]
    fn member_dead_after_suspect_timeout() {
        let t0 = Instant::now();
        let mut node = test_node(t0);

        // seed the ping
        let _ = node.handle_tick(t0 + Duration::from_millis(1001));

        // B acks the ping
        let payload = Incoming {
            from: NODE_B,
            envelope: Envelope {
                message: Message::Ack(1),
                piggyback: Vec::new(),
            },
        };
        let _ = node.handle_message(payload, t0);

        // B never acks again: suspected at the end of the next period,
        // then dead once the suspicion timeout (5 periods with one member) passes
        tick(&mut node, t0, 1101, 10001);

        // B is dead, but stays in the member list as a tombstone
        assert_eq!(node.members.len(), 1);
        assert_eq!(node.members[&NODE_B].state, MemberState::Dead);
    }

    #[test]
    fn two_nodes_find_each_other() {
        // A knows about B but B should find out about A
        let t0 = Instant::now();
        let mut node_a = test_node(t0);
        let mut node_b = Node::new(NODE_B.address, t0, 42, Vec::new(), test_config());

        // A's first tick syncs its full state, including itself, to B
        let payload = node_a.handle_tick(t0 + Duration::from_millis(1));
        let sync = payload
            .into_iter()
            .find(|out| out.envelope.message == Message::Sync)
            .expect("A should send a Sync on its first tick");
        let req = Incoming {
            from: NODE_A,
            envelope: sync.envelope,
        };

        let _ = node_b.handle_message(req, t0);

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

        let resp_exp = vec![Outgoing {
            to: NODE_C,
            envelope: Envelope {
                message: Message::Ping(1),
                piggyback: Vec::new(),
            },
        }];

        let resp = node_a.handle_message(req, t0);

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
        let _ = node_a.handle_message(req, t0);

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
        let resp = node_a.handle_message(req, t0);

        let [r] = resp.as_slice() else {
            panic!("expected exactly one message, got {resp:?}");
        };
        let (resp_to, resp_message) = (r.to, r.envelope.message);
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

    fn update(peer: Peer, state: MemberState) -> Member {
        Member {
            peer,
            state,
            incarnation: 0,
        }
    }

    /// An update as it sits in the buffer, never sent yet.
    fn buffered(peer: Peer, state: MemberState) -> UpdateBufferEntry {
        UpdateBufferEntry {
            member: update(peer, state),
            piggyback_count: 0,
        }
    }

    fn incoming(from: Peer, message: Message, piggyback: Vec<Member>) -> Incoming {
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

        // C syncs with A, announcing itself
        let _ = node.handle_message(
            incoming(
                NODE_C,
                Message::Sync,
                vec![update(NODE_C, MemberState::Alive)],
            ),
            t0,
        );

        // A passes the news along on its next message
        let resp = node
            .handle_message(incoming(NODE_B, Message::Ping(7), Vec::new()), t0)
            .remove(0);

        assert!(gossip(&resp).contains(&(NODE_C, MemberState::Alive)));
    }

    #[test]
    fn suspected_member_is_gossiped() {
        let t0 = Instant::now();
        let mut node = Node::new(NODE_A.address, t0, 42, vec![NODE_B, NODE_C], test_config());

        // probe someone, and never ack
        let first = node.handle_tick(t0 + Duration::from_millis(1001));
        let target = first[0].to;

        // some message sent at the end of the period announces the suspicion
        let second = node.handle_tick(t0 + Duration::from_millis(2001));

        assert!(
            second
                .iter()
                .any(|out| gossip(out).contains(&(target, MemberState::Suspect)))
        );
    }

    #[test]
    fn received_updates_are_regossiped() {
        let t0 = Instant::now();
        let mut node = test_node(t0);

        let resp = node
            .handle_message(
                incoming(
                    NODE_B,
                    Message::Ping(7),
                    vec![update(NODE_C, MemberState::Alive)],
                ),
                t0,
            )
            .remove(0);

        assert!(gossip(&resp).contains(&(NODE_C, MemberState::Alive)));
    }

    #[test]
    fn received_join_adds_member() {
        let t0 = Instant::now();
        let mut node = test_node(t0);

        let _ = node.handle_message(
            incoming(
                NODE_B,
                Message::Ping(7),
                vec![update(NODE_C, MemberState::Alive)],
            ),
            t0,
        );

        assert!(node.members.contains_key(&NODE_C));
    }

    #[test]
    fn received_failure_marks_member_dead() {
        let t0 = Instant::now();
        let mut node = Node::new(NODE_A.address, t0, 42, vec![NODE_B, NODE_C], test_config());

        let _ = node.handle_message(
            incoming(
                NODE_B,
                Message::Ping(7),
                vec![update(NODE_C, MemberState::Dead)],
            ),
            t0,
        );

        // C stays in the member list as a dead tombstone
        assert_eq!(node.members[&NODE_C].state, MemberState::Dead);
    }

    #[test]
    fn updates_on_acks_are_applied() {
        let t0 = Instant::now();
        let mut node = test_node(t0);

        // A pings B with seq 1; B's ack carries news of C
        let _ = node.handle_tick(t0 + Duration::from_millis(1001));
        let _ = node.handle_message(
            incoming(
                NODE_B,
                Message::Ack(1),
                vec![update(NODE_C, MemberState::Alive)],
            ),
            t0,
        );

        assert!(node.members.contains_key(&NODE_C));
    }

    #[test]
    fn latest_update_per_member_wins() {
        let t0 = Instant::now();
        let mut node = test_node(t0);

        let _ = node.handle_message(
            incoming(
                NODE_B,
                Message::Ping(7),
                vec![update(NODE_C, MemberState::Alive)],
            ),
            t0,
        );
        let resp = node
            .handle_message(
                incoming(
                    NODE_B,
                    Message::Ping(8),
                    vec![update(NODE_C, MemberState::Dead)],
                ),
                t0,
            )
            .remove(0);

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
                .insert(peer(n), buffered(peer(n), MemberState::Alive));
        }

        let resp = node
            .handle_message(incoming(NODE_B, Message::Ping(7), Vec::new()), t0)
            .remove(0);

        assert_eq!(gossip(&resp).len(), 10);
    }

    #[test]
    fn least_sent_updates_go_first() {
        let t0 = Instant::now();
        let mut node = test_node(t0);
        for n in 10..25 {
            node.membership_updates
                .insert(peer(n), buffered(peer(n), MemberState::Alive));
        }

        // two messages of 10 should cover all 15 updates between them
        let first = node
            .handle_message(incoming(NODE_B, Message::Ping(7), Vec::new()), t0)
            .remove(0);
        let second = node
            .handle_message(incoming(NODE_B, Message::Ping(8), Vec::new()), t0)
            .remove(0);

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
            .insert(NODE_C, buffered(NODE_C, MemberState::Alive));

        let mut times_sent = 0;
        let mut last = None;
        for seq in 0..50 {
            let resp = node
                .handle_message(incoming(NODE_B, Message::Ping(seq), Vec::new()), t0)
                .remove(0);
            if gossip(&resp).contains(&(NODE_C, MemberState::Alive)) {
                times_sent += 1;
            }
            last = Some(resp);
        }

        // sent enough to spread, then retired
        assert!(times_sent >= test_config().piggyback_lambda);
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
                .handle_message(
                    incoming(
                        NODE_B,
                        Message::Ping(seq),
                        vec![update(NODE_C, MemberState::Alive)],
                    ),
                    t0,
                )
                .remove(0);
            last = Some(resp);
        }

        // old news shouldn't keep resetting its count, so A eventually stops sending it
        assert!(!gossip(&last.unwrap()).contains(&(NODE_C, MemberState::Alive)));
    }

    #[test]
    fn node_ignores_gossip_about_itself() {
        let t0 = Instant::now();
        // A knows its own address and has B as a peer
        let mut node = Node::new(NODE_A.address, t0, 42, vec![NODE_B], test_config());

        // B gossips the news that A joined, back to A
        let _ = node.handle_message(
            incoming(
                NODE_B,
                Message::Ping(7),
                vec![update(NODE_A, MemberState::Alive)],
            ),
            t0,
        );

        assert!(!node.members.contains_key(&NODE_A));
    }
}
