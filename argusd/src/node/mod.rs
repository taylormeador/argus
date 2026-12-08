mod config;
mod member;
mod message;
#[cfg(test)]
mod tests;

pub use config::SWIMConfig;
#[cfg(test)]
pub(crate) use config::test_config;
pub(crate) use member::Member;
pub use member::{MemberState, Peer, UpdateBufferEntry};
pub use message::{Envelope, Incoming, Message, Outgoing, PingReq};

use crate::targets;
use rand::SeedableRng;
use rand::rngs::StdRng;
use rand::seq::IteratorRandom;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::Instant;
use tracing::{debug, error, info};

// TODO maybe have a Ping and RelayPing struct?
#[derive(Copy, Clone, Debug)]
struct Ping {
    peer: Peer,
    ping_sequence: u64,             // this node's ping_sequence
    req: Option<Peer>,              // If no peer requested the ping, it was us
    req_ping_sequence: Option<u64>, // the ping_sequence of the node who requested the ping
    ack: bool,
}

#[derive(Debug)]
pub struct Node {
    pub advertised_address: Peer,
    config: SWIMConfig,
    protocol_start: Instant,
    is_protocol_indirect_probe_started: bool,
    ping_sequence: u64, // incremented each time a ping is sent, direct or on behalf of another peer
    probe: Option<Ping>, // The ping we sent to the protocol peer this period
    relayed_pings: Vec<Ping>, // the pings we sent on behalf of other nodes this period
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
            probe: None,
            relayed_pings: Vec::new(),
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

    fn start_protocol(&mut self, now: Instant) -> Vec<Outgoing> {
        let mut outgoing_messages = Vec::new();
        // We need to handle the old protocol ping, if it exists.
        if let Some(ping) = self.probe {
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
        self.relayed_pings = Vec::new();
        self.is_protocol_indirect_probe_started = false;

        // Ping a random peer, if one exists
        if let Some(random_peer) = self.get_random_non_dead_peer() {
            let random_ping = Ping {
                peer: random_peer,
                ping_sequence: self.ping_sequence,
                req: None,
                req_ping_sequence: None,
                ack: false,
            };
            self.probe = Some(random_ping);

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
    fn get_ping_reqs(&mut self, probe: Ping) -> Vec<Outgoing> {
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

        if let Some(ping) = self.probe {
            if !ping.ack
                && elapsed > self.config.ping_timeout
                && !self.is_protocol_indirect_probe_started
            {
                debug!("ping timed out for {:?}", ping.peer);
                outgoing_messages.extend(self.get_ping_reqs(ping));
            }
        }

        self.handle_suspects(now);

        // start_protocol() needs to be called after the above helpers because it can alter first_ping and then the other cases will have stale data
        if elapsed > self.config.protocol_period {
            debug!("protocol_period ended");
            outgoing_messages.extend(self.start_protocol(now));
        }

        // Build sync message and send to a random alive peer and a random dead peer
        let sync_due = self
            .last_sync
            .is_none_or(|ts| now - ts > self.config.sync_interval);
        if sync_due {
            let piggyback = self.get_sync_piggyback();
            if let Some(alive_peer) = self.get_random_alive_peer() {
                let outgoing = Outgoing {
                    to: alive_peer,
                    envelope: Envelope {
                        message: Message::Sync,
                        piggyback: piggyback.clone(),
                    },
                };
                self.last_sync = Some(now);
                outgoing_messages.push(outgoing);
            }

            if let Some(dead_peer) = self.get_random_dead_peer() {
                let outgoing = Outgoing {
                    to: dead_peer,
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

                // Check the common case first. See if the ack is from our protocol peer.
                if let Some(probe) = &mut self.probe {
                    if probe.ping_sequence == seq {
                        probe.ack = true;
                        return Vec::new();
                    }
                }

                for ping in &mut self.relayed_pings {
                    if ping.ping_sequence == seq {
                        // This is a valid Ack
                        // If we get here, ping.req should always be Some() since this is only relayed pings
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
                            } else {
                                error!("no requestor ping sequence");
                            }
                        } else {
                            // This should never happen
                            error!("no requestor for relayed ping");
                        }
                    }
                }
                Vec::new()
            }
            Message::PingReq(req) => {
                self.handle_incoming_piggyback(&incoming, now);

                self.ping_sequence = self.ping_sequence + 1;
                let ping = Ping {
                    peer: req.target,
                    ping_sequence: self.ping_sequence,
                    req: Some(incoming.from),
                    req_ping_sequence: Some(req.seq),
                    ack: false,
                };
                self.relayed_pings.push(ping);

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

    // return a random dead peer, if any exist
    fn get_random_dead_peer(&mut self) -> Option<Peer> {
        let dead_members = self
            .members
            .values()
            .filter(|&m| m.state == MemberState::Dead);
        match dead_members.choose(&mut self.rng) {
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
#[cfg(test)]
impl Node {
    pub fn member_peers(&self) -> Vec<Peer> {
        self.members.keys().copied().collect()
    }
}
