use crate::node::{Incoming, MemberState, Node, Outgoing, Peer, SWIMConfig};
use crate::targets;
use rand::RngExt;
use rand::SeedableRng;
use rand::prelude::IteratorRandom;
use rand::rngs::StdRng;
use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::{Duration, Instant};
use tracing::{debug, error, info, info_span};

const SEED_PEER: Peer = Peer {
    address: SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 0)), 8080),
};

pub struct Sim {
    start: Instant, // sim time 0, used to report times as an offset
    violations: Vec<Violation>,
    rng: StdRng,
    queue: BTreeMap<Instant, Vec<Event>>,
    sim_nodes: BTreeMap<crate::node::Peer, SimNode>,
    buffered_messages: BTreeMap<crate::node::Peer, Vec<Event>>,
    sim_end: Instant,
    sim_config: SimConfig,
    swim_config: SWIMConfig,
}

#[derive(Debug)]
struct SimNode {
    node: Node,
    state: SimNodeState,
}

// See comments on Event for explanation of fault pairs that produce these states
#[derive(Debug, PartialEq)]
enum SimNodeState {
    Up,          // Normal functioning
    Offline,     // Unreachable via network from anywhere
    Partitioned, // Unreachable via network from nodes outside partition
    Crashed,     // Cannot process ticks or network
    Paused,      // Cannot process ticks or network
}

impl SimNodeState {
    /// Short name for logs, e.g. a drop reason of "target offline".
    fn name(&self) -> &'static str {
        match self {
            SimNodeState::Up => "up",
            SimNodeState::Offline => "offline",
            SimNodeState::Partitioned => "partitioned",
            SimNodeState::Crashed => "crashed",
            SimNodeState::Paused => "paused",
        }
    }

    fn to_member_state(&self) -> MemberState {
        match self {
            SimNodeState::Up => MemberState::Alive,
            SimNodeState::Offline => MemberState::Dead,
            SimNodeState::Partitioned => MemberState::Dead, // This is not a terminal state, partitions will heal before quiet phase
            SimNodeState::Crashed => MemberState::Dead,
            SimNodeState::Paused => MemberState::Dead,
        }
    }
}

impl SimNode {
    fn can_send(&self) -> bool {
        match self.state {
            SimNodeState::Up => true,
            SimNodeState::Offline => false,
            SimNodeState::Partitioned => true, // It's on the caller to determine reachability
            SimNodeState::Crashed => false,
            SimNodeState::Paused => false,
        }
    }

    // See comments on Event for explanation of fault pairs that produce these states
    fn is_tickable(&self) -> bool {
        match self.state {
            SimNodeState::Up => true,
            SimNodeState::Offline => true,
            SimNodeState::Partitioned => true,
            SimNodeState::Crashed => false,
            SimNodeState::Paused => false,
        }
    }
}

// Fault Pairs:
// Crash/Restart simulates a node process actually dying and losing its memory. It cannot send/receive messages or tick while crashed.
// Pause/Resume simulates a node experiencing an OS pause, but the process continues with its memory intact. It cannot send/receive messages or tick while paused.
// NetworkDown/NetworkUp simulates a node losing network connectivity, but the process is still running. It cannot send/receive messages but it can tick.
// NetworkPartition/NetworkHeal simulates a partition forming. Only nodes in that state are able to send/receive messages to each other, and are unable to send/receive to nodes not partitioned.
// These events correlate with SimNodeState.
#[derive(Debug)]
enum Event {
    // Driver events
    Delivery(DeliveryData),
    Tick(Instant),

    // Fault pairs
    NodeCrash(Peer),
    NodeBoot(Peer),
    NodePause(Peer),
    NodeResume(Peer),
    NetworkDown(Peer),
    NetworkUp(Peer),
    // NetworkPartition(Peer),
    // NetworkHeal(Peer)
}

enum FaultKind {
    Crash,
    Pause,
    NetworkDown,
}

#[derive(PartialEq)]
enum DeliverableStatus {
    Delivered,
    Dropped(String),
    Buffered,
}

/// Something that went wrong in a run: when, where, and what.
#[derive(Debug)]
pub struct Violation {
    pub at_ms: u128,        // sim time since start
    pub node: Option<Peer>, // None for cluster-wide problems
    pub kind: ViolationKind,
}

/// One variant per check, each carrying the data needed to understand the failure.
#[derive(Debug)]
pub enum ViolationKind {
    /// A node's view of the membership doesn't match what the sim expects at the end of the run.
    Divergence {
        expected: BTreeMap<Peer, MemberState>,
        actual: BTreeMap<Peer, MemberState>,
    },
}

/// The outcome of a run
#[derive(Debug)]
pub struct SimReport {
    pub seed: u64,
    pub violations: Vec<Violation>,
}

impl SimReport {
    pub fn passed(&self) -> bool {
        self.violations.is_empty()
    }
}

// A pair of Incoming/Outgoing structs, packaging the req/resp that the driver normally handles
#[derive(Debug)]
struct DeliveryData {
    to: crate::node::Peer,
    incoming: crate::node::Incoming,
    buffered_at: Option<u64>, // sim ms when it arrived at a paused node and was buffered, if it was
}

#[derive(Debug)]
pub struct SimConfig {
    pub rng_seed: u64,
    pub num_chaos_periods: u32,
    pub num_quiet_periods: u32,
    pub driver_tick_length: Duration,
    pub num_nodes: u8,
}

impl Sim {
    pub fn new(sim_config: SimConfig, swim_config: SWIMConfig) -> Self {
        let now = Instant::now();
        let mut rng = StdRng::seed_from_u64(sim_config.rng_seed);

        // Create nodes, up to 256
        let mut sim_nodes = BTreeMap::new();
        for i in 0..sim_config.num_nodes {
            let node = Self::make_node(i, sim_config.rng_seed, now, swim_config);
            sim_nodes.insert(
                Peer {
                    address: node.advertised_address.address,
                },
                SimNode {
                    node,
                    state: SimNodeState::Up,
                },
            );
        }

        // seed the queue with the first tick
        let mut queue = BTreeMap::new();
        queue.insert(now, vec![Event::Tick(now)]);

        // Each sim ends with a "quiet phase" where no faults are introduced.
        // All faults (except for a node crash) will be "healed" at or before the beginning of the quiet phase.
        // This lets the dust settle, so to speak, and allows time for mesh state to converge.
        let quiet_start = now + (swim_config.protocol_period * sim_config.num_chaos_periods);
        let sim_end = quiet_start + (swim_config.protocol_period * sim_config.num_quiet_periods);

        // Seed in fault/recovery pairs, up to the start of the quiet phase.
        // We start at t = now() and perform a loop:
        // Draw a random duration and add it to t. If t is past the start of the quiet phase, do nothing.
        // Pick a fault type and an eligible node.
        // Draw another random duration and set the fault start/end times for the node, clamping the end time to the start of the quiet phase.
        // Mark that node as busy for that duration and then restart the loop.
        let fault_kinds = vec![FaultKind::Crash, FaultKind::Pause, FaultKind::NetworkDown];
        let peers: Vec<Peer> = sim_nodes.keys().copied().collect();
        let mut peer_fault_end: BTreeMap<Peer, Instant> = BTreeMap::new();
        let mut t = now;
        loop {
            // TODO I think parameterizing this gap would be the right way to drive fault frequency
            let gap = Duration::from_secs(rng.random_range(2..20));
            t = t + gap;
            if t > quiet_start {
                break;
            }

            peers
                .iter()
                .copied()
                .filter(|p| peer_fault_end.get(p).is_none_or(|&end| end <= t))
                .choose(&mut rng);
            if peers.len() == 0 {
                continue;
            }
            let peer = peers[rng.random_range(0..peers.len())];

            // TODO Randomly let some nodes remain down.
            let Some(fault_kind) = fault_kinds.iter().choose(&mut rng) else {
                panic!("no fault kinds found");
            };
            let (start_event, end_event) = match fault_kind {
                FaultKind::Crash => (Event::NodeCrash(peer), Event::NodeBoot(peer)),
                FaultKind::Pause => (Event::NodePause(peer), Event::NodeResume(peer)),
                FaultKind::NetworkDown => (Event::NetworkDown(peer), Event::NetworkUp(peer)),
            };

            let fault_duration = Duration::from_millis(rng.random_range(250..25000));
            let fault_end = quiet_start.min(t + fault_duration);
            peer_fault_end.insert(peer, fault_end);
            queue.entry(t).or_default().push(start_event);
            queue.entry(fault_end).or_default().push(end_event);
        }

        // Log the fault plan, one line per scheduled fault event.
        for (time, events) in queue.iter() {
            let t_ms = (*time - now).as_millis() as u64;
            for event in events {
                match event {
                    Event::NodeCrash(peer) => {
                        debug!(target: targets::SIM_PLAN, t_ms, node = %peer, fault = "node down")
                    }
                    Event::NodeBoot(peer) => {
                        debug!(target: targets::SIM_PLAN, t_ms, node = %peer, fault = "node up")
                    }
                    Event::NodePause(peer) => {
                        debug!(target: targets::SIM_PLAN, t_ms, node = %peer, fault = "node pause")
                    }
                    Event::NodeResume(peer) => {
                        debug!(target: targets::SIM_PLAN, t_ms, node = %peer, fault = "node resume")
                    }
                    Event::NetworkDown(peer) => {
                        debug!(target: targets::SIM_PLAN, t_ms, node = %peer, fault = "network down")
                    }
                    Event::NetworkUp(peer) => {
                        debug!(target: targets::SIM_PLAN, t_ms, node = %peer, fault = "network up")
                    }
                    _ => {}
                }
            }
        }

        Sim {
            start: now,
            violations: Vec::new(),
            rng,
            queue,
            sim_nodes,
            buffered_messages: BTreeMap::new(),
            sim_end,
            sim_config,
            swim_config,
        }
    }

    fn make_node(i: u8, rng_seed: u64, now: Instant, swim_config: SWIMConfig) -> Node {
        let advertised_address = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, i)), 8080);

        // All nodes get the 0th node as a seed, except the 0th node
        // TODO I am realizing that this is problematic but haven't decided how I'm going to change it yet
        let mut peers = Vec::new();
        if i > 0 {
            peers = vec![SEED_PEER];
        }

        Node::new(
            advertised_address,
            now,
            rng_seed + i as u64,
            peers,
            swim_config,
        )
    }

    /// Driver loop. Controls the simulation and simulates the network interactions and driver code from the actual binary.
    pub fn run(&mut self) -> SimReport {
        info!(target: targets::SIM_RUN, seed = self.sim_config.rng_seed, "simulation started");
        loop {
            let Some((now, events)) = self.queue.pop_first() else {
                info!(target: targets::SIM_RUN, t_ms = self.sim_ms(self.sim_end), "no more events, simulation ended");
                break;
            };
            let t_ms = self.sim_ms(now) as u64;

            for event in events {
                match event {
                    Event::Delivery(data) => {
                        let _span = info_span!("deliver", t_ms, node = %data.to).entered();

                        let delivery_status = self.can_deliver(&data.incoming.from, &data.to);
                        match &delivery_status {
                            DeliverableStatus::Delivered => {
                                debug!(
                                    target: targets::SIM_MESSAGE,
                                    from = %data.incoming.from,
                                    to = %data.to,
                                    msg = %data.incoming.envelope,
                                    status = "delivered",
                                    buffered_since = data.buffered_at,
                                );
                                let Some(target_sim_node) = self.sim_nodes.get_mut(&data.to) else {
                                    panic!("no target_sim_node found for Delivery")
                                };
                                let responses =
                                    target_sim_node.node.handle_message(data.incoming, now);
                                log_node_state(&target_sim_node.node);

                                let mut to_send = Vec::new();
                                for resp in responses {
                                    to_send.push((target_sim_node.node.advertised_address, resp))
                                }
                                self.queue_sends(to_send, now);
                            }
                            DeliverableStatus::Dropped(reason) => debug!(
                                target: targets::SIM_MESSAGE,
                                from = %data.incoming.from,
                                to = %data.to,
                                msg = %data.incoming.envelope,
                                status = "dropped",
                                reason = %reason,
                            ),
                            DeliverableStatus::Buffered => {
                                debug!(
                                    target: targets::SIM_MESSAGE,
                                    from = %data.incoming.from,
                                    to = %data.to,
                                    msg = %data.incoming.envelope,
                                    status = "buffered",
                                );
                                let mut data = data;
                                data.buffered_at = Some(t_ms);
                                self.buffered_messages
                                    .entry(data.to)
                                    .or_default()
                                    .push(Event::Delivery(data));
                            }
                        }
                    }
                    Event::Tick(now) => {
                        // Queue the next tick. TODO add jitter, pauses, etc
                        let next_tick = now + self.sim_config.driver_tick_length;
                        if next_tick < self.sim_end {
                            self.queue
                                .entry(next_tick)
                                .or_default()
                                .push(Event::Tick(next_tick));
                        }

                        // Send the tick to each node
                        let mut to_send = Vec::new();
                        for sim_node in self.sim_nodes.values_mut() {
                            let _span =
                                info_span!("tick", t_ms, node = %sim_node.node.advertised_address)
                                    .entered();
                            if sim_node.is_tickable() {
                                let responses = sim_node.node.handle_tick(now);
                                log_node_state(&sim_node.node);
                                for resp in responses {
                                    to_send.push((sim_node.node.advertised_address, resp))
                                }
                            }
                        }
                        self.queue_sends(to_send, now);
                    }
                    Event::NodeCrash(peer) => {
                        let Some(sim_node) = self.sim_nodes.get_mut(&peer) else {
                            panic!("no sim_node found for {:#?}", event);
                        };
                        sim_node.state = SimNodeState::Crashed;
                        info!(target: targets::SIM_FAULT, t_ms, node = %peer, fault = "node down");
                    }
                    Event::NodeBoot(peer) => {
                        let Some(sim_node) = self.sim_nodes.get_mut(&peer) else {
                            panic!("no sim_node found for {:#?}", event);
                        };
                        sim_node.state = SimNodeState::Up;
                        let last_octet = match sim_node.node.advertised_address.address.ip() {
                            IpAddr::V4(ipv4) => Some(ipv4.octets()[3]),
                            IpAddr::V6(_) => None,
                        };
                        let Some(i) = last_octet else {
                            panic!("address should always be ipv4");
                        };
                        sim_node.node =
                            Self::make_node(i, self.sim_config.rng_seed, now, self.swim_config);
                        info!(target: targets::SIM_FAULT, t_ms, node = %peer, fault = "node up");
                    }
                    Event::NodePause(peer) => {
                        let Some(sim_node) = self.sim_nodes.get_mut(&peer) else {
                            panic!("no sim_node found for {:#?}", event);
                        };
                        sim_node.state = SimNodeState::Paused;
                        info!(target: targets::SIM_FAULT, t_ms, node = %peer, fault = "node pause");
                    }
                    Event::NodeResume(peer) => {
                        let Some(sim_node) = self.sim_nodes.get_mut(&peer) else {
                            panic!("no sim_node found for {:#?}", event);
                        };
                        sim_node.state = SimNodeState::Up;
                        info!(target: targets::SIM_FAULT, t_ms, node = %peer, fault = "node resume");

                        // Check for buffered messages and deliver them in this same instant
                        if let Some(buffered_messages) = self.buffered_messages.remove(&peer) {
                            // If another node awakens in this same instant we need to not clobber their message
                            self.queue.entry(now).or_default().extend(buffered_messages);
                        }
                    }
                    Event::NetworkDown(peer) => {
                        let Some(sim_node) = self.sim_nodes.get_mut(&peer) else {
                            panic!("no sim_node found for {:#?}", event);
                        };
                        sim_node.state = SimNodeState::Offline;
                        info!(target: targets::SIM_FAULT, t_ms, node = %peer, fault = "network down");
                    }
                    Event::NetworkUp(peer) => {
                        let Some(sim_node) = self.sim_nodes.get_mut(&peer) else {
                            panic!("no sim_node found for {:#?}", event);
                        };
                        sim_node.state = SimNodeState::Up;
                        info!(target: targets::SIM_FAULT, t_ms, node = %peer, fault = "network up");
                    }
                };

                // Anything after the first broken rule is noise, so stop the run here.
                let violations = self.check_always(now);
                if !violations.is_empty() {
                    self.violations.extend(violations);
                    return self.report();
                }
            }
        }
        let end = self.sim_end;
        let violations = self.check_end_of_run(end);
        self.violations.extend(violations);
        self.report()
    }

    fn report(&mut self) -> SimReport {
        for violation in &self.violations {
            log_violation(violation);
        }
        SimReport {
            seed: self.sim_config.rng_seed,
            violations: std::mem::take(&mut self.violations),
        }
    }

    fn sim_ms(&self, t: Instant) -> u128 {
        (t - self.start).as_millis()
    }

    /// Simulates the driver handing the message to the network. It may or may not ever be delivered.
    fn queue_sends(&mut self, responses: Vec<(Peer, Outgoing)>, now: Instant) {
        let t_ms = self.sim_ms(now) as u64;
        for (peer, outgoing) in responses {
            let Some(sender) = self.sim_nodes.get(&peer) else {
                panic!("no sim_node found for queued send");
            };
            // Messages that never leave the sender are logged here, in a `send` span for the sender.
            // Everything else is logged once at delivery time, when its fate is decided.
            let _span = info_span!("send", t_ms, node = %peer).entered();
            if !sender.can_send() {
                debug!(
                    target: targets::SIM_MESSAGE,
                    from = %peer,
                    to = %outgoing.to,
                    msg = %outgoing.envelope,
                    status = "dropped",
                    reason = %format_args!("sender {}", sender.state.name()),
                );
                continue;
            }

            // TODO want to make this more realistic. maybe theres a small chance of a huge delay but most delays are normal distributed in 5ms range
            let delivery_time = now + Duration::from_millis(self.rng.random_range(1..10));

            if delivery_time >= self.sim_end {
                debug!(
                    target: targets::SIM_MESSAGE,
                    from = %peer,
                    to = %outgoing.to,
                    msg = %outgoing.envelope,
                    status = "dropped",
                    reason = "sim ended",
                );
                continue;
            }

            let incoming = Incoming {
                from: peer,
                envelope: outgoing.envelope,
            };
            let delivery_data = DeliveryData {
                to: outgoing.to,
                incoming,
                buffered_at: None,
            };
            self.queue
                .entry(delivery_time)
                .or_default()
                .push(Event::Delivery(delivery_data));
        }
    }

    /// Called at time of delivery to determine if the message should actually be delivered.
    /// There is a delay between when `from` queued the send and when we make this check.
    /// We know `from` was alive when it queued the message, but we don't know if it was
    /// actually able to reach this node on the network at that time.
    /// This checks for a network route between the nodes at the time of delivery, and that `to` is alive.
    /// This is not a perfect model of real world possibilities but it is useful because it allows us to test
    /// what happens when two or more nodes can talk to each other but not anyone else.
    fn can_deliver(&self, from: &Peer, to: &Peer) -> DeliverableStatus {
        let Some(target_sim_node) = self.sim_nodes.get(to) else {
            panic!("no target_sim_node found for Delivery")
        };

        match target_sim_node.state {
            SimNodeState::Up => DeliverableStatus::Delivered,
            SimNodeState::Offline => DeliverableStatus::Dropped("node offline".to_string()),
            SimNodeState::Partitioned => {
                // Routes exist between two partitioned nodes.
                let Some(sender_sim_node) = self.sim_nodes.get(from) else {
                    panic!("no sender_sim_node found for Delivery")
                };
                if sender_sim_node.state != SimNodeState::Partitioned {
                    return DeliverableStatus::Dropped("no route".to_string());
                }
                DeliverableStatus::Delivered
            }
            SimNodeState::Crashed => DeliverableStatus::Dropped("node crashed".to_string()),
            SimNodeState::Paused => DeliverableStatus::Buffered,
        }
    }

    /// Rules that must hold after every event. Returns any that are broken.
    fn check_always(&self, _now: Instant) -> Vec<Violation> {
        // TODO add checks, e.g. incarnation never decreases, no node lists itself as a member
        Vec::new()
    }

    /// Rules that must hold at the end of the run, after the quiet phase. Returns any that are broken.
    fn check_end_of_run(&self, now: Instant) -> Vec<Violation> {
        let mut violations = Vec::new();

        // Check that node member lists converge
        // We check this by building a master list with all nodes and their states
        // Then we compare each nodes member list against a copy of our master list that does not include the target node
        let mut master_node_states = BTreeMap::new();
        for (peer, sim_node) in self.sim_nodes.iter() {
            let member_state = sim_node.state.to_member_state();
            master_node_states.insert(*peer, member_state);
        }

        for (peer, sim_node) in self.sim_nodes.iter() {
            let mut expected = master_node_states.clone();
            expected.remove(peer);
            let actual = sim_node.node.member_states();
            if expected != actual {
                violations.push(Violation {
                    at_ms: self.sim_ms(now),
                    node: Some(*peer),
                    kind: ViolationKind::Divergence { expected, actual },
                });
            }
        }
        violations
    }
}

/// Log a node's state after it handled an event. Called inside the event's span, so the
/// entry carries `t_ms` and `node` automatically.
fn log_node_state(node: &Node) {
    debug!(
        target: targets::NODE_STATE,
        incarnation = node.incarnation(),
        members = %join(node.members().values()),
        buffer = %join(node.update_buffer().values()),
    );
}

/// Record a violation in the trace, so a failed run's trace says why it failed.
fn log_violation(violation: &Violation) {
    let t_ms = violation.at_ms as u64;
    let node = match violation.node {
        Some(peer) => peer.to_string(),
        None => "cluster".to_string(),
    };
    match &violation.kind {
        ViolationKind::Divergence { expected, actual } => {
            error!(
                target: targets::SIM_VIOLATION,
                t_ms,
                node,
                kind = "divergence",
                expected = %join_states(expected),
                actual = %join_states(actual),
            );
        }
    }
}

/// A member-state map as `address state, ...`.
fn join_states(states: &BTreeMap<Peer, MemberState>) -> String {
    join(states.iter().map(|(peer, state)| format!("{peer} {state}")))
}

/// Join anything displayable into one comma-separated string.
fn join<T: std::fmt::Display>(items: impl Iterator<Item = T>) -> String {
    items
        .map(|item| item.to_string())
        .collect::<Vec<_>>()
        .join(", ")
}
