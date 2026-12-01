use rand::RngExt;
use rand::SeedableRng;
use rand::rngs::StdRng;
use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::{Duration, Instant};
use tracing::{debug, error, info};

pub struct Sim {
    rng: StdRng,
    queue: BTreeMap<Instant, Vec<Event>>,
    nodes: BTreeMap<argusd::node::Peer, SimNode>,
    driver_tick_length: Duration,
    sim_end: Instant,
}

struct SimNode {
    node: argusd::node::Node,
    state: SimNodeState,
}

// TODO eventually this should be something like paused, offline, crashed, restarted
#[derive(PartialEq)]
enum SimNodeState {
    Up,
    // TODO this is functionally the same as Down I think?
    // Paused,      // Cannot process ticks or network
    Offline,     // Unreachable via network from anywhere
    Partitioned, // Unreachable via network from nodes outside partition
    Down,        // Crashed, rebooting, etc.
}

impl SimNodeState {
    fn to_member_state(&self) -> argusd::node::MemberState {
        match self {
            SimNodeState::Up => argusd::node::MemberState::Alive,
            SimNodeState::Offline => argusd::node::MemberState::Dead,
            SimNodeState::Partitioned => argusd::node::MemberState::Dead, // This is not a terminal state, partitions will heal before quiet phase
            SimNodeState::Down => argusd::node::MemberState::Dead,
        }
    }
}

impl SimNode {
    fn is_deliverable(&self) -> bool {
        self.state == SimNodeState::Up // TODO or node is in same partition
    }
}

// TODO could eventually have OS pause, network partition, node failure, etc as events
#[derive(Debug)]
enum Event {
    Delivery(DeliveryData),
    Tick(Instant),
}

// A pair of Incoming/Outgoing structs, packaging the req/resp that the driver normally handles
#[derive(Debug)]
struct DeliveryData {
    to: argusd::node::Peer,
    incoming: argusd::node::Incoming,
}

impl Sim {
    pub fn new(
        rng_seed: u64,
        protocol_period: Duration,
        num_periods: u32,
        driver_tick_length: Duration,
        num_nodes: u64,
    ) -> Self {
        let now = Instant::now();
        let sim_end = now + (protocol_period * num_periods);
        let mut nodes = BTreeMap::new();
        for i in 0..num_nodes {
            let advertised_address =
                SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, i as u8)), 8080);

            // TODO for now all nodes get the 0th node as a seed
            let mut peers = Vec::new();
            if i > 0 {
                let peer_address = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 0)), 8080);
                peers = vec![argusd::node::Peer {
                    address: peer_address,
                }];
            }

            let node = argusd::node::Node::new(advertised_address, now, rng_seed + i, peers);
            nodes.insert(
                argusd::node::Peer {
                    address: advertised_address,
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

        // TODO seed the queue with Event pairs simulating chaos.

        let rng = StdRng::seed_from_u64(rng_seed);
        Sim {
            rng,
            queue,
            nodes,
            driver_tick_length,
            sim_end,
        }
    }

    pub fn run(&mut self) {
        info!("===== Starting Simulation =====");
        loop {
            let Some((now, events)) = self.queue.pop_first() else {
                info!("No more events in queue");
                info!("===== End Simulation =====");
                break;
            };

            for event in events {
                match event {
                    Event::Delivery(data) => {
                        info!("{:?}", data);
                        let Some(sim_node) = self.nodes.get_mut(&data.to) else {
                            panic!("no sim_node found for Delivery")
                        };
                        // TODO should the SimNode decide/know this? If it's not deliverable do we just discard the message?
                        // I think there might be some cases where the message just gets delivered later?
                        let mut to_send = Vec::new();
                        if sim_node.is_deliverable() {
                            let responses = sim_node.node.handle_message(data.incoming, now);
                            for resp in responses {
                                to_send.push((sim_node.node.advertised_address, resp))
                            }
                        }
                        self.send(to_send, now);
                    }
                    Event::Tick(now) => {
                        // Queue the next tick. TODO add jitter, pauses, etc
                        let next_tick = now + self.driver_tick_length;
                        if next_tick < self.sim_end {
                            self.queue
                                .entry(next_tick)
                                .or_default()
                                .push(Event::Tick(next_tick));
                        }

                        // Send the tick to each node
                        let mut to_send = Vec::new();
                        for sim_node in self.nodes.values_mut() {
                            let responses = sim_node.node.handle_tick(now);
                            for resp in responses {
                                to_send.push((sim_node.node.advertised_address, resp))
                            }
                        }
                        self.send(to_send, now);
                    }
                };
            }
        }
        self.check_end_of_run();
    }

    fn send(&mut self, responses: Vec<(argusd::node::Peer, argusd::node::Outgoing)>, now: Instant) {
        for (peer, outgoing) in responses {
            let incoming = argusd::node::Incoming {
                from: peer,
                envelope: outgoing.envelope,
            };
            // TODO want to make this more realistic. maybe theres a small chance of a huge delay but most delays are normal distributed in 5ms range
            let delivery_time = now + Duration::from_millis(self.rng.random_range(1..10));

            if delivery_time >= self.sim_end {
                continue;
            }
            let delivery_data = DeliveryData {
                to: outgoing.to,
                incoming,
            };
            self.queue
                .entry(delivery_time)
                .or_default()
                .push(Event::Delivery(delivery_data));
        }
    }

    // Called at the end of a run to check that the final state aligns with expected state
    fn check_end_of_run(&self) {
        // Check that node member lists converge
        // We check this by building a master list with all nodes and their states
        // Then we compare each nodes member list against a copy of our master list that does not include the target node
        let mut master_node_states = BTreeMap::new();
        for (peer, sim_node) in self.nodes.iter() {
            let member_state = sim_node.state.to_member_state();
            master_node_states.insert(*peer, member_state);
        }

        for (peer, sim_node) in self.nodes.iter() {
            let Some(val) = master_node_states.remove(peer) else {
                error!("no value found in master_node_states");
                continue;
            };
            if master_node_states != sim_node.node.member_states() {
                error!("node: {:?} has wrong states", peer);
            }
            master_node_states.insert(*peer, val);
        }
        info!("member states check complete")
    }
}
