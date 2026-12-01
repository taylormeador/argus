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
    state: SimNodeState, // up = true or down = false
}

// TODO eventually this should be something like paused, offline, crashed, restarted
#[derive(PartialEq)]
enum SimNodeState {
    Up,
    Down,
}

impl SimNode {
    fn is_deliverable(&self) -> bool {
        self.state == SimNodeState::Up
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
    incoming: argusd::node::Incoming,
    outgoing: argusd::node::Outgoing,
    now: Instant, // time when delivery should be made
}

impl Sim {
    pub fn new(
        rng_seed: u64,
        protocol_period: Duration,
        num_periods: u32,
        driver_tick_length: Duration,
        num_nodes: u8,
    ) -> Self {
        let now = Instant::now();
        let sim_end = now + (protocol_period * num_periods);
        let mut nodes = BTreeMap::new();
        for i in 0..num_nodes {
            let advertised_address = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, i)), 8080);

            // TODO for now all nodes get the 0th node as a seed
            let mut peers = Vec::new();
            if i > 0 {
                let peer_address = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 0)), 8080);
                peers = vec![argusd::node::Peer {
                    address: peer_address,
                }];
            }

            let node = argusd::node::Node::new(advertised_address, now, rng_seed, peers);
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
                        let Some(sim_node) = self.nodes.get_mut(&data.outgoing.to) else {
                            panic!("no sim_node found for Delivery")
                        };
                        // TODO should the SimNode decide/know this? If it's not deliverable do we just discard the message?
                        // I think there might be some cases where the message just gets delivered later?
                        if sim_node.is_deliverable() {
                            let responses = sim_node
                                .node
                                .handle_message(data.incoming.clone(), data.now);
                            for outgoing in responses {
                                let incoming = argusd::node::Incoming {
                                    from: sim_node.node.advertised_address,
                                    envelope: outgoing.envelope.clone(),
                                };
                                let delivery_time =
                                // TODO want to make this more realistic. maybe theres a small chance of a huge delay but most delays are normal distributed in 5ms range
                                    now + Duration::from_millis(self.rng.random_range(1..5));
                                if delivery_time >= self.sim_end {
                                    continue;
                                }
                                let delivery_data = DeliveryData {
                                    incoming,
                                    outgoing,
                                    now: delivery_time,
                                }; // TODO do we need to store time on this? the queue is already keyed by time
                                self.queue
                                    .entry(delivery_time)
                                    .or_default()
                                    .push(Event::Delivery(delivery_data));
                            }
                        }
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
                        for sim_node in self.nodes.values_mut() {
                            let responses = sim_node.node.handle_tick(now);
                            for outgoing in responses {
                                let incoming = argusd::node::Incoming {
                                    from: sim_node.node.advertised_address,
                                    envelope: outgoing.envelope.clone(),
                                };
                                let delivery_time =
                                // TODO want to make this more realistic. maybe theres a small chance of a huge delay but most delays are normal distributed in 5ms range
                                    now + Duration::from_millis(self.rng.random_range(1..10));

                                if delivery_time >= self.sim_end {
                                    continue;
                                }
                                let delivery_data = DeliveryData {
                                    incoming,
                                    outgoing,
                                    now: delivery_time,
                                }; // TODO do we need to store time on this? the queue is already keyed by time
                                self.queue
                                    .entry(delivery_time)
                                    .or_default()
                                    .push(Event::Delivery(delivery_data));
                            }
                        }
                    }
                };
            }
        }
    }
}
