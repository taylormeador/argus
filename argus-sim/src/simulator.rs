use rand::RngExt;
use rand::SeedableRng;
use rand::rngs::StdRng;
use rand::seq::IteratorRandom;

struct Sim {
    rng: StdRng,
    queue: BTreeMap<Instant, Vec<Event>,
    nodes: BTreeMap<Peer, SimNode>,
}

struct SimNode {
    node: node::Node,
    state: bool, // up = true or down = false
}

// TODO could eventually have OS pause, network partition, node failure, etc as events
enum Event {
    Delivery(incoming),
    Tick(instant),
}

// We can seed the queue with all the ticks and any other Events that are not dependent on nodes
fn seed_queue(&mut self) {
    
}

fn run(&mut self) {
    let now = self.queue.keys().first();
    let events = self.queue.pop_first();
    for event in events {
        let outgoing_messages = self.handle_event(event);
        for outgoing in outgoing_messages {
            let delivery_time = now + rng::choose();
            self.queue[delivery_time].push(outgoing);
        }
    }
}

fn handle_event(&mut self) {
    match event {
        Event::Delivery(incoming) => node.handle_message(incoming),
        Event::Tick(instant) => node.handle_time(instant),
    };
}



