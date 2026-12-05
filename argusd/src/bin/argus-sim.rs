use std::time::{Duration, Instant};
use tracing::{debug, error, info};

use argusd::simulator;

fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let mut sim = simulator::Sim::new(
        42,
        Duration::from_secs(1),
        25,
        25,
        Duration::from_millis(100),
        3,
    );
    let report = sim.run();
    if report.passed() {
        println!("seed {}: passed", report.seed);
    } else {
        println!("seed {}: FAILED\n{:#?}", report.seed, report.violations);
        std::process::exit(1);
    }
}
