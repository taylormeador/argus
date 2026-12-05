use std::fs::{self, File};
use std::sync::Mutex;
use std::time::Duration;

use argusd::simulator;
use tracing_subscriber::filter::{EnvFilter, LevelFilter};
use tracing_subscriber::prelude::*;

fn main() {
    let seed = 42;

    // Every run writes its full trace (debug and above, all targets) to a JSON Lines file.
    // Inspect it with e.g. `jq 'select(.span.node == "10.0.0.1:8080")' runs/seed-42.jsonl`
    fs::create_dir_all("runs").expect("could not create runs/ directory");
    let trace_path = format!("runs/seed-{seed}.jsonl");
    let trace_file = File::create(&trace_path).expect("could not create trace file");

    let console = tracing_subscriber::fmt::layer()
        .compact()
        .with_filter(EnvFilter::from_default_env());
    let json = tracing_subscriber::fmt::layer()
        .json()
        .with_current_span(true)
        .with_span_list(false)
        .with_writer(Mutex::new(trace_file))
        .with_filter(LevelFilter::DEBUG);
    tracing_subscriber::registry()
        .with(console)
        .with(json)
        .init();

    let mut sim = simulator::Sim::new(
        seed,
        Duration::from_secs(1),
        25,
        25,
        Duration::from_millis(100),
        3,
    );
    let report = sim.run();
    if report.passed() {
        println!("seed {}: passed (trace: {trace_path})", report.seed);
    } else {
        println!(
            "seed {}: FAILED (trace: {trace_path})\n{:#?}",
            report.seed, report.violations
        );
        std::process::exit(1);
    }
}
