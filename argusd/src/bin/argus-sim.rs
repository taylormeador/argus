use std::fs::{self, File};
use std::sync::Mutex;
use std::time::Duration;

use argusd::node::SWIMConfig;
use argusd::simulator;
use tracing_subscriber::filter::{EnvFilter, LevelFilter};
use tracing_subscriber::prelude::*;

fn main() {
    fs::create_dir_all("runs").expect("could not create runs/ directory");

    for i in 0..100 {
        let rng_seed = i * 42;
        let num_chaos_periods = 25;
        let num_quiet_periods = 25;
        let driver_tick_length = Duration::from_millis(10);
        let num_nodes = 3;
        let sim_config = simulator::SimConfig {
            rng_seed,
            num_chaos_periods,
            num_quiet_periods,
            driver_tick_length,
            num_nodes,
        };

        let swim_config = SWIMConfig {
            protocol_period: Duration::from_millis(1000),
            ping_timeout: Duration::from_millis(500),
            sync_interval: Duration::from_secs(15),
            piggyback_lambda: 4,
            suspect_timeout_lambda: 5,
            probing_subgroup_size: 3,
        };

        // Every run writes its full trace (debug and above, all targets) to its own JSON Lines file.
        // Passing runs delete theirs; the sweep stops at the first failure and keeps its trace.
        // Inspect it with e.g. `jq 'select(.span.node == "10.0.0.1:8080")' runs/seed-42.jsonl`
        let trace_path = format!("runs/seed-{rng_seed}.jsonl");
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
        let subscriber = tracing_subscriber::registry().with(console).with(json);

        // The subscriber only applies inside the closure, so each run logs to its own file.
        let report = tracing::subscriber::with_default(subscriber, || {
            simulator::Sim::new(sim_config, swim_config).run()
        });

        if report.passed() {
            fs::remove_file(&trace_path).expect("could not delete trace file");
            println!("seed {}: passed", report.seed);
        } else {
            println!(
                "seed {}: FAILED (trace: {trace_path})\n{:#?}",
                report.seed, report.violations
            );
            std::process::exit(1);
        }
    }
}
