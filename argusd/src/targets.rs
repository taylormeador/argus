//! Log targets and the logging strategy.
//!
//! # Strategy
//!
//! Logs are structured `tracing` events, not formatted strings. Each one carries named
//! fields, so the output can be filtered and queried rather than read top to bottom.
//!
//! **Two outputs** (set up in the `argus-sim` binary):
//! - **Console:** compact and quiet by default. Turn things on with `RUST_LOG`, e.g.
//!   `RUST_LOG=info,sim::message=debug`. Filters match by prefix, so `sim=debug` enables
//!   every `sim::*` target.
//! - **JSON trace file:** every event at debug and above, from all targets, written to
//!   `runs/seed-<seed>.jsonl`. This is where to debug a run. Query it with `jq`, e.g.
//!   `jq 'select(.span.node == "10.0.0.1:8080")' runs/seed-42.jsonl`.
//!
//! **Spans carry the context.** The simulator handles each delivery inside a `deliver`
//! span and each per-node tick inside a `tick` span. Both carry `t_ms` (sim time since
//! start) and `node`. Anything logged while handling that event, including logs inside
//! the core, gets those fields automatically, so log lines never need to repeat them.
//!
//! **Field conventions:** `field = %value` records the `Display` form (short, e.g. a
//! `Peer` as `10.0.0.1:8080`), and `field = ?value` records the `Debug` form (everything).
//!
//! **Targets** are the constants below. Use them with `target: targets::NAME` so the list
//! stays in one place. Logs without an explicit target use their module path, e.g. the
//! core's logs use `argusd::node`.

/// Start and end of a simulation run. Fields: `seed` at start, `t_ms` at end.
pub const SIM_RUN: &str = "sim::run";

/// The fault plan, logged once at construction, one event per scheduled fault.
/// Fields: `t_ms`, `node`, `fault`: "node down" / "node up" (crash, then reboot as a fresh
/// node), "node pause" / "node resume" (frozen with memory intact; arriving messages are
/// buffered), or "network down" / "network up" (still running, no network).
pub const SIM_PLAN: &str = "sim::plan";

/// A message's outcome, logged once at the moment it is decided:
/// - at send time, in a `send` span for the sender, if it never leaves the sender;
/// - otherwise at delivery time, in a `deliver` span for the receiver.
///
/// Fields: `from`, `to`, `msg` (the message plus any piggybacked gossip), and `status`:
/// - "delivered". If it had been buffered at a paused node, `buffered_since` is the sim ms it
///   arrived, and this event is logged when the node resumes.
/// - "dropped", with a `reason`: "sender <state>" or "sim ended" at send time, "node <state>"
///   or "no route" at delivery time.
/// - "buffered": it arrived at a paused node and is held until the node resumes. Not a final
///   outcome; the same message is logged again, as "delivered", at resume.
///
/// Traces from before this target existed log `sim::deliver` instead: one event per arrival,
/// then a second one with `status = "not delivered"` if it was dropped.
pub const SIM_MESSAGE: &str = "sim::message";

/// A fault being applied during the run. Fields: `t_ms`, `node`, `fault` (same values as
/// `sim::plan`).
pub const SIM_FAULT: &str = "sim::fault";

/// A node's state right after it handles a tick or a message, logged inside that event's
/// span (so it carries `t_ms` and `node`). Only the "after" is logged: a node's state before
/// an event is its previous snapshot. Fields: `incarnation` (the node's own), `members`
/// (each as `address state #incarnation`), `buffer` (each update as
/// `address state #incarnation sent:<times piggybacked>`).
pub const NODE_STATE: &str = "sim::state";

/// A broken rule, logged once per violation when the run ends (at error level, so it also
/// shows on the console by default). Fields: `t_ms`, `node` (an address, or "cluster"),
/// `kind`, and the kind's own data. For `divergence`: `expected` and `actual`, each as
/// `address state, ...`.
pub const SIM_VIOLATION: &str = "sim::violation";

/// A node's view of a member changing, logged by the core (so in the sim it carries the
/// observing node in its span). Fields: `peer`, `from` (`state #incarnation`, or "new" for a
/// member the node hadn't heard of), `to`. When a node refutes a suspect or dead update
/// about itself, it logs this with `peer` set to itself, `from` set to the update it heard,
/// `to` set to its new alive incarnation, and `refute = true`.
pub const MEMBER_TRANSITION: &str = "node::transition";
