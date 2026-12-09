# Queries over simulator traces (runs/seed-<seed>.jsonl). Node and peer arguments are full
# addresses, e.g. 10.0.0.1:8080. Times are sim milliseconds. Targets are documented in
# argusd/src/targets.rs. Each query prints a header describing its columns to stderr, so it
# shows in the terminal but stays out of pipes.

# List recipes
default:
    @just --list

# Run the seed sweep. Stops at the first failing seed and keeps its trace.
sim:
    cargo run --bin argus-sim --features sim

# The fault plan, then the faults as they happened
plan trace:
    @echo "# [target, t_ms, node, fault]  (sim::plan is the schedule, sim::fault is when it happened)" >&2
    @jq -c 'select(.target == "sim::plan" or .target == "sim::fault") | [.target, .fields.t_ms, .fields.node, .fields.fault]' {{trace}}

# Why a run failed
violations trace:
    @echo "# one violation per line: t_ms, node, kind, expected, actual" >&2
    @jq -c 'select(.target == "sim::violation") | .fields' {{trace}}

# Membership changes as [t_ms, observer, peer, from, to], optionally only those about one peer
transitions trace peer="":
    @echo "# [t_ms, observer, peer, from, to]  (\"refute\" at the end when a node refutes a rumor about itself)" >&2
    @jq -c --arg peer "{{peer}}" 'select(.target == "node::transition" and ($peer == "" or .fields.peer == $peer)) | [.span.t_ms, .span.node, .fields.peer, .fields.from, .fields.to] + (if .fields.refute then ["refute"] else [] end)' {{trace}}

# Messages to or from a node, optionally between two times. Every message appears once, with its outcome
messages trace node from="0" to="999999999":
    @echo "# [t_ms, from, to, message [gossip...], status, reason, buffered_since]  (status: delivered, dropped, or buffered at a paused node; dropped at send: t_ms is the send time)" >&2
    @jq -c --arg node "{{node}}" --argjson from {{from}} --argjson to {{to}} 'select((.target == "sim::message" or .target == "sim::deliver") and (.fields.from == $node or .fields.to == $node) and .span.t_ms >= $from and .span.t_ms <= $to) | [.span.t_ms, .fields.from, .fields.to, .fields.msg, .fields.status, .fields.reason, .fields.buffered_since]' {{trace}}

alias deliveries := messages

# One node's run in order: its faults, the messages it sent and received, and the changes it saw
timeline trace node:
    @echo "# [t_ms, \"fault\", fault] | [t_ms, \"message\", from, to, message, status, reason, buffered_since] | [t_ms, \"transition\", peer, from, to]" >&2
    @jq -c --arg node "{{node}}" 'select((.target == "sim::fault" and .fields.node == $node) or ((.target == "sim::message" or .target == "sim::deliver") and (.fields.from == $node or .fields.to == $node)) or (.target == "node::transition" and .span.node == $node)) | if .target == "sim::fault" then [.fields.t_ms, "fault", .fields.fault] elif .target == "node::transition" then [.span.t_ms, "transition", .fields.peer, .fields.from, .fields.to] else [.span.t_ms, "message", .fields.from, .fields.to, .fields.msg, .fields.status, .fields.reason, .fields.buffered_since] end' {{trace}}

# Each node's last state snapshot: [node, incarnation, members]
final trace:
    @echo "# [node, own incarnation, members]" >&2
    @jq -s -c 'map(select(.target == "sim::state")) | group_by(.span.node) | map(last) | .[] | [.span.node, .fields.incarnation, .fields.members]' {{trace}}

# What every node believes at a moment: each node's last state snapshot at or before t_ms
beliefs trace at:
    @echo "# [node, own incarnation, members]  as of t_ms={{at}}" >&2
    @jq -s -c --argjson at {{at}} 'map(select(.target == "sim::state" and .span.t_ms <= $at)) | group_by(.span.node) | map(last) | .[] | [.span.node, .fields.incarnation, .fields.members]' {{trace}}

# Open viz.html in a browser on your workstation and drag the trace (.jsonl or .jsonl.gz) onto it.
# Print the scp command to run on your workstation to fetch the viewer and a trace
viz trace:
    @test -f "{{trace}}" || { echo "no such trace: {{trace}}" >&2; exit 1; }
    @echo "scp {{env_var('USER')}}@$(hostname):{{justfile_directory()}}/tools/viz.html {{env_var('USER')}}@$(hostname):$(realpath {{trace}}) ."
