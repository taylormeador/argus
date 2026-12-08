# 002: Seed node stays dead

## Reproduction

| | |
|---|---|
| Commit | `912d28a2d01b832e7c3ae4fd8dbd00be659c7373` |
| Seed | `84` |
| Toolchain | `rustc 1.99.1 (58cf8f9c3 2026-10-13)` |

Run parameters, hardcoded in `argusd/src/bin/argus-sim.rs` at that commit:

| Parameter | Value |
|---|---|
| Nodes | 3 (`10.0.0.0`–`10.0.0.2`, port 8080; every node except `10.0.0.0` seeded with `10.0.0.0`, which has no seed) |
| Chaos phase | 25 periods |
| Quiet phase | 25 periods |
| Driver tick | 10ms |
| Protocol period | 1s |
| Ping timeout | 500ms |
| Sync interval | 15s |
| Piggyback λ | 4 |
| Suspicion timeout λ | 5 |
| Ping-req subgroup size | 3 |

The binary sweeps seeds `0, 42, 84, ...` and stops at the first failure, which is seed 84:

```sh
git checkout 912d28a
cargo run --bin argus-sim --features sim
```

Expected output: `seed 0: passed`, `seed 42: passed`, then
`seed 84: FAILED (trace: runs/seed-84.jsonl)` followed by the violations.

### Trace

`seed-84.jsonl.gz` is the full trace of this run (17,180 events, JSON Lines). Two runs at
the commit above produced identical traces, apart from the wall-clock `timestamp` field.

The `just` recipes at the repo root read the uncompressed file:

```sh
gunzip -k seed-84.jsonl.gz
just violations seed-84.jsonl
```

Each entry has a `target` (see `argusd/src/targets.rs` for what each one logs), its
`fields`, and, for anything logged while a node handled an event, a `span` with that
node's address and the sim time `t_ms`.

## Symptom

All nodes failed the final convergence check. Node .0 had no member list, and the other two nodes had .0 as dead.

## Investigation

.0 is the seed node for all the other nodes, and it has no seed node, so I figured that might have something to do with it. I had actually already thought about the case where the seed node becomes permanently "orphaned" and had written a TODO about this when I was doing my last investigation. Basically I realized that the same thing that happened to the .1 node where it never got a chance the refute it's suspect/dead status, would not be fixed by the changes I made in that investigation. Since the .0 has no seed, it doesn't sync with anyone when it starts up. So if all the other nodes consider it suspect/dead and stop gossiping about it, it will never have a chance to refute it. Since I had already thought about this case, I had an easy time investigating. If we examine the state changes.

`just timeline runs/seed-84.jsonl 10.0.0.0:8080` shows

```
[24014,"deliver","10.0.0.1:8080","10.0.0.0:8080","Ping(30)",null]
[24014,"deliver","10.0.0.1:8080","10.0.0.0:8080","Ping(30)","not delivered"]
[24513,"deliver","10.0.0.2:8080","10.0.0.0:8080","Ping(16)",null]
[24513,"deliver","10.0.0.2:8080","10.0.0.0:8080","Ping(16)","not delivered"]
[25000,"fault","up"]
[25408,"deliver","10.0.0.2:8080","10.0.0.0:8080","Ping(17)",null]
[25416,"deliver","10.0.0.0:8080","10.0.0.2:8080","Ack(17)",null]
[26018,"deliver","10.0.0.1:8080","10.0.0.0:8080","Ping(32)",null]
[26025,"deliver","10.0.0.0:8080","10.0.0.1:8080","Ack(32)",null]
```

So we can see that after the node comes back up, it never receives any gossip about itself. It successfully ACKs but as explained in the first investigation, this is not a good criterion for refutation. Refutation can only happen via gossip/piggyback. This could actually happen to any node that has no peers that are alive. There are no other cases of that in the simulation but it's easy to see that if a node doesn't perform a sync then it will never hear about its death. And if none of its seeds are alive, then it will never perform a sync.

I wanted to understand what was happening from other node's perspectives so I also looked at 

`just transitions runs/seed-84.jsonl 10.0.0.0:8080`

```
# [t_ms, observer, peer, from, to]  ("refute" at the end when a node refutes a rumor about itself)
[21010,"10.0.0.1:8080","10.0.0.0:8080","Alive #0","Suspect #0"]
[21408,"10.0.0.2:8080","10.0.0.0:8080","Alive #0","Suspect #0"]
[26020,"10.0.0.1:8080","10.0.0.0:8080","Suspect #0","Dead #0"]
[26410,"10.0.0.2:8080","10.0.0.0:8080","Suspect #0","Dead #0"]
```

`just beliefs runs/seed-84.jsonl 25408`

```
# [node, own incarnation, members]  as of t_ms=25408.
["10.0.0.0:8080",0,""]
["10.0.0.1:8080",0,"10.0.0.0:8080 Suspect #0, 10.0.0.2:8080 Alive #1"]
["10.0.0.2:8080",1,"10.0.0.0:8080 Suspect #0, 10.0.0.1:8080 Alive #0"]
```

This shows that both nodes considered .0 suspect until AFTER it booted back up. So they pinged it while it was still suspect and got responses. We could have already deduced this from .0's timeline (since nodes only ping alive/suspect members), but it confirms what the other nodes believed at the time.

## Root cause

The seed node never hears about its own suspect/death state so it never refutes it.

## Options

I could give this node a seed. In a real deployment, the seed file would contain at least one peer, and would likely contain the most recently known complete peer list. In this case, since the other nodes are alive, this would work no matter what node I picked. But this is not guaranteed, a seed list could always contain only dead nodes. Also, imagine if two nodes were each other's seed and they both went down and came back up. They would form a membership partition or island and would never merge with the main cluster.

I could again consider the "tell a node what you believe about it" idea from investigation 1. This would have worked in this case, but I still don't think it's a complete solution. If all nodes come to believe that a node is dead, and then that node boots, no members would ever try to ping the resurrected node. Therefore, it would still never have a shot at refutation.

I could have members periodically try to sync with dead nodes. This would be a complete solution, I think? The downside is that if a node is truly permanently dead, we would have to either accept that this ping is wasteful, or find a way to clean it up and remove a member once we know for sure it's actually dead.

## Fix

| | |
|---|---|
| Commit | `e0b058402e2a0fba56228cc813c03a6bd01c981a` |
| Files | `argusd/src/node/mod.rs` |

In the existing sync block, I added another sync message that goes to a random dead peer. This resulted in passing all 10 seeds. Since the dead member is selected randomly, there is a chance that it could be missed for a few sync periods. But I don't think this would matter unless we had a really high percentage of dead nodes. I think I could create some simulations where I try to find where this method breaks down, but at this point I'm more interested in adding features I will actually use. Another downside of my implementation is that there is no reaping of dead members, so they stay in the list and are sync targets forever. This is something that would definitely need to be solved in a production grade implementation, but is not a priority for me.

## Verification

Same toolchain and run parameters as the reproduction, at the fix commit:

```sh
git checkout e0b0584
cargo run --bin argus-sim --features sim
```

Expected output: `seed 0: passed` through `seed 378: passed` (all 10 seeds in the sweep).

### Trace

`seed-84-fixed.jsonl.gz` is the full trace of seed 84 at the fix commit (15,256 events). The
sweep deletes traces of passing runs, so it was captured with the delete in
`argusd/src/bin/argus-sim.rs` commented out. Two runs produced identical traces, apart from
the wall-clock `timestamp` field.

The fault plan is the same as in the failing run:

| t_ms | Node | Fault |
|---|---|---|
| 7000 | 10.0.0.2 | down |
| 12395 | 10.0.0.2 | up |
| 20000 | 10.0.0.0 | down |
| 25000 | 10.0.0.0 | up |

```sh
gunzip -k seed-84-fixed.jsonl.gz
just transitions seed-84-fixed.jsonl 10.0.0.0:8080
just deliveries seed-84-fixed.jsonl 10.0.0.0:8080 25000 27500
```

```
# [t_ms, observer, peer, from, to]  ("refute" at the end when a node refutes a rumor about itself)
[21010,"10.0.0.1:8080","10.0.0.0:8080","Alive #0","Suspect #0"]
[21408,"10.0.0.2:8080","10.0.0.0:8080","Alive #0","Suspect #0"]
[26020,"10.0.0.1:8080","10.0.0.0:8080","Suspect #0","Dead #0"]
[26410,"10.0.0.2:8080","10.0.0.0:8080","Suspect #0","Dead #0"]
[27413,"10.0.0.0:8080","10.0.0.0:8080","Dead #0","Alive #1","refute"]
[27415,"10.0.0.2:8080","10.0.0.0:8080","Dead #0","Alive #1"]
[27427,"10.0.0.1:8080","10.0.0.0:8080","Dead #0","Alive #1"]
```

| t_ms | Event |
|---|---|
| 25000 | .0 reboots with an empty member list |
| 25408, 26018 | .2 and .1 ping .0 (still `Suspect #0`); .0 acks with no gossip, as in the failing run |
| 26020, 26410 | .1 and .2 mark .0 `Dead #0` |
| 27413 | .2's periodic sync goes to an alive peer (.1) and to a random dead peer (.0): `Sync [10.0.0.0:8080 Dead #0] [10.0.0.1:8080 Alive #0] [10.0.0.2:8080 Alive #1]` |
| 27413 | .0 refutes (incarnation 1) and learns .1 and .2 from the sync |
| 27415 | .0's `SyncAck` carries `10.0.0.0:8080 Alive #1`; .2 now has .0 as `Alive #1` |
| 27427 | .0, now with alive members, sends its first sync to .1; .1 now has .0 as `Alive #1` |

Final member lists at t=49990:

| Node | Members |
|---|---|
| 10.0.0.0 | `10.0.0.1 Alive #0`, `10.0.0.2 Alive #1` |
| 10.0.0.1 | `10.0.0.0 Alive #1`, `10.0.0.2 Alive #1` |
| 10.0.0.2 | `10.0.0.0 Alive #1`, `10.0.0.1 Alive #0` |
