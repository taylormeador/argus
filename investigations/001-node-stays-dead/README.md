# 001: Node stays dead

## Reproduction

| | |
|---|---|
| Commit | `363ecce54aad4ba575a37d31a02690748f432dff` |
| Seed | `42` |
| Toolchain | `rustc 1.99.1 (58cf8f9c3 2026-10-13)` |

Run parameters, hardcoded in `argusd/src/bin/argus-sim.rs` at that commit:

| Parameter | Value |
|---|---|
| Nodes | 3 (`10.0.0.0`–`10.0.0.2`, port 8080; every node seeded with `10.0.0.0`) |
| Protocol period | 1s |
| Chaos phase | 25 periods |
| Quiet phase | 25 periods |
| Driver tick | 100ms |

```sh
git checkout 363ecce
cargo run --bin argus-sim --features sim
```

Expected output: `seed 42: FAILED (trace: runs/seed-42.jsonl)`, followed by the violations.

### Trace

`seed-42.jsonl.gz` is the full trace of this run (2,080 events, JSON Lines). It was
regenerated at the commit above and matches the original run exactly, apart from the
wall-clock `timestamp` field. Read it with:

```sh
zcat seed-42.jsonl.gz | jq -c '...'
```

Each entry has a `target` (see `argusd/src/targets.rs` for what each one logs), its
`fields`, and, for anything logged while a node handled an event, a `span` with that
node's address and the sim time `t_ms`.

## Symptom

The run produces two violations in the end of run convergence check. This check makes sure that all nodes have the same member list/states recorded locally. In this run, both .0 and .2 had .1 marked as dead even though it was alive through the entire quiet phase.

## Investigation

I looked through the jsonl file from the beginning and tried to piece together the rough shape of what happened. The key things I wanted to establish before looking too deeply in the code: 

 - Was the node ever alive according to its peers?
 - When was it considered dead?
 - When did it boot again after the crash?
 - What did it do after booting?

Everything was as expected except for post-boot. The node resumed exchanging messages just fine, but the other nodes never recognized it as alive. This was enough info for me to try to start reasoning about what was happening. I know that peers are only moved from dead to alive when they send an alive message about themselves. Or at least, that was my intention when writing the code.

Inspecting things from .1's point of view showed that .1 knew about the other nodes and that they were alive, as expected.
`jq -c 'select(.target=="sim::state" and .span.node=="10.0.0.1:8080") | [.span.t_ms, .fields]' runs/seed-42.jsonl`

What is more telling is the delivery target logs. 
`jq -c 'select(.target=="sim::deliver" and .span.node=="10.0.0.1:8080") | [.span.t_ms, .fields]' runs/seed-42.jsonl`

```
[18210,{"from":"10.0.0.0:8080","to":"10.0.0.1:8080","msg":"Ping(23) [10.0.0.1:8080 Dead #0]","status":"not delivered"}]                                                                           
[18211,{"from":"10.0.0.2:8080","to":"10.0.0.1:8080","msg":"Ping(22) [10.0.0.1:8080 Dead #0]"}]                                                                                                                     
[18211,{"from":"10.0.0.2:8080","to":"10.0.0.1:8080","msg":"Ping(22) [10.0.0.1:8080 Dead #0]","status":"not delivered"}]                                                                                            
[25014,{"from":"10.0.0.2:8080","to":"10.0.0.1:8080","msg":"Ack(11) [10.0.0.0:8080 Suspect #0]"}]                                                                                                                   
[25111,{"from":"10.0.0.0:8080","to":"10.0.0.1:8080","msg":"Ack(12) [10.0.0.0:8080 Alive #1]"}]                                                                                                                     
[25207,{"from":"10.0.0.0:8080","to":"10.0.0.1:8080","msg":"Ack(13) [10.0.0.0:8080 Alive #1]"}]                                                                                                                     
[25311,{"from":"10.0.0.2:8080","to":"10.0.0.1:8080","msg":"Ack(14) [10.0.0.0:8080 Alive #1]"}]                                                                                                                     
[25409,{"from":"10.0.0.2:8080","to":"10.0.0.1:8080","msg":"Ack(15) [10.0.0.0:8080 Alive #1]"}]                                                                                                                     
[25508,{"from":"10.0.0.0:8080","to":"10.0.0.1:8080","msg":"Ack(16)"}]                                                                                                                                              
[25610,{"from":"10.0.0.2:8080","to":"10.0.0.1:8080","msg":"Ack(17)"}]                                                                                                                                              
[25703,{"from":"10.0.0.0:8080","to":"10.0.0.1:8080","msg":"Ack(18)"}]                                                                                                                                              
[25812,{"from":"10.0.0.2:8080","to":"10.0.0.1:8080","msg":"Ack(19)"}]                                                                                                                                              
[25908,{"from":"10.0.0.2:8080","to":"10.0.0.1:8080","msg":"Ack(20)"}]                                                                                                                                              
[26010,{"from":"10.0.0.2:8080","to":"10.0.0.1:8080","msg":"Ack(21)"}]
[26106,{"from":"10.0.0.0:8080","to":"10.0.0.1:8080","msg":"Ack(22)"}]
```

There are no dead/suspect piggybacks in the messages to .1 after it booted, so it never has a chance to send an alive. I could also have looked at the messages delivered to either other node and seen that there was never an alive piggyback for .1 but this just happens to be the order I went in. Nodes only piggyback updates up to a certain amount of times and then they forget the update. I considered adding logging to show what each nodes update buffer looks like but it's actually not required in this case since I know the buffer is smaller than the per-message limit. I know I'm getting each node's full buffer so the absence of a piggyback is the same as it not being the buffer. 

## Root cause

The buffer has a limit on how many times it will piggyback a message before it is removed and not sent anymore. Both nodes reached that point before .1 booted, so it never knew it was suspect or dead, and therfore never sent an alive. This means that other nodes never change the state of this node to alive in their member list, despite it sending and receiving messages.

## Options

This is actually related to an ongoing problem I have had with implementing this algorithm based on the SWIM paper. From what I can tell, the authors did not build in any way for a dead node to come back to life. The original paper treats any dead message of any incarnation as unable to be overridden. I thought I had solved this by altering the message precedence rules to allow any higher incarnation message to override a lower incarnation message, even if it was a dead message. And I still think this could work, but here we see an example of where it fails.

#### Option 1
One option could be to allow nodes to mark a node as alive when it gets a ping or an ack. I have considered this at several points but I think that's a bad idea because then we have to handle incarnation ordering in two places: the piggyback and the message processing itself. This may not seem so bad on the face of it, it would be the same logic on the incoming side. But it means that a node would have to somehow know when to increment its incarnation number and send that to everyone it pings/acks. But it doesn't know what other nodes think it's incarnation number is, or that any nodes think it's suspected/dead. So it makes sense to have a node only increment its incarnation number in one case: when it hears that someone thinks it's suspect/dead.

#### Option 2
Another idea is to have the buffer keep the most recent update for each peer indefinitely. Then you would expect for the node to hear about its death eventually. But that's not the case since messages with lower piggyback count are preferred. So in a cluster with membership churning always happening, it could be the case that there's always enough newer messages to fill the piggyback and the dead message is delayed indefinitely. There are other problems with this, I think namely that the piggyback is always full which works against SWIM's aim of using minimal bandwidth. Also what if a node truly is dead and never comes back? We are holding on to that message forever, or coming up with a special way to clean up a routine event.

#### Option 3
I could make sure a node always sends what it believes about the node it is sending to. Then a node always hears about what other nodes think of it, even if there's no recent update. This seems pretty simple and like it would cover my bases.

#### Option 4
Full state sync. This idea comes from researching how memberlist and other prod implementations of this type of system work. Basically when a node joins a cluster, and at period times during membership, nodes will perform a full state sync where they send a different type of message that has the full member list. This is a large message but it's only sent periodically which means you could tune the frequency of that sync and avoid unneccessary network bandwidth usage if it became an issue. This is something I planned to do in my original design docs but haven't implemented yet because I didn't think it was neccessary for the correctness of the core algorithm, but now I see that's wrong!

## Fix

| | |
|---|---|
| Commit | `18cfa5ddf565e413cd294446bd0da4e03891135d` |
| Files | `argusd/src/node.rs`, `argusd/src/simulator.rs` |

## Verification

Same seed, toolchain and run parameters as the reproduction, at the fix commit:

```sh
git checkout 18cfa5d
cargo run --bin argus-sim --features sim
```

Expected output: `seed 42: passed (trace: runs/seed-42.jsonl)`.

### Trace

`seed-42-fixed.jsonl.gz` is the full trace of this run (1,999 events). Two runs at
the fix commit produced identical traces, apart from the wall-clock `timestamp` field.
The fault plan is the same as in the failing run:

| t_ms | Node | Fault |
|---|---|---|
| 11000 | 10.0.0.1 | down |
| 20000 | 10.0.0.0 | down |
| 25000 | 10.0.0.1 | up |
| 25000 | 10.0.0.0 | up |

How each node's view of .1 changed after the reboots:

```sh
zcat seed-42-fixed.jsonl.gz | jq -c 'select(.target=="sim::state" and .span.node!="10.0.0.1:8080" and .span.t_ms>=25000) | [.span.t_ms, .span.node, (.fields.members | capture("10.0.0.1:8080 (?<s>\\w+ #\\d)").s)]'
```

| t_ms | Event |
|---|---|
| 25000 | .2 has .1 as `Dead #0` |
| 25009 | .0 (rebooted, empty view) learns .1 as `Alive #0` from .1's join sync |
| 30101 | .2's periodic sync reaches .0; .0 now has .1 as `Dead #0` |
| 31111 | .1 receives `[10.0.0.1:8080 Dead #0]` piggybacked on an Ack from .0 and refutes (incarnation 1) |
| 32103 | .0 has .1 as `Alive #1` |
| 33101 | .2 has .1 as `Alive #1` |

Final member lists at t=49900:

| Node | Members |
|---|---|
| 10.0.0.0 | `10.0.0.1 Alive #1`, `10.0.0.2 Alive #0` |
| 10.0.0.1 | `10.0.0.0 Alive #1`, `10.0.0.2 Alive #0` |
| 10.0.0.2 | `10.0.0.0 Alive #1`, `10.0.0.1 Alive #1` |
