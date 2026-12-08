use super::*;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;

const NODE_A: Peer = Peer {
    address: SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 8080),
};
const NODE_B: Peer = Peer {
    address: SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)), 8080),
};
const NODE_C: Peer = Peer {
    address: SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 3)), 8080),
};

/// Node A, whose only peer is node B.
fn test_node(now: Instant) -> Node {
    Node::new(NODE_A.address, now, 42, vec![NODE_B], test_config())
}

/// The peers in a node's member list, in key order.
fn member_peers(node: &Node) -> Vec<Peer> {
    node.members.keys().copied().collect()
}

/// Only the pings in a batch of outgoing messages.
fn pings(resp: Vec<Outgoing>) -> Vec<Outgoing> {
    resp.into_iter()
        .filter(|out| matches!(out.envelope.message, Message::Ping(_)))
        .collect()
}

#[test]
fn no_ping_before_protocol_period() {
    let t0 = Instant::now();
    let mut node = test_node(t0);

    let resp_exp = Vec::new();
    let resp = node.handle_tick(t0 + Duration::from_millis(999));

    assert_eq!(pings(resp), resp_exp);
}

#[test]
fn pings_seed_after_protocol_period() {
    let t0 = Instant::now();
    let mut node = test_node(t0);

    let resp_exp = vec![Outgoing {
        to: NODE_B,
        envelope: Envelope {
            message: Message::Ping(1),
            piggyback: Vec::new(),
        },
    }];
    let resp = node.handle_tick(t0 + Duration::from_millis(1001));

    assert_eq!(pings(resp), resp_exp);
}

#[test]
fn ack_when_pinged() {
    let t0 = Instant::now();
    let mut node = test_node(t0);

    let req = Incoming {
        from: NODE_B,
        envelope: Envelope {
            message: Message::Ping(7),
            piggyback: Vec::new(),
        },
    };
    let payload_exp = Outgoing {
        to: NODE_B,
        envelope: Envelope {
            message: Message::Ack(7),
            piggyback: Vec::new(),
        },
    };
    let resp = node.handle_message(req, t0);

    assert_eq!(resp, vec![payload_exp]);
}

/// Tick the node every 100ms from `from_ms` to `to_ms` after t0, like the driver does.
fn tick(node: &mut Node, t0: Instant, from_ms: u64, to_ms: u64) {
    for ms in (from_ms..=to_ms).step_by(100) {
        let _ = node.handle_tick(t0 + Duration::from_millis(ms));
    }
}

#[test]
fn sole_member_suspected_after_ping_not_acked() {
    let t0 = Instant::now();
    let mut node = test_node(t0);

    // seed the ping
    let _ = node.handle_tick(t0 + Duration::from_millis(1001));

    // let the period expire without ack
    let _ = node.handle_tick(t0 + Duration::from_millis(2001));

    // B is suspected, not removed
    assert_eq!(node.members[&NODE_B].state, MemberState::Suspect);
}

#[test]
fn member_dead_after_suspect_timeout() {
    let t0 = Instant::now();
    let mut node = test_node(t0);

    // seed the ping
    let _ = node.handle_tick(t0 + Duration::from_millis(1001));

    // B acks the ping
    let payload = Incoming {
        from: NODE_B,
        envelope: Envelope {
            message: Message::Ack(1),
            piggyback: Vec::new(),
        },
    };
    let _ = node.handle_message(payload, t0);

    // B never acks again: suspected at the end of the next period,
    // then dead once the suspicion timeout (5 periods with one member) passes
    tick(&mut node, t0, 1101, 10001);

    // B is dead, but stays in the member list as a tombstone
    assert_eq!(node.members.len(), 1);
    assert_eq!(node.members[&NODE_B].state, MemberState::Dead);
}

#[test]
fn two_nodes_find_each_other() {
    // A knows about B but B should find out about A
    let t0 = Instant::now();
    let mut node_a = test_node(t0);
    let mut node_b = Node::new(NODE_B.address, t0, 42, Vec::new(), test_config());

    // A's first tick syncs its full state, including itself, to B
    let payload = node_a.handle_tick(t0 + Duration::from_millis(1));
    let sync = payload
        .into_iter()
        .find(|out| out.envelope.message == Message::Sync)
        .expect("A should send a Sync on its first tick");
    let req = Incoming {
        from: NODE_A,
        envelope: sync.envelope,
    };

    let _ = node_b.handle_message(req, t0);

    // B should have A in the peer list
    assert_eq!(member_peers(&node_b), vec![NODE_A]);
}

#[test]
fn ping_req_begets_ping() {
    let t0 = Instant::now();
    let mut node_a = test_node(t0);

    // B sends a PingReq to A targeting C
    let ping_req = PingReq {
        seq: 50,
        target: NODE_C,
    };
    let req = Incoming {
        from: NODE_B,
        envelope: Envelope {
            message: Message::PingReq(ping_req),
            piggyback: Vec::new(),
        },
    };

    let resp_exp = vec![Outgoing {
        to: NODE_C,
        envelope: Envelope {
            message: Message::Ping(1),
            piggyback: Vec::new(),
        },
    }];

    let resp = node_a.handle_message(req, t0);

    assert_eq!(resp, resp_exp)
}

#[test]
fn node_forwards_ack_for_ping_req() {
    let t0 = Instant::now();
    let mut node_a = test_node(t0);

    // B sends a PingReq to A targeting C
    let ping_req = PingReq {
        seq: 50,
        target: NODE_C,
    };
    let req = Incoming {
        from: NODE_B,
        envelope: Envelope {
            message: Message::PingReq(ping_req),
            piggyback: Vec::new(),
        },
    };

    // node A should remember this indirect ping
    let _ = node_a.handle_message(req, t0);

    // C sends Ack to A with it's sequence, A should forward to B with B's sequence
    let req = Incoming {
        from: NODE_C,
        envelope: Envelope {
            message: Message::Ack(1),
            piggyback: Vec::new(),
        },
    };

    let resp_to_exp = NODE_B;
    let resp_message_exp = Message::Ack(50);
    let resp = node_a.handle_message(req, t0);

    let [r] = resp.as_slice() else {
        panic!("expected exactly one message, got {resp:?}");
    };
    let (resp_to, resp_message) = (r.to, r.envelope.message);
    assert_eq!(resp_to, resp_to_exp);
    assert_eq!(resp_message, resp_message_exp);
}

// ---- dissemination ----

/// A peer at 10.0.0.n:8080.
fn peer(n: u8) -> Peer {
    Peer {
        address: SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, n)), 8080),
    }
}

fn update(peer: Peer, state: MemberState) -> Member {
    Member {
        peer,
        state,
        incarnation: 0,
    }
}

/// An update as it sits in the buffer, never sent yet.
fn buffered(peer: Peer, state: MemberState) -> UpdateBufferEntry {
    UpdateBufferEntry {
        member: update(peer, state),
        piggyback_count: 0,
    }
}

fn incoming(from: Peer, message: Message, piggyback: Vec<Member>) -> Incoming {
    Incoming {
        from,
        envelope: Envelope { message, piggyback },
    }
}

/// The (peer, state) pairs gossiped on a message, ignoring local counts.
fn gossip(out: &Outgoing) -> Vec<(Peer, MemberState)> {
    out.envelope
        .piggyback
        .iter()
        .map(|u| (u.peer, u.state))
        .collect()
}

#[test]
fn new_member_is_gossiped() {
    let t0 = Instant::now();
    let mut node = test_node(t0);

    // C syncs with A, announcing itself
    let _ = node.handle_message(
        incoming(
            NODE_C,
            Message::Sync,
            vec![update(NODE_C, MemberState::Alive)],
        ),
        t0,
    );

    // A passes the news along on its next message
    let resp = node
        .handle_message(incoming(NODE_B, Message::Ping(7), Vec::new()), t0)
        .remove(0);

    assert!(gossip(&resp).contains(&(NODE_C, MemberState::Alive)));
}

#[test]
fn suspected_member_is_gossiped() {
    let t0 = Instant::now();
    let mut node = Node::new(NODE_A.address, t0, 42, vec![NODE_B, NODE_C], test_config());

    // probe someone, and never ack
    let first = node.handle_tick(t0 + Duration::from_millis(1001));
    let target = first[0].to;

    // some message sent at the end of the period announces the suspicion
    let second = node.handle_tick(t0 + Duration::from_millis(2001));

    assert!(
        second
            .iter()
            .any(|out| gossip(out).contains(&(target, MemberState::Suspect)))
    );
}

#[test]
fn received_updates_are_regossiped() {
    let t0 = Instant::now();
    let mut node = test_node(t0);

    let resp = node
        .handle_message(
            incoming(
                NODE_B,
                Message::Ping(7),
                vec![update(NODE_C, MemberState::Alive)],
            ),
            t0,
        )
        .remove(0);

    assert!(gossip(&resp).contains(&(NODE_C, MemberState::Alive)));
}

#[test]
fn received_join_adds_member() {
    let t0 = Instant::now();
    let mut node = test_node(t0);

    let _ = node.handle_message(
        incoming(
            NODE_B,
            Message::Ping(7),
            vec![update(NODE_C, MemberState::Alive)],
        ),
        t0,
    );

    assert!(node.members.contains_key(&NODE_C));
}

#[test]
fn received_failure_marks_member_dead() {
    let t0 = Instant::now();
    let mut node = Node::new(NODE_A.address, t0, 42, vec![NODE_B, NODE_C], test_config());

    let _ = node.handle_message(
        incoming(
            NODE_B,
            Message::Ping(7),
            vec![update(NODE_C, MemberState::Dead)],
        ),
        t0,
    );

    // C stays in the member list as a dead tombstone
    assert_eq!(node.members[&NODE_C].state, MemberState::Dead);
}

#[test]
fn updates_on_acks_are_applied() {
    let t0 = Instant::now();
    let mut node = test_node(t0);

    // A pings B with seq 1; B's ack carries news of C
    let _ = node.handle_tick(t0 + Duration::from_millis(1001));
    let _ = node.handle_message(
        incoming(
            NODE_B,
            Message::Ack(1),
            vec![update(NODE_C, MemberState::Alive)],
        ),
        t0,
    );

    assert!(node.members.contains_key(&NODE_C));
}

#[test]
fn latest_update_per_member_wins() {
    let t0 = Instant::now();
    let mut node = test_node(t0);

    let _ = node.handle_message(
        incoming(
            NODE_B,
            Message::Ping(7),
            vec![update(NODE_C, MemberState::Alive)],
        ),
        t0,
    );
    let resp = node
        .handle_message(
            incoming(
                NODE_B,
                Message::Ping(8),
                vec![update(NODE_C, MemberState::Dead)],
            ),
            t0,
        )
        .remove(0);

    let about_c: Vec<_> = gossip(&resp)
        .into_iter()
        .filter(|(p, _)| *p == NODE_C)
        .collect();
    assert_eq!(about_c, vec![(NODE_C, MemberState::Dead)]);
}

#[test]
fn piggyback_is_capped() {
    let t0 = Instant::now();
    let mut node = test_node(t0);
    for n in 10..25 {
        node.membership_updates
            .insert(peer(n), buffered(peer(n), MemberState::Alive));
    }

    let resp = node
        .handle_message(incoming(NODE_B, Message::Ping(7), Vec::new()), t0)
        .remove(0);

    assert_eq!(gossip(&resp).len(), 10);
}

#[test]
fn least_sent_updates_go_first() {
    let t0 = Instant::now();
    let mut node = test_node(t0);
    for n in 10..25 {
        node.membership_updates
            .insert(peer(n), buffered(peer(n), MemberState::Alive));
    }

    // two messages of 10 should cover all 15 updates between them
    let first = node
        .handle_message(incoming(NODE_B, Message::Ping(7), Vec::new()), t0)
        .remove(0);
    let second = node
        .handle_message(incoming(NODE_B, Message::Ping(8), Vec::new()), t0)
        .remove(0);

    let mut sent: Vec<Peer> = gossip(&first)
        .into_iter()
        .chain(gossip(&second))
        .map(|(p, _)| p)
        .collect();
    sent.sort();
    sent.dedup();
    assert_eq!(sent.len(), 15);
}

#[test]
fn update_stops_after_enough_sends() {
    let t0 = Instant::now();
    let mut node = test_node(t0);
    node.membership_updates
        .insert(NODE_C, buffered(NODE_C, MemberState::Alive));

    let mut times_sent = 0;
    let mut last = None;
    for seq in 0..50 {
        let resp = node
            .handle_message(incoming(NODE_B, Message::Ping(seq), Vec::new()), t0)
            .remove(0);
        if gossip(&resp).contains(&(NODE_C, MemberState::Alive)) {
            times_sent += 1;
        }
        last = Some(resp);
    }

    // sent enough to spread, then retired
    assert!(times_sent >= test_config().piggyback_lambda);
    assert!(!gossip(&last.unwrap()).contains(&(NODE_C, MemberState::Alive)));
}

#[test]
fn known_update_received_again_does_not_restart() {
    let t0 = Instant::now();
    let mut node = test_node(t0);

    // B keeps re-gossiping the same news about C
    let mut last = None;
    for seq in 0..50 {
        let resp = node
            .handle_message(
                incoming(
                    NODE_B,
                    Message::Ping(seq),
                    vec![update(NODE_C, MemberState::Alive)],
                ),
                t0,
            )
            .remove(0);
        last = Some(resp);
    }

    // old news shouldn't keep resetting its count, so A eventually stops sending it
    assert!(!gossip(&last.unwrap()).contains(&(NODE_C, MemberState::Alive)));
}

#[test]
fn node_ignores_gossip_about_itself() {
    let t0 = Instant::now();
    // A knows its own address and has B as a peer
    let mut node = Node::new(NODE_A.address, t0, 42, vec![NODE_B], test_config());

    // B gossips the news that A joined, back to A
    let _ = node.handle_message(
        incoming(
            NODE_B,
            Message::Ping(7),
            vec![update(NODE_A, MemberState::Alive)],
        ),
        t0,
    );

    assert!(!node.members.contains_key(&NODE_A));
}
