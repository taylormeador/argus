use super::{Member, Peer};
use serde::{Deserialize, Serialize};

type ProtocolSequence = u64;

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq)]
pub struct PingReq {
    pub(super) seq: ProtocolSequence,
    pub(super) target: Peer,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq)]
pub enum Message {
    Ping(ProtocolSequence),
    Ack(ProtocolSequence),
    PingReq(PingReq),
    Sync,
    SyncAck,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Envelope {
    pub(super) message: Message,
    pub(super) piggyback: Vec<Member>,
}

#[derive(Debug, PartialEq)]
pub struct Outgoing {
    pub to: Peer,
    pub envelope: Envelope,
}

#[derive(Debug, PartialEq, Clone)]
pub struct Incoming {
    pub from: Peer,
    pub envelope: Envelope,
}

// Short, human-readable forms used in logs and traces. `Debug` still shows everything.

impl std::fmt::Display for Message {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Message::Ping(seq) => write!(f, "Ping({seq})"),
            Message::Ack(seq) => write!(f, "Ack({seq})"),
            Message::PingReq(req) => write!(f, "PingReq({} -> {})", req.seq, req.target),
            Message::Sync => write!(f, "Sync"),
            Message::SyncAck => write!(f, "SyncAck"),
        }
    }
}

impl std::fmt::Display for Envelope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)?;
        for member in &self.piggyback {
            write!(
                f,
                " [{} {} #{}]",
                member.peer, member.state, member.incarnation
            )?;
        }
        Ok(())
    }
}
