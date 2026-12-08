use serde::{Deserialize, Serialize};
use std::net::SocketAddr;

#[derive(Serialize, Deserialize, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Debug)]
pub struct Peer {
    pub address: SocketAddr,
}

#[derive(Serialize, Deserialize, Copy, Clone, PartialEq, Debug)]
pub(crate) struct Member {
    pub(super) peer: Peer,
    pub state: MemberState,
    pub(super) incarnation: u64,
}

#[repr(u8)]
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemberState {
    Dead = 0,
    Alive = 1,
    Suspect = 2,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct UpdateBufferEntry {
    pub(super) member: Member,
    pub(super) piggyback_count: u32, // count of piggyback messages this update was included in
}

// Short, human-readable forms used in logs and traces. `Debug` still shows everything.

impl std::fmt::Display for Peer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.address)
    }
}

impl std::fmt::Display for MemberState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            MemberState::Alive => "Alive",
            MemberState::Suspect => "Suspect",
            MemberState::Dead => "Dead",
        };
        write!(f, "{name}")
    }
}

impl std::fmt::Display for Member {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {} #{}", self.peer, self.state, self.incarnation)
    }
}

impl std::fmt::Display for UpdateBufferEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} sent:{}", self.member, self.piggyback_count)
    }
}
