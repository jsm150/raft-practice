use crate::message::NodeId;
use std::collections::{HashMap, HashSet};
use std::time::Duration;
use tokio::time::Instant;

const HEARTBEAT_INTERVAL: Duration = Duration::from_millis(50);

fn next_election_deadline() -> Instant {
    Instant::now() + Duration::from_millis(rand::random_range(150..=300))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InitialRole {
    Follower,
    Leader,
}

pub(super) trait CanStartElection {}

impl CanStartElection for Follower {}
impl CanStartElection for Candidate {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Follower {
    election_deadline: Instant,
}

impl Follower {
    pub(super) fn new() -> Self {
        Self {
            election_deadline: next_election_deadline(),
        }
    }

    pub fn election_deadline(&self) -> Instant {
        self.election_deadline
    }

    pub(super) fn reset_election_deadline(&mut self) {
        self.election_deadline = next_election_deadline();
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    election_deadline: Instant,
    votes: HashSet<NodeId>,
}

impl Candidate {
    pub(super) fn new(own_id: NodeId) -> Self {
        Self {
            election_deadline: next_election_deadline(),
            votes: HashSet::from([own_id]),
        }
    }

    pub fn election_deadline(&self) -> Instant {
        self.election_deadline
    }

    pub fn votes(&self) -> &HashSet<NodeId> {
        &self.votes
    }

    /// 한 피어의 표는 한 번만 세고, 자기 표를 포함해 과반수에 도달했는지 반환한다.
    pub(super) fn record_vote(&mut self, voter: NodeId, cluster_size: usize) -> bool {
        self.votes.insert(voter);
        self.votes.len() > cluster_size / 2
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Leader {
    heartbeat_deadline: Instant,
    next_index: HashMap<NodeId, usize>,
}

impl Leader {
    pub(super) fn new(peers: impl Iterator<Item = NodeId>, first_unsent_index: usize) -> Self {
        Self {
            heartbeat_deadline: Instant::now() + HEARTBEAT_INTERVAL,
            next_index: peers.map(|id| (id, first_unsent_index)).collect(),
        }
    }

    pub fn next_index(&self) -> &HashMap<NodeId, usize> {
        &self.next_index
    }

    pub fn heartbeat_deadline(&self) -> Instant {
        self.heartbeat_deadline
    }

    pub(super) fn record_send(&mut self, scheduled_at: Instant) {
        self.heartbeat_deadline = scheduled_at + HEARTBEAT_INTERVAL;
    }
}
