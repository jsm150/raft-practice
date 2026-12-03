use crate::message::NodeId;
use crate::{Action, ClientError};
use std::collections::{HashMap, HashSet};
use std::time::Duration;
use tokio::sync::oneshot;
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

#[derive(Debug)]
pub struct Leader {
    heartbeat_deadline: Instant,
    next_index: HashMap<NodeId, usize>,
    match_index: HashMap<NodeId, usize>,
    pub(super) pending: HashMap<usize, oneshot::Sender<Result<usize, ClientError>>>,
}

impl Leader {
    pub(super) fn new(peers: impl Iterator<Item = NodeId>, first_unsent_index: usize) -> Self {
        let next_index: HashMap<_, _> = peers.map(|id| (id, first_unsent_index)).collect();
        Self {
            heartbeat_deadline: Instant::now() + HEARTBEAT_INTERVAL,
            match_index: next_index.keys().map(|&id| (id, 0)).collect(),
            next_index,
            pending: HashMap::new(),
        }
    }

    pub fn next_index(&self) -> &HashMap<NodeId, usize> {
        &self.next_index
    }

    pub(super) fn match_index(&self, peer: NodeId) -> usize {
        self.match_index[&peer]
    }

    pub(super) fn acknowledge(&mut self, peer: NodeId, last_log_index: usize) {
        let matched = self.match_index.get_mut(&peer).expect("known peer");
        *matched = (*matched).max(last_log_index);
        let next = self.next_index.get_mut(&peer).expect("known peer");
        *next = (*next).max(*matched + 1);
    }

    pub(super) fn backtrack(&mut self, peer: NodeId, prev: usize) -> bool {
        let next = self.next_index.get_mut(&peer).expect("known peer");
        // 이미 재시도했거나 성공 응답으로 확인한 위치의 뒤늦은 거절은 무시한다.
        if prev != *next - 1 || prev <= self.match_index[&peer] {
            return false;
        }
        *next = prev;
        true
    }

    pub(super) fn majority_index(&self, leader_last_index: usize) -> usize {
        let mut indices: Vec<_> = self.match_index.values().copied().collect();
        indices.push(leader_last_index);
        // 오름차순에서 이 위치 이상까지 복제한 노드가 과반수다.
        let position = (indices.len() - 1) / 2;
        *indices.select_nth_unstable(position).1
    }

    pub(super) fn take_pending_replies(&mut self) -> Vec<Action> {
        self.pending
            .drain()
            .map(|(_, reply_to)| Action::ReplyClient {
                reply_to,
                result: Err(ClientError::OutcomeUnknown),
            })
            .collect()
    }

    pub fn heartbeat_deadline(&self) -> Instant {
        self.heartbeat_deadline
    }

    pub(super) fn record_send(&mut self, scheduled_at: Instant) {
        self.heartbeat_deadline = scheduled_at + HEARTBEAT_INTERVAL;
    }
}

impl Drop for Leader {
    fn drop(&mut self) {
        // 태스크가 강제로 취소되면 실행 루프를 거칠 수 없으므로 남은 요청에 직접 응답한다.
        for (_, reply_to) in self.pending.drain() {
            let _ = reply_to.send(Err(ClientError::OutcomeUnknown));
        }
    }
}
