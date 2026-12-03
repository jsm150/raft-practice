pub mod message;
mod outbox;
mod replication;
mod role;

pub use message::{Command, LogEntry};
use message::{Message, MessageBody, NodeId, Request, Response};
use outbox::Outbox;
use role::CanStartElection;
pub use role::{Candidate, Follower, InitialRole, Leader};
use std::cmp::Ordering;
use std::collections::HashMap;
use thiserror::Error;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, sleep_until};

/// 피어 채널이 가득 찼을 때 이번 송신을 처리하는 방법.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WhenFull {
    Wait,
    Skip,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Outgoing {
    Broadcast {
        message: Message,
        when_full: WhenFull,
    },
    Unicast {
        to: NodeId,
        message: Message,
        when_full: WhenFull,
    },
}

impl Outgoing {
    pub fn broadcast(message: Message, when_full: WhenFull) -> Self {
        Self::Broadcast { message, when_full }
    }

    pub fn send_to(to: NodeId, message: Message, when_full: WhenFull) -> Self {
        Self::Unicast {
            to,
            message,
            when_full,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum ClientError {
    #[error("node is not the leader")]
    NotLeader,
    #[error("write outcome is unknown")]
    OutcomeUnknown,
}

#[derive(Debug)]
pub struct ClientRequest {
    pub command: Command,
    /// 커밋 후 상태 머신에 적용한 인덱스(1부터 시작)를 돌려준다.
    pub reply_to: oneshot::Sender<Result<usize, ClientError>>,
}

/// 이벤트를 처리한 뒤 실행 루프에 맡길 송신 동작.
#[derive(Debug)]
pub enum Action {
    SendPeer(Outgoing),
    ReplyClient {
        reply_to: oneshot::Sender<Result<usize, ClientError>>,
        result: Result<usize, ClientError>,
    },
}

enum Input {
    Peer(Message),
    Client(ClientRequest),
}

impl Input {
    async fn recv(
        peers: &mut mpsc::Receiver<Message>,
        clients: Option<&mut mpsc::Receiver<ClientRequest>>,
    ) -> Option<Self> {
        let peer = async { peers.recv().await.map(Self::Peer) };
        let Some(clients) = clients else {
            return peer.await;
        };
        tokio::select! {
            message = peer => message,
            Some(request) = clients.recv() => Some(Self::Client(request)),
        }
    }
}

pub struct Node<R> {
    id: NodeId,
    current_term: u64,
    log: Vec<LogEntry>,
    commit_index: usize,
    last_applied: usize,
    values: HashMap<String, String>,
    peers: HashMap<NodeId, mpsc::Sender<Message>>,
    role: R,
}

impl<R> Node<R> {
    fn new(id: NodeId, role: R, mut peers: HashMap<NodeId, mpsc::Sender<Message>>) -> Self {
        peers.remove(&id);
        Self {
            id,
            current_term: 0,
            log: Vec::new(),
            commit_index: 0,
            last_applied: 0,
            values: HashMap::new(),
            peers,
            role,
        }
    }

    pub fn id(&self) -> NodeId {
        self.id
    }

    pub fn current_term(&self) -> u64 {
        self.current_term
    }

    pub fn role(&self) -> &R {
        &self.role
    }

    fn with_role<S>(self, role: S) -> Node<S> {
        Node {
            role,
            id: self.id,
            current_term: self.current_term,
            log: self.log,
            commit_index: self.commit_index,
            last_applied: self.last_applied,
            values: self.values,
            peers: self.peers,
        }
    }

    fn message(&self, body: MessageBody) -> Message {
        Message {
            from: self.id,
            term: self.current_term,
            body,
        }
    }

    fn observe_term(&mut self, message: &Message) -> (Ordering, Vec<Action>) {
        let previous_term = self.current_term;
        let order = message.term.cmp(&previous_term);
        self.current_term = previous_term.max(message.term);
        let (term, response) = match message.body {
            MessageBody::Request(Request::Heartbeat { .. }) => (
                self.current_term,
                Response::Heartbeat {
                    success: !order.is_lt(),
                },
            ),
            // 투표 응답에는 임기 갱신 전의 값을 담는다.
            MessageBody::Request(Request::RequestVote) => (
                previous_term,
                Response::Vote {
                    request_term: message.term,
                    granted: order.is_gt(),
                },
            ),
            MessageBody::Request(Request::AppendEntries(ref append)) if order.is_lt() => (
                self.current_term,
                Response::AppendEntries(append.reply(message.term, false)),
            ),
            _ => return (order, Vec::new()),
        };
        let reply = Outgoing::send_to(
            message.from,
            Message {
                from: self.id,
                term,
                body: MessageBody::Response(response),
            },
            WhenFull::Wait,
        );
        (order, vec![Action::SendPeer(reply)])
    }

    fn new_ballot(&mut self) -> Candidate
    where
        R: CanStartElection,
    {
        self.current_term += 1;
        Candidate::new(self.id)
    }

    fn start_election(mut self) -> Node<Candidate>
    where
        R: CanStartElection,
    {
        let ballot = self.new_ballot();
        self.with_role(ballot)
    }

    fn become_leader(self) -> Node<Leader> {
        let leader = Leader::new(self.peers.keys().copied(), self.log.len() + 1);
        self.with_role(leader)
    }
}

pub type Active = Box<dyn ActiveNode>;
pub type Step = (Active, Vec<Action>);

/// 역할이 바뀌어도 같은 방식으로 조회하는 노드 정보.
pub trait NodeInfo {
    fn id(&self) -> NodeId;
    fn current_term(&self) -> u64;
    fn peers(&self) -> &HashMap<NodeId, mpsc::Sender<Message>>;
    /// 이 노드의 상태 머신에 이미 적용한 값을 조회한다.
    fn applied_value(&self, key: &str) -> Option<&str>;
}

impl<R> NodeInfo for Node<R> {
    fn id(&self) -> NodeId {
        self.id()
    }

    fn current_term(&self) -> u64 {
        self.current_term()
    }

    fn peers(&self) -> &HashMap<NodeId, mpsc::Sender<Message>> {
        &self.peers
    }

    fn applied_value(&self, key: &str) -> Option<&str> {
        self.values.get(key).map(String::as_str)
    }
}

/// 역할별 이벤트를 처리하고 피어 송신과 클라이언트 응답을 실행 루프에 반환한다.
pub trait ActiveNode: NodeInfo + Send {
    fn deadline(&self) -> Instant;
    fn on_message(self: Box<Self>, message: Message) -> Step;
    fn on_timeout(self: Box<Self>) -> Step;

    fn on_client_request(&mut self, request: ClientRequest) -> Vec<Action> {
        vec![Action::ReplyClient {
            reply_to: request.reply_to,
            result: Err(ClientError::NotLeader),
        }]
    }

    fn on_stop(&mut self) -> Vec<Action> {
        Vec::new()
    }
}

impl ActiveNode for Node<Follower> {
    fn deadline(&self) -> Instant {
        self.role.election_deadline()
    }

    fn on_message(mut self: Box<Self>, message: Message) -> Step {
        let (order, reply) = self.observe_term(&message);
        if !order.is_lt() {
            self.role.reset_election_deadline();
        }
        (self, reply)
    }

    fn on_timeout(self: Box<Self>) -> Step {
        Box::new((*self).start_election()).request_votes()
    }
}

impl Node<Candidate> {
    fn request_votes(self: Box<Self>) -> Step {
        if self.peers.is_empty() {
            return (*self).win_election();
        }
        let request = self.message(MessageBody::Request(Request::RequestVote));
        let outgoing = Outgoing::broadcast(request, WhenFull::Wait);
        (self, vec![Action::SendPeer(outgoing)])
    }

    fn win_election(self) -> Step {
        let mut leader = self.become_leader();
        let heartbeats = leader.heartbeats(WhenFull::Wait);
        (Box::new(leader), heartbeats)
    }
}

impl ActiveNode for Node<Candidate> {
    fn deadline(&self) -> Instant {
        self.role.election_deadline()
    }

    fn on_message(mut self: Box<Self>, message: Message) -> Step {
        let (order, reply) = self.observe_term(&message);
        let heard_leader = matches!(
            message.body,
            MessageBody::Request(Request::Heartbeat { .. } | Request::AppendEntries(_))
        );
        if order.is_gt() || (order.is_eq() && heard_leader) {
            return (Box::new((*self).with_role(Follower::new())), reply);
        }

        if let MessageBody::Response(Response::Vote {
            request_term,
            granted: true,
        }) = message.body
            && request_term == self.current_term
            && self.peers.contains_key(&message.from)
            && self.role.record_vote(message.from, self.peers.len() + 1)
        {
            return (*self).win_election();
        }
        (self, reply)
    }

    fn on_timeout(mut self: Box<Self>) -> Step {
        self.role = self.new_ballot();
        self.request_votes()
    }
}

impl Node<Leader> {
    fn heartbeats(&mut self, when_full: WhenFull) -> Vec<Action> {
        self.role.record_send(Instant::now());
        self.peers
            .keys()
            .map(|&peer| {
                let leader_commit = self.commit_index.min(self.role.match_index(peer));
                let message =
                    self.message(MessageBody::Request(Request::Heartbeat { leader_commit }));
                Action::SendPeer(Outgoing::send_to(peer, message, when_full))
            })
            .collect()
    }
}

impl ActiveNode for Node<Leader> {
    fn deadline(&self) -> Instant {
        self.role.heartbeat_deadline()
    }

    fn on_message(mut self: Box<Self>, message: Message) -> Step {
        let (order, mut actions) = self.observe_term(&message);
        if order.is_gt() {
            actions.extend(self.role.take_pending_replies());
            return (Box::new((*self).with_role(Follower::new())), actions);
        }
        if order.is_eq()
            && let MessageBody::Response(Response::AppendEntries(response)) = message.body
        {
            let outgoing = self.handle_append_reply(message.from, response);
            return (self, outgoing);
        }
        if !actions.is_empty() {
            self.role.record_send(Instant::now());
        }
        (self, actions)
    }

    fn on_timeout(mut self: Box<Self>) -> Step {
        let mut outgoing = self.retry_replication();
        outgoing.extend(self.heartbeats(WhenFull::Skip));
        (self, outgoing)
    }

    fn on_client_request(&mut self, request: ClientRequest) -> Vec<Action> {
        self.submit(request)
    }

    fn on_stop(&mut self) -> Vec<Action> {
        self.role.take_pending_replies()
    }
}

/// 초기 역할에 맞는 노드를 생성한다.
pub fn new_node(
    id: NodeId,
    initial_role: InitialRole,
    peers: HashMap<NodeId, mpsc::Sender<Message>>,
) -> Active {
    let node = Node::new(id, initial_role, peers);
    match initial_role {
        InitialRole::Follower => Box::new(node.with_role(Follower::new())),
        InitialRole::Leader => Box::new(node.become_leader()),
    }
}

impl dyn ActiveNode {
    /// 수신 채널이 닫힐 때까지 이벤트를 처리하고 마지막 노드를 반환한다.
    pub async fn run_node(self: Box<Self>, inbox: mpsc::Receiver<Message>) -> Active {
        self.run_loop(inbox, None).await
    }

    /// 피어 채널이 닫힐 때까지 피어 메시지와 클라이언트 요청을 함께 처리한다.
    pub async fn run_node_with_clients(
        self: Box<Self>,
        inbox: mpsc::Receiver<Message>,
        clients: mpsc::Receiver<ClientRequest>,
    ) -> Active {
        self.run_loop(inbox, Some(clients)).await
    }

    async fn run_loop(
        mut self: Box<Self>,
        mut inbox: mpsc::Receiver<Message>,
        mut clients: Option<mpsc::Receiver<ClientRequest>>,
    ) -> Active {
        let mut outbox = Outbox::default();
        loop {
            let (next, actions) = tokio::select! {
                biased;
                () = sleep_until(self.deadline()) => self.on_timeout(),
                Some(()) = outbox.finish_next() => continue,
                input = Input::recv(&mut inbox, clients.as_mut()) => match input {
                    Some(Input::Peer(message)) => self.on_message(message),
                    Some(Input::Client(request)) => {
                        let actions = self.on_client_request(request);
                        (self, actions)
                    }
                    None => break,
                }
            };
            self = next;
            outbox.dispatch(actions, self.peers());
        }
        let actions = self.on_stop();
        outbox.dispatch(actions, self.peers());
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::time::Duration;
    use tokio::time::{advance, timeout};

    const NODE_ID: NodeId = 3;
    const EXPECTED_HEARTBEAT_INTERVAL: Duration = Duration::from_millis(50);

    fn request(from: NodeId, term: u64, request: Request) -> Message {
        Message {
            from,
            term,
            body: MessageBody::Request(request),
        }
    }

    fn empty_append() -> message::AppendEntries {
        message::AppendEntries {
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![],
            leader_commit: 0,
        }
    }

    fn vote(from: NodeId, term: u64, request_term: u64, granted: bool) -> Message {
        Message {
            from,
            term,
            body: MessageBody::Response(Response::Vote {
                request_term,
                granted,
            }),
        }
    }

    fn heartbeat_request(from: NodeId, term: u64, leader_commit: usize) -> Message {
        request(from, term, Request::Heartbeat { leader_commit })
    }

    fn heartbeat_response(from: NodeId, term: u64, success: bool) -> Message {
        Message {
            from,
            term,
            body: MessageBody::Response(Response::Heartbeat { success }),
        }
    }

    fn follower(peers: HashMap<NodeId, mpsc::Sender<Message>>) -> Active {
        new_node(NODE_ID, InitialRole::Follower, peers)
    }

    fn follower_with_ids(ids: &[NodeId]) -> Active {
        follower(ids.iter().map(|&id| (id, mpsc::channel(1).0)).collect())
    }

    pub(super) fn expect_peer_sends(actions: Vec<Action>) -> Vec<Outgoing> {
        actions
            .into_iter()
            .map(|action| match action {
                Action::SendPeer(outgoing) => outgoing,
                Action::ReplyClient { .. } => {
                    panic!("피어 송신만 기대했으나 클라이언트 응답이 있습니다")
                }
            })
            .collect()
    }

    fn assert_zero_commit_heartbeats(
        node: &dyn ActiveNode,
        actions: Vec<Action>,
        when_full: WhenFull,
    ) {
        let outgoing = expect_peer_sends(actions);
        assert_eq!(outgoing.len(), node.peers().len());
        for &peer in node.peers().keys() {
            let message = heartbeat_request(node.id(), node.current_term(), 0);
            assert!(outgoing.contains(&Outgoing::send_to(peer, message, when_full)));
        }
    }

    fn assert_wins_with_vote(node: Active, voter: NodeId) {
        let term = node.current_term();
        let (leader, outgoing) = node.on_message(vote(voter, term - 1, term, true));
        assert_zero_commit_heartbeats(&*leader, outgoing, WhenFull::Wait);
        assert_eq!(
            leader.deadline(),
            Instant::now() + EXPECTED_HEARTBEAT_INTERVAL
        );
    }

    async fn assert_follower_timer_resets(node: Active) {
        let term = node.current_term();
        sleep_until(node.deadline() - Duration::from_millis(1)).await;
        let (node, outgoing) = node.on_message(vote(1, term, term, false));
        assert!(outgoing.is_empty());
        assert_election_interval(node.deadline());
    }

    fn assert_election_interval(deadline: Instant) {
        let remaining = deadline - Instant::now();
        assert!((Duration::from_millis(150)..=Duration::from_millis(300)).contains(&remaining));
    }

    // 팔로워는 지정한 ID와 임기 0으로 시작하고 첫 선거 마감은 생성 시점에서 150~300ms 뒤다.
    #[tokio::test(start_paused = true)]
    async fn new_node_starts_with_given_id_follower_role_and_election_timer() {
        let node = follower_with_ids(&[]);
        assert_eq!(node.id(), NODE_ID);
        assert_eq!(node.current_term(), 0);
        assert_election_interval(node.deadline());
        assert_follower_timer_resets(node).await;
    }

    // 팔로워는 복제 응답을 포함해 모든 메시지에서 같거나 높은 임기에만 선거 마감을 갱신하고 높은 임기를 기억한다.
    #[tokio::test(start_paused = true)]
    async fn follower_refreshes_deadline_by_sender_term_for_every_message_kind() {
        for term in [1, 2, 3] {
            for message in [
                heartbeat_request(1, term, 0),
                request(2, term, Request::AppendEntries(empty_append())),
                Message {
                    from: 2,
                    term,
                    body: MessageBody::Response(Response::AppendEntries(
                        empty_append().reply(term, true),
                    )),
                },
                request(1, term, Request::RequestVote),
                heartbeat_response(2, term, true),
                heartbeat_response(1, term, false),
                vote(2, term, 3, true),
                vote(1, term, 1, false),
            ] {
                let node = follower_with_ids(&[1, 2]);
                let (node, _) = node.on_message(heartbeat_request(1, 2, 0));
                let deadline = node.deadline();
                sleep_until(deadline - Duration::from_millis(1)).await;
                let (node, _) = node.on_message(message);
                assert_eq!(node.current_term(), 2.max(term));
                if term >= 2 {
                    assert_election_interval(node.deadline());
                } else {
                    assert_eq!(node.deadline(), deadline);
                }
            }
        }
    }

    // 세 역할 모두 하트비트 임기에 따라 수락 여부를 정하고, 발신자 채널에 자리가 날 때까지 처리 후 임기로 응답을 대기시킨다.
    #[tokio::test(start_paused = true)]
    async fn every_role_replies_to_heartbeats_with_its_current_term() {
        for (term, expected_term, success) in [(0, 1, false), (1, 1, true), (2, 2, true)] {
            let (follower, _) = follower_with_ids(&[1]).on_message(request(
                1,
                1,
                Request::AppendEntries(empty_append()),
            ));
            let (candidate, _) = follower_with_ids(&[1]).on_timeout();
            let (winner, _) = follower_with_ids(&[1]).on_timeout();
            let (leader, _) = winner.on_message(vote(1, 0, 1, true));

            for node in [follower, candidate, leader] {
                let (node, reply) = node.on_message(heartbeat_request(1, term, 0));
                assert_eq!(node.current_term(), expected_term);
                assert_eq!(
                    expect_peer_sends(reply),
                    [Outgoing::send_to(
                        1,
                        heartbeat_response(NODE_ID, expected_term, success),
                        WhenFull::Wait
                    )]
                );
            }
        }
    }

    // 모든 역할은 더 높은 임기의 투표만 승인하고, 승인·거절 모두 채널에 자리가 날 때까지 갱신 전 임기의 응답을 대기시킨다.
    #[tokio::test(start_paused = true)]
    async fn higher_vote_request_replies_with_previous_term_then_follows() {
        let (candidate, _) = follower_with_ids(&[1]).on_timeout();
        let leader = new_node(
            NODE_ID,
            InitialRole::Leader,
            HashMap::from([(1, mpsc::channel(1).0)]),
        );
        for node in [follower_with_ids(&[1]), candidate, leader] {
            let before = node.current_term();
            let term = before + 2;
            let (mut node, reply) = node.on_message(request(1, term, Request::RequestVote));
            assert_eq!(
                expect_peer_sends(reply),
                [Outgoing::send_to(
                    1,
                    vote(NODE_ID, before, term, true),
                    WhenFull::Wait
                )]
            );
            assert_eq!(node.current_term(), term);
            for older_or_equal in [term - 1, term] {
                let (next, reply) =
                    node.on_message(request(1, older_or_equal, Request::RequestVote));
                node = next;
                assert_eq!(
                    expect_peer_sends(reply),
                    [Outgoing::send_to(
                        1,
                        vote(NODE_ID, term, older_or_equal, false),
                        WhenFull::Wait
                    )]
                );
            }
            assert_follower_timer_resets(node).await;
        }
    }

    // 후보자는 자기 표로 시작하고, 같은 피어의 표를 두 번 받아도 한 표로 세며 과반수에서만 당선 조건을 만족한다.
    #[test]
    fn candidate_counts_each_voter_once() {
        let mut candidate = Candidate::new(NODE_ID);
        assert_eq!(candidate.votes(), &HashSet::from([NODE_ID]));
        assert!(!candidate.record_vote(1, 4));
        assert!(!candidate.record_vote(1, 4));
        assert_eq!(candidate.votes(), &HashSet::from([NODE_ID, 1]));
        assert!(candidate.record_vote(2, 4));
    }

    // 역할이 유지되면 기존 박스를 재사용하고, 첫 주기에는 각 피어에게 커밋 위치 0의 하트비트를 건너뛰기 정책으로 보낸다.
    #[tokio::test(start_paused = true)]
    async fn unchanged_roles_reuse_the_box() {
        let follower = follower_with_ids(&[1, 2, 4]);
        let address = std::ptr::from_ref(&*follower);
        let (follower, _) = follower.on_message(heartbeat_request(1, 3, 0));
        assert!(std::ptr::addr_eq(address, &*follower));

        let (candidate, _) = follower.on_timeout();
        let address = std::ptr::from_ref(&*candidate);
        let (candidate, _) = candidate.on_timeout();
        assert!(std::ptr::addr_eq(address, &*candidate));
        let term = candidate.current_term();
        let (candidate, outgoing) = candidate.on_message(vote(1, term - 1, term, true));
        assert!(outgoing.is_empty());
        assert!(std::ptr::addr_eq(address, &*candidate));
        let (leader, _) = candidate.on_message(vote(2, term - 1, term, true));
        let address = std::ptr::from_ref(&*leader);
        let (leader, heartbeat) = leader.on_timeout();
        assert!(std::ptr::addr_eq(address, &*leader));
        assert_zero_commit_heartbeats(&*leader, heartbeat, WhenFull::Skip);
    }

    // 후보자는 선거마다 채널 공간을 기다리는 투표 요청을 보내고, 자기 표와 이번 선거에서 받은 서로 다른 멤버의 표로 과반수를 판단한다.
    #[tokio::test(start_paused = true)]
    async fn candidate_restarts_election_and_counts_distinct_votes_for_this_term() {
        let (node, ballot) = follower_with_ids(&[1, 2, 4]).on_timeout();
        assert_eq!(
            expect_peer_sends(ballot),
            [Outgoing::broadcast(
                request(NODE_ID, 1, Request::RequestVote),
                WhenFull::Wait
            )]
        );
        let (node, outgoing) = node.on_message(vote(1, 0, 1, true));
        assert!(outgoing.is_empty());
        sleep_until(node.deadline()).await;
        let (mut node, ballot) = node.on_timeout();
        assert_eq!(
            expect_peer_sends(ballot),
            [Outgoing::broadcast(
                request(NODE_ID, 2, Request::RequestVote),
                WhenFull::Wait
            )]
        );
        let deadline = node.deadline();
        assert_election_interval(deadline);
        for message in [
            vote(1, 0, 1, true),
            vote(99, 1, 2, true),
            vote(2, 1, 2, true),
            vote(2, 1, 2, true),
        ] {
            let (next, outgoing) = node.on_message(message);
            assert!(outgoing.is_empty());
            node = next;
        }
        assert_eq!(node.deadline(), deadline);
        assert_wins_with_vote(node, 1);
    }

    // 후보자는 같은 임기의 투표 요청에 대기 가능한 거절 응답을 만들고 반대표를 받아도 원래 선거 마감을 유지한다.
    #[tokio::test(start_paused = true)]
    async fn same_term_vote_messages_preserve_candidate_deadline() {
        let (node, _) = follower_with_ids(&[1, 2]).on_timeout();
        let deadline = node.deadline();
        sleep_until(deadline - Duration::from_millis(1)).await;
        let (node, reply) = node.on_message(request(1, 1, Request::RequestVote));
        assert_eq!(
            expect_peer_sends(reply),
            [Outgoing::send_to(
                1,
                vote(NODE_ID, 1, 1, false),
                WhenFull::Wait
            )]
        );
        assert_eq!(node.deadline(), deadline);
        let (node, outgoing) = node.on_message(vote(1, 1, 1, false));
        assert!(outgoing.is_empty());
        assert_eq!(node.deadline(), deadline);
        assert_wins_with_vote(node, 1);
    }

    // 후보자는 낮은 임기의 하트비트에 선거 마감을 유지하고, 같거나 높은 임기의 리더 요청이나 더 높은 임기의 응답에는 팔로워가 된다.
    #[tokio::test(start_paused = true)]
    async fn candidate_steps_down_on_current_leader_or_higher_reply() {
        for message in [
            heartbeat_request(1, 1, 0),
            heartbeat_request(1, 2, 0),
            request(2, 1, Request::AppendEntries(empty_append())),
            vote(1, 5, 1, false),
            heartbeat_response(1, 5, false),
        ] {
            let (node, _) = follower_with_ids(&[1, 2]).on_timeout();
            let deadline = node.deadline();
            sleep_until(deadline - Duration::from_millis(1)).await;
            let (node, _) = node.on_message(heartbeat_request(1, 0, 0));
            assert_eq!(node.deadline(), deadline);
            let term = message.term;
            let (node, _) = node.on_message(message);
            assert_eq!(node.current_term(), term);
            assert_election_interval(node.deadline());
            assert_follower_timer_resets(node).await;
        }
    }

    // 단일 노드는 자기 표로 당선되고 송신할 피어가 없어도 매 만료 시 다음 하트비트 마감을 50ms 뒤로 갱신한다.
    #[tokio::test(start_paused = true)]
    async fn single_node_wins_with_its_own_vote() {
        let node = follower_with_ids(&[NODE_ID]);
        assert!(node.peers().is_empty());
        let (node, outgoing) = node.on_timeout();
        assert_eq!(node.current_term(), 1);
        assert!(outgoing.is_empty());
        assert_eq!(
            node.deadline(),
            Instant::now() + EXPECTED_HEARTBEAT_INTERVAL
        );
        sleep_until(node.deadline()).await;
        let (node, outgoing) = node.on_timeout();
        assert!(outgoing.is_empty());
        assert_eq!(
            node.deadline(),
            Instant::now() + EXPECTED_HEARTBEAT_INTERVAL
        );
    }

    // 선거 만료 때 자신을 제외한 모든 피어에 한 번씩 요청을 보내고, 마감까지 과반수가 없으면 다음 임기로 재요청한다.
    #[tokio::test(start_paused = true)]
    async fn election_timeout_broadcasts_once_per_peer_and_retries_next_term() {
        let (own, inbox) = mpsc::channel(2);
        let (one, mut first) = mpsc::channel(2);
        let (two, mut second) = mpsc::channel(2);
        let node = follower(HashMap::from([(NODE_ID, own.clone()), (1, one), (2, two)]));
        assert!(!node.peers().contains_key(&NODE_ID));
        let deadline = node.deadline();
        let task = tokio::spawn(node.run_node(inbox));
        sleep_until(deadline - Duration::from_millis(1)).await;
        for inbox in [&mut first, &mut second] {
            assert_eq!(inbox.try_recv(), Err(mpsc::error::TryRecvError::Empty));
        }
        for term in [1, 2] {
            for inbox in [&mut first, &mut second] {
                assert_eq!(
                    timeout(Duration::from_millis(301), inbox.recv())
                        .await
                        .unwrap(),
                    Some(request(NODE_ID, term, Request::RequestVote))
                );
            }
            if term == 1 {
                assert_eq!(Instant::now(), deadline);
            }
        }
        drop(own);
        assert_wins_with_vote(task.await.unwrap(), 1);
    }

    // 선거 만료와 이전 임기의 하트비트가 동시에 준비되면 먼저 후보자가 되고 그 하트비트로는 강등되지 않는다.
    #[tokio::test(start_paused = true)]
    async fn election_timeout_takes_priority_over_a_ready_heartbeat() {
        let (peer, mut peer_inbox) = mpsc::channel(1);
        let node = follower(HashMap::from([(1, peer)]));
        sleep_until(node.deadline()).await;
        let (sender, inbox) = mpsc::channel(1);
        sender.try_send(heartbeat_request(1, 0, 0)).unwrap();
        let task = tokio::spawn(node.run_node(inbox));
        assert_eq!(
            peer_inbox.recv().await,
            Some(request(NODE_ID, 1, Request::RequestVote))
        );
        drop(sender);
        assert_wins_with_vote(task.await.unwrap(), 1);
    }

    // 리더가 낮거나 같은 임기의 하트비트에 응답하면 다음 송신 마감은 50ms 뒤이고, 높은 임기에는 팔로워의 선거 타이머를 시작한다.
    #[tokio::test(start_paused = true)]
    async fn leader_updates_its_timer_by_heartbeat_request_term() {
        let (candidate, _) = follower_with_ids(&[1]).on_timeout();
        let (mut leader, _) = candidate.on_message(vote(1, 0, 1, true));
        for term in [0, 1] {
            sleep_until(leader.deadline() - Duration::from_millis(1)).await;
            (leader, _) = leader.on_message(heartbeat_request(1, term, 0));
            assert_eq!(
                leader.deadline(),
                Instant::now() + EXPECTED_HEARTBEAT_INTERVAL
            );
        }
        let (follower, _) = leader.on_message(heartbeat_request(1, 2, 0));
        assert_election_interval(follower.deadline());
        assert_follower_timer_resets(follower).await;
    }

    // 이전 리더의 하트비트를 더 높은 임기의 팔로워에게 전달하면, 거절 응답을 받은 리더는 그 임기로 강등되고 다음 하트비트를 보내지 않는다.
    #[tokio::test(start_paused = true)]
    async fn stale_leader_steps_down_on_followers_heartbeat_reply() {
        let (to_leader, leader_inbox) = mpsc::channel(1);
        let (to_follower, follower_inbox) = mpsc::channel(1);
        let (observed, mut from_leader) = mpsc::channel(1);
        let leader = new_node(NODE_ID, InitialRole::Leader, HashMap::from([(1, observed)]));
        let follower = new_node(
            1,
            InitialRole::Follower,
            HashMap::from([(NODE_ID, to_leader)]),
        );
        let (follower, _) =
            follower.on_message(request(NODE_ID, 2, Request::AppendEntries(empty_append())));
        let follower_task = tokio::spawn(follower.run_node(follower_inbox));
        let leader_task = tokio::spawn(leader.run_node(leader_inbox));

        let window = EXPECTED_HEARTBEAT_INTERVAL + Duration::from_millis(1);
        let heartbeat = timeout(window, from_leader.recv()).await.unwrap().unwrap();
        assert_eq!(heartbeat, heartbeat_request(NODE_ID, 0, 0));
        to_follower.send(heartbeat).await.unwrap();
        assert!(timeout(window, from_leader.recv()).await.is_err());

        drop(to_follower);
        drop(follower_task.await.unwrap());
        let node = leader_task.await.unwrap();
        assert_eq!(node.current_term(), 2);
        assert_follower_timer_resets(node).await;
    }

    // 초기 리더에게 더 높은 임기의 투표 요청이 대기 중이면 바로 승인하고, 팔로워로 전환해 하트비트를 보내지 않는다.
    #[tokio::test(start_paused = true)]
    async fn initial_leader_steps_down_before_first_heartbeat() {
        let (peer, mut peer_inbox) = mpsc::channel(2);
        let (sender, inbox) = mpsc::channel(1);
        let node = new_node(NODE_ID, InitialRole::Leader, HashMap::from([(1, peer)]));
        sender
            .try_send(request(1, 1, Request::RequestVote))
            .unwrap();
        let start = Instant::now();
        let task = tokio::spawn(node.run_node(inbox));
        assert_eq!(peer_inbox.recv().await, Some(vote(NODE_ID, 0, 1, true)));
        assert_eq!(Instant::now(), start);
        assert!(
            timeout(EXPECTED_HEARTBEAT_INTERVAL, peer_inbox.recv())
                .await
                .is_err()
        );
        drop(sender);
        let node = task.await.unwrap();
        assert_eq!(node.current_term(), 1);
        assert_follower_timer_resets(node).await;
    }

    // 리더는 40ms에 예약한 송신을 기준으로 90ms에 하트비트를 보내고, 같은 임기의 성공 응답을 받아도 140ms에 다시 보낸다.
    #[tokio::test(start_paused = true)]
    async fn leader_schedules_heartbeat_from_last_outgoing_message() {
        let (peer, mut peer_inbox) = mpsc::channel(1);
        let peer_channel = peer.clone();
        let (sender, inbox) = mpsc::channel(1);
        let start = Instant::now();
        let node = new_node(NODE_ID, InitialRole::Leader, HashMap::from([(1, peer)]));
        let reserved_slot = peer_channel.try_reserve().unwrap();
        let task = tokio::spawn(node.run_node(inbox));
        advance(Duration::from_millis(40)).await;
        sender
            .send(request(1, 0, Request::RequestVote))
            .await
            .unwrap();
        drop(sender.reserve().await.unwrap());
        advance(Duration::from_millis(20)).await;
        drop(reserved_slot);
        assert_eq!(peer_inbox.recv().await, Some(vote(NODE_ID, 0, 0, false)));
        assert_eq!(Instant::now() - start, Duration::from_millis(60));
        assert_eq!(
            peer_inbox.recv().await,
            Some(heartbeat_request(NODE_ID, 0, 0))
        );
        assert_eq!(Instant::now() - start, Duration::from_millis(90));
        advance(Duration::from_millis(20)).await;
        sender.send(heartbeat_response(1, 0, true)).await.unwrap();
        assert_eq!(
            peer_inbox.recv().await,
            Some(heartbeat_request(NODE_ID, 0, 0))
        );
        assert_eq!(Instant::now() - start, Duration::from_millis(140));
        sender.send(vote(1, 7, 0, false)).await.unwrap();
        assert!(
            timeout(Duration::from_millis(100), peer_inbox.recv())
                .await
                .is_err()
        );
        drop(sender);
        let node = task.await.unwrap();
        assert_eq!(node.current_term(), 7);
        assert_follower_timer_resets(node).await;
    }

    // 초기 리더는 정상 피어에 50ms마다 하트비트를 보내고, 막힌 피어는 채널이 비어도 다음 주기가 되어야 한 건을 받는다.
    #[tokio::test(start_paused = true)]
    async fn periodic_heartbeat_skips_a_full_peer_until_the_next_tick() {
        let (ready, mut ready_inbox) = mpsc::channel(1);
        let (blocked, mut blocked_inbox) = mpsc::channel(1);
        let (closed, closed_inbox) = mpsc::channel(1);
        drop(closed_inbox);
        let filler = request(1, 0, Request::RequestVote);
        blocked.try_send(filler.clone()).unwrap();
        let node = new_node(
            NODE_ID,
            InitialRole::Leader,
            HashMap::from([(1, ready), (2, blocked), (4, closed)]),
        );
        let (sender, inbox) = mpsc::channel(1);
        let start = Instant::now();
        let task = tokio::spawn(node.run_node(inbox));
        let heartbeat = heartbeat_request(NODE_ID, 0, 0);
        for period in 1..=4 {
            assert_eq!(ready_inbox.recv().await, Some(heartbeat.clone()));
            assert_eq!(Instant::now() - start, EXPECTED_HEARTBEAT_INTERVAL * period);
        }
        assert_eq!(blocked_inbox.try_recv(), Ok(filler));
        assert!(
            timeout(Duration::from_millis(49), blocked_inbox.recv())
                .await
                .is_err()
        );
        assert_eq!(blocked_inbox.recv().await, Some(heartbeat));
        assert_eq!(Instant::now() - start, EXPECTED_HEARTBEAT_INTERVAL * 5);
        assert_eq!(
            blocked_inbox.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        );
        drop(sender);
        let node = task.await.unwrap();
        assert_eq!(node.current_term(), 0);
    }

    // 당선 직후 막힌 피어는 채널이 비면 다음 50ms 주기를 기다리지 않고 첫 하트비트를 받는다.
    #[tokio::test(start_paused = true)]
    async fn election_heartbeat_waits_for_a_full_peer() {
        let (ready, mut ready_inbox) = mpsc::channel(1);
        let (blocked, mut blocked_inbox) = mpsc::channel(1);
        let filler = request(1, 0, Request::RequestVote);
        blocked.try_send(filler.clone()).unwrap();
        let (candidate, _) = follower(HashMap::from([(1, ready), (2, blocked)])).on_timeout();
        let (sender, inbox) = mpsc::channel(1);
        let task = tokio::spawn(candidate.run_node(inbox));
        sender.send(vote(1, 0, 1, true)).await.unwrap();

        let heartbeat = heartbeat_request(NODE_ID, 1, 0);
        assert_eq!(ready_inbox.recv().await, Some(heartbeat.clone()));
        let elected_at = Instant::now();
        advance(Duration::from_millis(20)).await;
        assert_eq!(blocked_inbox.try_recv(), Ok(filler));
        assert_eq!(blocked_inbox.recv().await, Some(heartbeat));
        assert_eq!(Instant::now() - elected_at, Duration::from_millis(20));
        drop(sender);
        task.await.unwrap();
    }

    // 닫히거나 가득 찬 피어가 있어도 후보자는 투표 응답을 처리하며, 막힌 채널이 비면 대기 중인 요청을 전달한다.
    #[tokio::test(start_paused = true)]
    async fn blocked_vote_request_does_not_block_inbox_or_other_peers() {
        let (ready, mut ready_inbox) = mpsc::channel(1);
        let (blocked, mut blocked_inbox) = mpsc::channel(1);
        let (closed, closed_inbox) = mpsc::channel(1);
        drop(closed_inbox);
        let filler = heartbeat_request(1, 0, 0);
        blocked.try_send(filler.clone()).unwrap();
        let node = follower(HashMap::from([(1, ready), (2, blocked), (4, closed)]));
        let (sender, inbox) = mpsc::channel(1);
        let task = tokio::spawn(node.run_node(inbox));
        let rv = request(NODE_ID, 1, Request::RequestVote);
        assert_eq!(ready_inbox.recv().await, Some(rv.clone()));
        sender.send(vote(1, 0, 1, true)).await.unwrap();
        drop(sender.reserve().await.unwrap());
        assert_eq!(blocked_inbox.try_recv(), Ok(filler));
        assert_eq!(blocked_inbox.recv().await, Some(rv));
        drop(sender);
        assert_wins_with_vote(task.await.unwrap(), 2);
    }

    // 수신 채널이 닫히면 팔로워는 선거 마감을 기다리지 않고 원래 상태로 즉시 반환된다.
    #[tokio::test(start_paused = true)]
    async fn closed_inbox_returns_follower_before_election_deadline() {
        let node = follower_with_ids(&[]);
        let deadline = node.deadline();
        let start = Instant::now();
        let (sender, inbox) = mpsc::channel(1);
        drop(sender);
        let node = node.run_node(inbox).await;
        assert_eq!(node.deadline(), deadline);
        assert_eq!(Instant::now(), start);
        assert_follower_timer_resets(node).await;
    }

    // 후보자의 수신 채널이 닫히면 가득 찬 피어 채널에 대기 중인 요청을 취소하고 즉시 반환한다.
    #[tokio::test(start_paused = true)]
    async fn closing_candidate_inbox_cancels_pending_vote_request() {
        let (sender, inbox) = mpsc::channel(1);
        let (ready, mut ready_inbox) = mpsc::channel(1);
        let (full, mut full_inbox) = mpsc::channel(1);
        let filler = heartbeat_request(1, 0, 0);
        full.try_send(filler.clone()).unwrap();
        let node = follower(HashMap::from([(1, ready), (2, full)]));
        let task = tokio::spawn(node.run_node(inbox));
        assert_eq!(
            ready_inbox.recv().await,
            Some(request(NODE_ID, 1, Request::RequestVote))
        );
        drop(sender);
        let node = timeout(Duration::from_millis(1), task)
            .await
            .unwrap()
            .unwrap();
        assert_wins_with_vote(node, 1);
        assert_eq!(full_inbox.try_recv(), Ok(filler));
        assert_eq!(
            full_inbox.try_recv(),
            Err(mpsc::error::TryRecvError::Disconnected)
        );
    }

    // 세 노드가 채널로 통신할 때 첫 후보자는 실제 피어의 승인으로 당선되고 같은 임기의 하트비트를 즉시, 이후 50ms마다 보낸다.
    #[tokio::test(start_paused = true)]
    async fn three_nodes_elect_a_leader_and_exchange_heartbeats() {
        let (a, a_inbox) = mpsc::channel(8);
        let (b, b_inbox) = mpsc::channel(8);
        let (c, c_inbox) = mpsc::channel(8);
        // A에서 C로 가는 채널을 중계하여 실제 송신 내용과 시각을 관찰한다.
        let (a_to_c, mut wire) = mpsc::channel(8);
        let first = new_node(
            1,
            InitialRole::Follower,
            HashMap::from([(2, b.clone()), (3, a_to_c)]),
        );
        let election = first.deadline();
        let first = tokio::spawn(first.run_node(a_inbox));
        let rv = timeout(Duration::from_millis(301), wire.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rv, request(1, 1, Request::RequestVote));
        assert_eq!(Instant::now(), election);
        let second = new_node(
            2,
            InitialRole::Follower,
            HashMap::from([(1, a.clone()), (3, c.clone())]),
        );
        let third = new_node(3, InitialRole::Follower, HashMap::from([(1, a), (2, b)]));
        let second = tokio::spawn(second.run_node(b_inbox));
        let third = tokio::spawn(third.run_node(c_inbox));
        c.send(rv).await.unwrap();
        for period in 0..=8 {
            let heartbeat = timeout(Duration::from_millis(51), wire.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(heartbeat, heartbeat_request(1, 1, 0));
            assert_eq!(
                Instant::now() - election,
                EXPECTED_HEARTBEAT_INTERVAL * period
            );
            c.send(heartbeat).await.unwrap();
        }
        second.abort();
        third.abort();
        let node = first.await.unwrap();
        assert_eq!(node.current_term(), 1);
    }
}
