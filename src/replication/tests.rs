use super::*;
use crate::message::{Message, Response};
use crate::{ActiveNode, ClientError, Follower, InitialRole, NodeInfo, new_node};
use std::collections::HashMap;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;

const ME: NodeId = 10;

fn put(value: &str) -> Command {
    Command::Put {
        key: "색".into(),
        value: value.into(),
    }
}

fn client(value: &str) -> (ClientRequest, oneshot::Receiver<Result<usize, ClientError>>) {
    let (reply_to, reply) = oneshot::channel();
    (
        ClientRequest {
            command: put(value),
            reply_to,
        },
        reply,
    )
}

fn leader(peers: &[NodeId]) -> Node<Leader> {
    let senders = peers.iter().map(|&id| (id, mpsc::channel(1).0)).collect();
    Node::new(ME, Follower::new(), senders)
        .start_election()
        .become_leader()
}

fn append_for(messages: &[Outgoing], peer: NodeId) -> &AppendEntries {
    messages
        .iter()
        .find_map(|out| match out {
            Outgoing::Unicast {
                to,
                message:
                    Message {
                        body: MessageBody::Request(Request::AppendEntries(append)),
                        ..
                    },
                ..
            } if *to == peer => Some(append),
            _ => None,
        })
        .expect("피어의 복제 요청")
}

fn periodic_heartbeat(to: NodeId, term: u64, leader_commit: usize) -> Outgoing {
    Outgoing::send_to(
        to,
        Message {
            from: ME,
            term,
            body: MessageBody::Request(Request::Heartbeat { leader_commit }),
        },
        WhenFull::Skip,
    )
}

async fn recv_append(inbox: &mut mpsc::Receiver<Message>) -> (u64, AppendEntries) {
    let message = timeout(Duration::from_millis(1), inbox.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(message.from, ME);
    let MessageBody::Request(Request::AppendEntries(append)) = message.body else {
        panic!("복제 요청을 기대했으나 {:?} 수신", message.body);
    };
    (message.term, append)
}

// 3노드에서 로컬 기록과 하트비트 응답만으로는 성공하지 않고, 한 피어가 복제를 확인하면 다른 피어의 커밋 통지가 막혀도 적용 후 성공한다.
#[tokio::test(start_paused = true)]
async fn client_completes_after_majority_without_waiting_for_commit_notifications() {
    let (b, mut from_b) = mpsc::channel(1);
    let (c, mut from_c) = mpsc::channel(1);
    let node = new_node(ME, InitialRole::Leader, HashMap::from([(1, b), (2, c)]));
    let (peers, inbox) = mpsc::channel(2);
    let (clients, requests) = mpsc::channel(1);
    let task = tokio::spawn(node.run_node_with_clients(inbox, requests));
    let (write, mut result) = client("파랑");
    clients.send(write).await.unwrap();
    let (term, append) = recv_append(&mut from_b).await;
    assert_eq!(
        (
            append.prev_log_index,
            append.prev_log_term,
            append.leader_commit
        ),
        (0, 0, 0)
    );
    assert_eq!(
        append.entries,
        [LogEntry {
            term,
            command: put("파랑")
        }]
    );
    peers
        .send(Message {
            from: 1,
            term,
            body: MessageBody::Response(Response::Heartbeat { success: true }),
        })
        .await
        .unwrap();
    assert!(
        timeout(Duration::from_millis(1), &mut result)
            .await
            .is_err()
    );
    peers
        .send(Message {
            from: 1,
            term,
            body: MessageBody::Response(Response::AppendEntries(append.reply(term, true))),
        })
        .await
        .unwrap();
    assert_eq!(
        timeout(Duration::from_millis(1), result)
            .await
            .unwrap()
            .unwrap(),
        Ok(1)
    );
    let (_, notice) = recv_append(&mut from_b).await;
    assert_eq!(
        (
            notice.prev_log_index,
            notice.prev_log_term,
            notice.leader_commit
        ),
        (1, term, 1)
    );
    assert!(notice.entries.is_empty());
    assert_eq!(recv_append(&mut from_c).await.1, append);
    let (_, lagging) = recv_append(&mut from_c).await;
    assert_eq!(
        (
            lagging.prev_log_index,
            lagging.leader_commit,
            lagging.entries
        ),
        (0, 1, append.entries)
    );
    drop(peers);
    assert_eq!(task.await.unwrap().applied_value("색"), Some("파랑"));
}

// 짝수 클러스터에서 중복·비멤버·이전 임기 응답으로 과반수를 채울 수 없고, 서로 다른 과반수가 복제하면 두 Put을 로그 순서대로 적용한다.
#[test]
fn per_peer_suffixes_and_distinct_majority_apply_overwrites_in_order() {
    let mut node = leader(&[ME, 1, 2, 3]);
    let term = node.current_term;
    let (first, mut r1) = client("파랑");
    let requests = node.submit(first);
    assert_eq!(requests.len(), 3);
    let first_ack = append_for(&requests, 1).reply(term, true);
    assert!(node.handle_append_reply(1, first_ack).is_empty());
    let (second, mut r2) = client("초록");
    let sends = node.submit(second);
    let b = append_for(&sends, 1);
    let c = append_for(&sends, 2);
    assert_eq!((b.prev_log_index, b.prev_log_term), (1, term));
    assert_eq!(
        b.entries,
        [LogEntry {
            term,
            command: put("초록")
        }]
    );
    assert_eq!(c.prev_log_index, 0);
    assert_eq!(c.entries, node.log);
    let ack = b.reply(term, true);
    for (id, reply) in [(1, ack), (1, ack), (42, ack), (2, c.reply(term - 1, true))] {
        assert!(node.handle_append_reply(id, reply).is_empty());
    }
    assert_eq!(
        (
            node.commit_index,
            node.last_applied,
            node.applied_value("색")
        ),
        (0, 0, None)
    );
    assert_eq!(r1.try_recv(), Err(oneshot::error::TryRecvError::Empty));
    assert_eq!(r2.try_recv(), Err(oneshot::error::TryRecvError::Empty));
    let notices = node.handle_append_reply(2, c.reply(term, true));
    assert_eq!(notices.len(), 3);
    assert_eq!((node.commit_index, node.last_applied), (2, 2));
    assert_eq!(node.applied_value("색"), Some("초록"));
    assert_eq!((r1.try_recv(), r2.try_recv()), (Ok(Ok(1)), Ok(Ok(2))));
    assert!(node.handle_append_reply(1, first_ack).is_empty());
    assert_eq!(node.role.next_index()[&1], 3);
    assert_eq!(append_for(&notices, 3).entries, node.log);
}

// 커밋 직후의 통지가 유실돼도 복제를 마친 피어에는 하트비트로 커밋 위치를 다시 알리고, 뒤처진 피어에만 로그를 재전송한다.
#[tokio::test(start_paused = true)]
async fn timeouts_repeat_commit_in_heartbeats_and_retry_only_missing_entries() {
    let mut node = leader(&[1, 2]);
    let term = node.current_term;
    let ack = |append: &AppendEntries| Message {
        from: 1,
        term,
        body: MessageBody::Response(Response::AppendEntries(append.reply(term, true))),
    };
    let (write, mut result) = client("초록");
    let sends = node.submit(write);
    let (node, retries) = Box::new(node).on_timeout();
    assert_eq!(append_for(&retries, 1), append_for(&sends, 1));
    assert_eq!(result.try_recv(), Err(oneshot::error::TryRecvError::Empty));
    let (mut node, notices) = node.on_message(ack(append_for(&retries, 1)));
    assert_eq!(result.try_recv(), Ok(Ok(1)));
    let notice = append_for(&notices, 1);
    assert!(notice.entries.is_empty());
    assert_eq!(notice.leader_commit, 1);
    for _ in 0..2 {
        tokio::time::sleep_until(node.deadline()).await;
        let (next, outgoing) = node.on_timeout();
        node = next;
        assert_eq!(outgoing.len(), 3);
        assert!(outgoing.contains(&periodic_heartbeat(1, term, 1)));
        assert!(outgoing.contains(&periodic_heartbeat(2, term, 0)));
        assert_eq!(append_for(&outgoing, 2), append_for(&notices, 2));
    }
}

// 리더가 8번까지 커밋하면 10번까지 복제한 피어에도 8을 알리고, 10번을 커밋한 뒤에도 8번까지만 복제한 피어에는 8을 알린다.
#[test]
fn heartbeat_commit_is_bounded_by_leader_commit_and_each_peers_match_index() {
    let mut node = leader(&[1, 2, 3]);
    let term = node.current_term;
    for _ in 1..8 {
        node.submit(client("초록").0);
    }
    let eighth = node.submit(client("여덟").0);
    node.handle_append_reply(1, append_for(&eighth, 1).reply(term, true));
    node.submit(client("아홉").0);
    let tenth = node.submit(client("열").0);
    node.handle_append_reply(2, append_for(&tenth, 2).reply(term, true));
    assert_eq!(node.commit_index, 8);
    let heartbeats = node.heartbeats(WhenFull::Skip);
    assert!(heartbeats.contains(&periodic_heartbeat(2, term, 8)));
    assert!(heartbeats.contains(&periodic_heartbeat(3, term, 0)));

    node.handle_append_reply(3, append_for(&tenth, 3).reply(term, true));
    assert_eq!(node.commit_index, 10);
    let (_, outgoing) = Box::new(node).on_timeout();
    assert!(outgoing.contains(&periodic_heartbeat(1, term, 8)));
    assert!(outgoing.contains(&periodic_heartbeat(2, term, 10)));
    assert!(outgoing.contains(&periodic_heartbeat(3, term, 10)));
    let retry = append_for(&outgoing, 1);
    assert_eq!(retry.prev_log_index, 8);
    assert_eq!(retry.entries.len(), 2);
}

// 오래된 리더가 보낸 복제 요청은 거절하고, 응답에는 팔로워의 현재 임기와 거절된 요청의 원래 로그 범위를 담는다.
#[test]
fn follower_rejects_a_stale_append_with_its_current_term() {
    let follower = Node::new(1, Follower::new(), HashMap::new())
        .start_election()
        .with_role(Follower::new());
    let current_term = follower.current_term;
    let stale_term = current_term - 1;
    let append = AppendEntries {
        prev_log_index: 2,
        prev_log_term: stale_term,
        entries: vec![LogEntry {
            term: stale_term,
            command: put("빨강"),
        }],
        leader_commit: 2,
    };
    let rejection = Message {
        from: 1,
        term: current_term,
        body: MessageBody::Response(Response::AppendEntries(append.reply(stale_term, false))),
    };
    let (node, replies) = Box::new(follower).on_message(Message {
        from: ME,
        term: stale_term,
        body: MessageBody::Request(Request::AppendEntries(append)),
    });
    assert_eq!(node.current_term(), current_term);
    assert_eq!(replies, [Outgoing::send_to(ME, rejection, WhenFull::Wait)]);
    assert_eq!(node.applied_value("색"), None);
}

// 재선출된 리더는 거절된 피어만 이전 위치부터 재전송하며, 이전 임기 로그는 이번 임기의 항목이 과반수에 복제될 때 함께 커밋한다.
#[test]
fn reelected_leader_backtracks_without_regressing_on_late_replies() {
    let mut old = leader(&[1, 2]);
    let old_term = old.current_term;
    let (first, _) = client("첫째");
    old.submit(first);
    let (second, mut pending) = client("둘째");
    old.submit(second);
    let mut follower = old.with_role(Follower::new());
    assert_eq!(pending.try_recv(), Ok(Err(ClientError::OutcomeUnknown)));
    let (request, mut rejected) = client("거절");
    assert!(follower.on_client_request(request).is_empty());
    assert_eq!(rejected.try_recv(), Ok(Err(ClientError::NotLeader)));
    let mut candidate = follower.start_election();
    let (request, mut rejected) = client("거절");
    assert!(candidate.on_client_request(request).is_empty());
    assert_eq!(rejected.try_recv(), Ok(Err(ClientError::NotLeader)));
    let mut node = candidate.become_leader();
    let term = node.current_term;
    assert_eq!(node.role.next_index(), &HashMap::from([(1, 3), (2, 3)]));
    let probes = node.retry_replication();
    let probe = append_for(&probes, 1);
    assert_eq!((probe.prev_log_index, probe.prev_log_term), (2, old_term));
    assert!(probe.entries.is_empty());
    let refusal = probe.reply(term, false);
    let retry = node.handle_append_reply(1, refusal);
    assert_eq!(retry.len(), 1);
    let suffix = append_for(&retry, 1);
    assert_eq!((suffix.prev_log_index, suffix.prev_log_term), (1, old_term));
    assert_eq!(suffix.entries, node.log[1..]);
    assert_eq!(node.role.next_index()[&2], 3);
    assert!(node.handle_append_reply(1, refusal).is_empty());
    assert!(
        node.handle_append_reply(1, suffix.reply(term, true))
            .is_empty()
    );
    assert!(node.handle_append_reply(1, refusal).is_empty());
    assert_eq!(node.role.next_index()[&1], 3);
    assert_eq!((node.commit_index, node.last_applied), (0, 0));
    let (third, mut result) = client("셋째");
    let sends = node.submit(third);
    node.handle_append_reply(1, append_for(&sends, 1).reply(term, true));
    assert_eq!(result.try_recv(), Ok(Ok(3)));
    assert_eq!((node.commit_index, node.last_applied), (3, 3));
    assert_eq!(node.applied_value("색"), Some("셋째"));
}

// 단일 노드는 피어 응답 없이 곧바로 적용하며, 높은 임기의 메시지로 물러나도 이미 적용한 값을 보존한다.
#[test]
fn single_node_commits_locally_and_preserves_applied_state_on_demotion() {
    let mut node = leader(&[]);
    let (request, mut result) = client("빨강");
    assert!(node.on_client_request(request).is_empty());
    assert_eq!(result.try_recv(), Ok(Ok(1)));
    assert_eq!((node.commit_index, node.last_applied), (1, 1));
    let (follower, _) = Box::new(node).on_message(Message {
        from: 1,
        term: 2,
        body: MessageBody::Request(Request::Heartbeat { leader_commit: 0 }),
    });
    assert_eq!(follower.applied_value("색"), Some("빨강"));
}

// 실행 중인 리더가 과반수 확보 전에 강등되거나 피어 채널이 닫히면 대기 중인 쓰기 결과는 미확정으로 반환된다.
#[tokio::test(start_paused = true)]
async fn losing_leadership_or_stopping_resolves_pending_writes() {
    for demote in [false, true] {
        let (peer, mut from_node) = mpsc::channel(2);
        let (peers, inbox) = mpsc::channel(1);
        let (clients, requests) = mpsc::channel(1);
        let node = new_node(ME, InitialRole::Leader, HashMap::from([(1, peer)]));
        let task = tokio::spawn(node.run_node_with_clients(inbox, requests));
        let (request, result) = client("빨강");
        clients.send(request).await.unwrap();
        let (term, append) = recv_append(&mut from_node).await;
        if demote {
            peers
                .send(Message {
                    from: 1,
                    term: term + 1,
                    body: MessageBody::Response(Response::AppendEntries(append.reply(term, true))),
                })
                .await
                .unwrap();
            let (request, rejected) = client("초록");
            assert_eq!(
                timeout(Duration::from_millis(1), result)
                    .await
                    .unwrap()
                    .unwrap(),
                Err(ClientError::OutcomeUnknown)
            );
            clients.send(request).await.unwrap();
            assert_eq!(rejected.await.unwrap(), Err(ClientError::NotLeader));
            drop(clients);
            peers
                .send(Message {
                    from: 1,
                    term: term + 1,
                    body: MessageBody::Request(Request::Heartbeat { leader_commit: 0 }),
                })
                .await
                .unwrap();
            assert_eq!(
                from_node.recv().await.unwrap().body,
                MessageBody::Response(Response::Heartbeat { success: true })
            );
            drop(peers);
        } else {
            drop(peers);
            assert_eq!(
                timeout(Duration::from_millis(1), result)
                    .await
                    .unwrap()
                    .unwrap(),
                Err(ClientError::OutcomeUnknown)
            );
        }
        assert_eq!(task.await.unwrap().applied_value("색"), None);
    }
}
