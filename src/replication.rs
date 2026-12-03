use crate::message::{AppendEntries, AppendEntriesReply, MessageBody, NodeId, Request};
use crate::{Action, ClientRequest, Command, Leader, LogEntry, Node, Outgoing, WhenFull};
use tokio::time::Instant;

#[cfg(test)]
mod tests;

impl Node<Leader> {
    pub(super) fn submit(&mut self, request: ClientRequest) -> Vec<Action> {
        self.log.push(LogEntry {
            term: self.current_term,
            command: request.command,
        });
        self.role.pending.insert(self.log.len(), request.reply_to);
        // 단일 노드는 자신의 로그만으로 과반수를 충족한다.
        if self.peers.is_empty() {
            return self.advance_commit();
        }
        self.replicate_to_all()
    }

    fn append_to(&self, peer: NodeId, when_full: WhenFull) -> Action {
        let prev = self.role.next_index()[&peer] - 1;
        let append = AppendEntries {
            prev_log_index: prev,
            prev_log_term: prev.checked_sub(1).map_or(0, |i| self.log[i].term),
            entries: self.log[prev..].to_vec(),
            leader_commit: self.commit_index,
        };
        let message = self.message(MessageBody::Request(Request::AppendEntries(append)));
        Action::SendPeer(Outgoing::send_to(peer, message, when_full))
    }

    fn replicate_to_all(&mut self) -> Vec<Action> {
        if !self.peers.is_empty() {
            self.role.record_send(Instant::now());
        }
        self.peers
            .keys()
            .map(|&id| self.append_to(id, WhenFull::Wait))
            .collect()
    }

    pub(super) fn retry_replication(&self) -> Vec<Action> {
        self.peers
            .keys()
            .copied()
            .filter(|&id| self.role.match_index(id) < self.log.len())
            .map(|id| self.append_to(id, WhenFull::Skip))
            .collect()
    }

    pub(super) fn handle_append_reply(
        &mut self,
        peer: NodeId,
        reply: AppendEntriesReply,
    ) -> Vec<Action> {
        if reply.request_term != self.current_term
            || !self.peers.contains_key(&peer)
            || reply.prev_log_index > reply.last_log_index
            || reply.last_log_index > self.log.len()
        {
            return Vec::new();
        }
        if !reply.success {
            if self.role.backtrack(peer, reply.prev_log_index) {
                self.role.record_send(Instant::now());
                return vec![self.append_to(peer, WhenFull::Wait)];
            }
            return Vec::new();
        }
        self.role.acknowledge(peer, reply.last_log_index);
        self.advance_commit()
    }

    fn advance_commit(&mut self) -> Vec<Action> {
        let index = self.role.majority_index(self.log.len());
        if index <= self.commit_index || self.log[index - 1].term != self.current_term {
            return Vec::new();
        }
        let newly_committed = self.commit_index + 1..=index;
        self.commit_index = index;
        self.apply_committed();
        let mut actions = Vec::new();
        for index in newly_committed {
            if let Some(reply_to) = self.role.pending.remove(&index) {
                actions.push(Action::ReplyClient {
                    reply_to,
                    result: Ok(index),
                });
            }
        }
        actions.extend(self.replicate_to_all());
        actions
    }
}

impl<R> Node<R> {
    fn apply_committed(&mut self) {
        for entry in &self.log[self.last_applied..self.commit_index] {
            match &entry.command {
                Command::Put { key, value } => {
                    self.values.insert(key.clone(), value.clone());
                }
            }
        }
        self.last_applied = self.commit_index;
    }
}
