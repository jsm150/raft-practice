use crate::message::{AppendEntries, AppendEntriesReply, MessageBody, NodeId, Request};
use crate::{ClientRequest, Command, Leader, LogEntry, Node, Outgoing, WhenFull};
use tokio::time::Instant;

#[cfg(test)]
mod tests;

impl Node<Leader> {
    pub(super) fn submit(&mut self, request: ClientRequest) -> Vec<Outgoing> {
        self.log.push(LogEntry {
            term: self.current_term,
            command: request.command,
        });
        self.role.pending.insert(self.log.len(), request.reply_to);
        // 단일 노드는 자신의 로그만으로 과반수를 충족한다.
        self.advance_commit();
        self.replicate_to_all()
    }

    fn append_to(&self, peer: NodeId, when_full: WhenFull) -> Outgoing {
        let prev = self.role.next_index()[&peer] - 1;
        let append = AppendEntries {
            prev_log_index: prev,
            prev_log_term: prev.checked_sub(1).map_or(0, |i| self.log[i].term),
            entries: self.log[prev..].to_vec(),
            leader_commit: self.commit_index,
        };
        let message = self.message(MessageBody::Request(Request::AppendEntries(append)));
        Outgoing::send_to(peer, message, when_full)
    }

    fn replicate_to_all(&mut self) -> Vec<Outgoing> {
        if !self.peers.is_empty() {
            self.role.record_send(Instant::now());
        }
        self.peers
            .keys()
            .map(|&id| self.append_to(id, WhenFull::Wait))
            .collect()
    }

    pub(super) fn retry_replication(&self) -> Vec<Outgoing> {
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
    ) -> Vec<Outgoing> {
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
        if self.advance_commit() {
            return self.replicate_to_all();
        }
        Vec::new()
    }

    fn advance_commit(&mut self) -> bool {
        let index = self.role.majority_index(self.log.len());
        if index <= self.commit_index || self.log[index - 1].term != self.current_term {
            return false;
        }
        let newly_committed = self.commit_index + 1..=index;
        self.commit_index = index;
        self.apply_committed();
        for index in newly_committed {
            if let Some(reply) = self.role.pending.remove(&index) {
                let _ = reply.send(Ok(index));
            }
        }
        true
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
