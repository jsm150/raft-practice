pub type NodeId = u64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    Put { key: String, value: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogEntry {
    pub term: u64,
    pub command: Command,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendEntries {
    pub prev_log_index: usize,
    pub prev_log_term: u64,
    pub entries: Vec<LogEntry>,
    pub leader_commit: usize,
}

impl AppendEntries {
    /// 응답이 가리키는 로그 범위를 원래 요청에서 가져온다.
    pub fn reply(&self, request_term: u64, success: bool) -> AppendEntriesReply {
        AppendEntriesReply {
            request_term,
            prev_log_index: self.prev_log_index,
            last_log_index: self.prev_log_index.saturating_add(self.entries.len()),
            success,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppendEntriesReply {
    pub request_term: u64,
    pub prev_log_index: usize,
    pub last_log_index: usize,
    pub success: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    pub from: NodeId,
    pub term: u64,
    pub body: MessageBody,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MessageBody {
    Request(Request),
    Response(Response),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Request {
    Heartbeat { leader_commit: usize },
    AppendEntries(AppendEntries),
    RequestVote,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Response {
    Vote { request_term: u64, granted: bool },
    Heartbeat { success: bool },
    AppendEntries(AppendEntriesReply),
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::mpsc;

    // 채널을 거친 메시지는 발신자와 임기, 하트비트의 커밋 위치, 복제할 명령과 응답의 로그 범위를 보존한다.
    #[tokio::test]
    async fn channel_preserves_sender_and_message_body() {
        let (sender, mut inbox) = mpsc::channel(1);
        let append = AppendEntries {
            prev_log_index: 2,
            prev_log_term: 1,
            leader_commit: 2,
            entries: vec![LogEntry {
                term: 3,
                command: Command::Put {
                    key: "k".into(),
                    value: "v".into(),
                },
            }],
        };
        let bodies = [
            MessageBody::Request(Request::Heartbeat { leader_commit: 2 }),
            MessageBody::Response(Response::AppendEntries(append.reply(3, true))),
            MessageBody::Request(Request::AppendEntries(append)),
            MessageBody::Request(Request::RequestVote),
            MessageBody::Response(Response::Heartbeat { success: true }),
            MessageBody::Response(Response::Heartbeat { success: false }),
            MessageBody::Response(Response::Vote {
                request_term: 4,
                granted: true,
            }),
            MessageBody::Response(Response::Vote {
                request_term: 2,
                granted: false,
            }),
        ];

        for (from, body) in (1..).zip(bodies) {
            let message = Message {
                from,
                term: 3,
                body,
            };
            sender.send(message.clone()).await.unwrap();
            assert_eq!(inbox.recv().await, Some(message));
        }
    }
}
