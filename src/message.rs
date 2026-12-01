pub type NodeId = u64;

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
    Heartbeat,
    Data(Vec<u8>),
    RequestVote,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Response {
    Vote { request_term: u64, granted: bool },
    Heartbeat { success: bool },
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::mpsc;

    // 채널을 거친 요청과 응답은 발신자 ID와 임기를 유지하며, 하트비트의 성공 여부와 투표의 요청 임기도 보존된다.
    #[tokio::test]
    async fn channel_preserves_sender_and_message_body() {
        let (sender, mut inbox) = mpsc::channel(1);
        let bodies = [
            MessageBody::Request(Request::Heartbeat),
            MessageBody::Request(Request::Data(vec![0, 255])),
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
