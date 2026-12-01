use crate::Outgoing;
use crate::message::{Message, MessageBody, NodeId, Request};
use futures_util::future::BoxFuture;
use futures_util::stream::{FuturesUnordered, StreamExt};
use std::collections::{HashMap, HashSet};
use tokio::sync::mpsc;

type PendingSend = BoxFuture<'static, Option<(NodeId, u64)>>;

#[derive(Default)]
pub(super) struct Outbox {
    sends: FuturesUnordered<PendingSend>,
    pending_heartbeats: HashSet<(NodeId, u64)>,
}

impl Outbox {
    pub(super) fn schedule(
        &mut self,
        outgoing: Outgoing,
        peers: &HashMap<NodeId, mpsc::Sender<Message>>,
    ) {
        match outgoing {
            Outgoing::Broadcast(message) => {
                for (&to, sender) in peers {
                    self.schedule_to(to, sender, &message);
                }
            }
            Outgoing::Reply { to, message } => {
                if let Some(sender) = peers.get(&to) {
                    self.schedule_to(to, sender, &message);
                }
            }
        }
    }

    fn schedule_to(&mut self, to: NodeId, sender: &mpsc::Sender<Message>, message: &Message) {
        let heartbeat = matches!(message.body, MessageBody::Request(Request::Heartbeat))
            .then_some((to, message.term));
        if let Some(key) = heartbeat
            && !self.pending_heartbeats.insert(key)
        {
            return;
        }
        let sender = sender.clone();
        let message = message.clone();
        self.sends.push(Box::pin(async move {
            let _ = sender.send(message).await;
            heartbeat
        }));
    }

    pub(super) async fn finish_next(&mut self) -> Option<()> {
        if let Some(key) = self.sends.next().await? {
            self.pending_heartbeats.remove(&key);
        }
        Some(())
    }
}
