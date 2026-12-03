use crate::message::{Message, NodeId};
use crate::{Action, Outgoing, WhenFull};
use futures_util::future::BoxFuture;
use futures_util::stream::{FuturesUnordered, StreamExt};
use std::collections::HashMap;
use tokio::sync::mpsc;

#[derive(Default)]
pub(super) struct Outbox {
    sends: FuturesUnordered<BoxFuture<'static, ()>>,
}

impl Outbox {
    pub(super) fn dispatch(
        &mut self,
        actions: Vec<Action>,
        peers: &HashMap<NodeId, mpsc::Sender<Message>>,
    ) {
        for action in actions {
            match action {
                Action::SendPeer(outgoing) => self.schedule_peer(outgoing, peers),
                Action::ReplyClient { reply_to, result } => {
                    let _ = reply_to.send(result);
                }
            }
        }
    }

    fn schedule_peer(
        &mut self,
        outgoing: Outgoing,
        peers: &HashMap<NodeId, mpsc::Sender<Message>>,
    ) {
        match outgoing {
            Outgoing::Broadcast { message, when_full } => {
                for sender in peers.values() {
                    self.schedule_to(sender, message.clone(), when_full);
                }
            }
            Outgoing::Unicast {
                to,
                message,
                when_full,
            } => {
                if let Some(sender) = peers.get(&to) {
                    self.schedule_to(sender, message, when_full);
                }
            }
        }
    }

    fn schedule_to(
        &mut self,
        sender: &mpsc::Sender<Message>,
        message: Message,
        when_full: WhenFull,
    ) {
        match when_full {
            WhenFull::Skip => {
                let _ = sender.try_send(message);
            }
            WhenFull::Wait => {
                let sender = sender.clone();
                self.sends.push(Box::pin(async move {
                    let _ = sender.send(message).await;
                }));
            }
        }
    }

    pub(super) async fn finish_next(&mut self) -> Option<()> {
        self.sends.next().await
    }
}
