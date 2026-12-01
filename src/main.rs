use raft_practice::{InitialRole, new_node};
use std::collections::HashMap;
use tokio::sync::mpsc;
use tokio::task::JoinSet;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let leader_id = 1;
    let mut senders = HashMap::new();
    let mut inboxes = Vec::new();
    for id in [1, 2, 3] {
        let (sender, inbox) = mpsc::channel(2);
        senders.insert(id, sender);
        inboxes.push((id, inbox));
    }

    let mut tasks = JoinSet::new();
    for (id, inbox) in inboxes {
        let role = if id == leader_id {
            InitialRole::Leader
        } else {
            InitialRole::Follower
        };
        let node = new_node(id, role, senders.clone());
        tasks.spawn(node.run_node(inbox));
    }
    drop(senders);
    tasks.join_all().await;
}
