//! A node that has applied its own removal cannot campaign.
//!
//! `hup` did not refuse a node with no progress of its own, so a removed node asked to campaign became
//! a candidate; the remaining voters granted the vote and `become_leader` panicked on the missing
//! progress. `hup` now refuses exactly the node `become_leader` would fail on, which is the node with
//! no progress, while a learner (which has one) can still campaign when asked.

use std::collections::HashMap;

use raft::eraftpb::{
    ConfChangeSingle, ConfChangeType, ConfChangeV2, ConfState, EntryType, Message,
};
use raft::storage::MemStorage;
use raft::{Config, RawNode, StateRole};

fn logger() -> slog::Logger {
    slog::Logger::root(slog::Discard, slog::o!())
}

fn remove_node(id: u64) -> ConfChangeV2 {
    let mut cs = ConfChangeSingle::default();
    cs.set_change_type(ConfChangeType::RemoveNode);
    cs.node_id = id;
    ConfChangeV2 {
        changes: vec![cs].into(),
        ..Default::default()
    }
}

/// Persist what the ready carries, apply the committed configuration change (the only one this test
/// proposes is the removal of node 1), advance; return the messages to send.
fn drain(node: &mut RawNode<MemStorage>) -> Vec<Message> {
    let mut msgs = Vec::new();
    while node.has_ready() {
        let mut rd = node.ready();
        if !rd.entries().is_empty() {
            node.mut_store().wl().append(rd.entries()).unwrap();
        }
        if let Some(hs) = rd.hs() {
            node.mut_store().wl().set_hardstate(hs.clone());
        }
        msgs.extend(rd.take_messages());
        msgs.extend(rd.take_persisted_messages());
        let mut committed = rd.take_committed_entries();
        let mut light = node.advance(rd);
        msgs.extend(light.take_messages());
        committed.extend(light.take_committed_entries());
        for e in &committed {
            if e.get_entry_type() == EntryType::EntryConfChangeV2 {
                node.apply_conf_change(&remove_node(1)).unwrap();
            }
        }
        node.advance_apply();
    }
    msgs
}

/// Deliver messages among the three nodes until none is left. A response from a peer the receiver no
/// longer tracks is refused by `RawNode::step`; that is expected and ignored.
fn settle(nodes: &mut HashMap<u64, RawNode<MemStorage>>) {
    loop {
        let mut pending = Vec::new();
        for id in 1..=3u64 {
            pending.extend(drain(nodes.get_mut(&id).unwrap()));
        }
        if pending.is_empty() {
            return;
        }
        for m in pending {
            let _ = nodes.get_mut(&m.to).unwrap().step(m);
        }
    }
}

#[test]
fn removed_node_asked_to_campaign_stays_a_follower() {
    let mut nodes: HashMap<u64, RawNode<MemStorage>> = (1..=3u64)
        .map(|id| {
            let storage = MemStorage::new_with_conf_state(ConfState {
                voters: vec![1, 2, 3],
                ..Default::default()
            });
            (
                id,
                RawNode::new(&Config::new(id), storage, &logger()).unwrap(),
            )
        })
        .collect();

    // Node 2 is elected and removes node 1; every node applies the removal.
    nodes.get_mut(&2).unwrap().campaign().unwrap();
    settle(&mut nodes);
    assert_eq!(nodes[&2].raft.state, StateRole::Leader);
    nodes
        .get_mut(&2)
        .unwrap()
        .propose_conf_change(vec![], remove_node(1))
        .unwrap();
    settle(&mut nodes);
    assert!(
        nodes[&2].raft.prs().get(1).is_none(),
        "the leader applied the removal"
    );
    assert!(
        !nodes[&1].raft.promotable(),
        "node 1 applied its own removal"
    );
    assert_eq!(nodes[&1].raft.state, StateRole::Follower);

    // Node 1 is asked to campaign: it has no progress of its own, so it must stay a follower
    // instead of becoming a candidate and panicking when it wins.
    nodes.get_mut(&1).unwrap().campaign().unwrap();
    assert_eq!(
        nodes[&1].raft.state,
        StateRole::Follower,
        "a removed node must not become a candidate"
    );

    // Delivering the vote requests a removed node might otherwise send must not panic.
    settle(&mut nodes);
    assert_eq!(nodes[&1].raft.state, StateRole::Follower);
}
