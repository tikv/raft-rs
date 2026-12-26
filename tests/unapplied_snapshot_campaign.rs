//! A follower that persisted a snapshot through `advance_append` but has not applied it
//! yet must still campaign. `hup` scans committed, unapplied entries for a conf change
//! starting at `applied + 1`; a persisted snapshot has compacted those entries away, so
//! the scan used to ask the store for compacted entries and abort. The scan now starts at
//! `max(applied + 1, first_index)`, since the snapshot's configuration is already in effect.

use raft::eraftpb::{ConfState, Message, MessageType, Snapshot};
use raft::storage::MemStorage;
use raft::{Config, RawNode, StateRole};

fn logger() -> slog::Logger {
    slog::Logger::root(slog::Discard, slog::o!())
}

/// Node 1 of voters {1, 2} receives a snapshot at index 5 from leader 2. The host persists
/// the Ready (snapshot and hard state) and reports it with `advance_append`, planning to
/// apply it later: `applied` stays 0 while `committed` is 5.
fn follower_with_persisted_unapplied_snapshot() -> RawNode<MemStorage> {
    let storage = MemStorage::new_with_conf_state(ConfState {
        voters: vec![1, 2],
        ..Default::default()
    });
    let cfg = Config::new(1);
    let mut node = RawNode::new(&cfg, storage, &logger()).unwrap();

    let mut snap = Snapshot::default();
    snap.mut_metadata().index = 5;
    snap.mut_metadata().term = 1;
    snap.mut_metadata().mut_conf_state().voters = vec![1, 2];
    let mut m = Message::default();
    m.set_msg_type(MessageType::MsgSnapshot);
    m.from = 2;
    m.to = 1;
    m.term = 1;
    m.set_snapshot(snap);
    node.step(m).unwrap();

    let rd = node.ready();
    assert!(!rd.snapshot().is_empty(), "the Ready carries the snapshot");
    node.mut_store()
        .wl()
        .apply_snapshot(rd.snapshot().clone())
        .unwrap();
    if !rd.entries().is_empty() {
        node.mut_store().wl().append(rd.entries()).unwrap();
    }
    if let Some(hs) = rd.hs() {
        node.mut_store().wl().set_hardstate(hs.clone());
    }
    let _light = node.advance_append(rd);
    assert_eq!(node.raft.raft_log.applied, 0, "not applied yet");
    assert_eq!(node.raft.raft_log.committed, 5);
    node
}

#[test]
fn election_timeout_after_persisted_unapplied_snapshot_campaigns() {
    let mut node = follower_with_persisted_unapplied_snapshot();
    // The leader goes quiet and the election timer fires before `advance_apply`.
    for _ in 0..100 {
        node.tick();
    }
    assert_eq!(
        node.raft.state,
        StateRole::Candidate,
        "the node campaigns instead of aborting on compacted entries"
    );
}

#[test]
fn campaign_after_persisted_unapplied_snapshot_campaigns() {
    let mut node = follower_with_persisted_unapplied_snapshot();
    node.campaign().unwrap();
    assert_eq!(node.raft.state, StateRole::Candidate);
}
