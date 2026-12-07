// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

#[cfg(test)]
mod tests {
    use raft::eraftpb::{Entry, EntryType, HardState};

    // Prost 0.14 derives `Copy` for messages with only scalar fields.
    fn assert_copy<T: Copy>() {}

    #[test]
    fn raft_proto_uses_prost_0_14_code() {
        assert_copy::<HardState>();

        let mut entry = Entry::default();
        entry.set_entry_type(EntryType::EntryConfChangeV2);
        assert_eq!(entry.get_entry_type(), EntryType::EntryConfChangeV2);
    }
}
