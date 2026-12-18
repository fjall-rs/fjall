// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::Keyspace;
use lsm_tree::{UserKey, UserValue, ValueType};

/// The maximum length of a value (512 MiB)
///
/// NOTE: A write (single item or batch) is one WAL record, which is limited to 1 GiB.
pub const MAX_VALUE_LEN: usize = 512 * 1_024 * 1_024;

#[derive(Clone, PartialEq, Eq)]
pub struct Item {
    /// Keyspace
    pub keyspace: Keyspace,

    /// User-defined key - an arbitrary byte array
    ///
    /// Supports up to 65535 bytes
    pub key: UserKey,

    /// User-defined value - an arbitrary byte array
    ///
    /// Supports up to 512 MiB
    pub value: UserValue,

    /// Tombstone marker - if this is true, the value has been deleted
    pub value_type: ValueType,
}

impl std::fmt::Debug for Item {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}:{:?}:{} => {:?}",
            self.keyspace.id,
            self.key,
            match self.value_type {
                ValueType::Value => "V",
                ValueType::Tombstone => "T",
                ValueType::WeakTombstone => "W",
                ValueType::Indirection => "Vb",
            },
            self.value
        )
    }
}

impl Item {
    pub fn new(keyspace: Keyspace, key: UserKey, value: UserValue, value_type: ValueType) -> Self {
        assert!(!key.is_empty());

        assert!(
            u16::try_from(key.len()).is_ok(),
            "Keys can be up to 65535 bytes long"
        );
        assert!(
            value.len() <= MAX_VALUE_LEN,
            "Values can be up to 512 MiB long"
        );

        Self {
            keyspace,
            key,
            value,
            value_type,
        }
    }

    pub fn new_tombstone(keyspace: Keyspace, key: UserKey, is_weak: bool) -> Self {
        assert!(!key.is_empty());

        assert!(
            u16::try_from(key.len()).is_ok(),
            "Keys can be up to 65535 bytes long"
        );

        Self {
            keyspace,
            key,
            value: UserValue::default(),
            value_type: if is_weak {
                ValueType::WeakTombstone
            } else {
                ValueType::Tombstone
            },
        }
    }
}
