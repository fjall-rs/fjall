// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::{
    db::Keyspaces, keyspace::InternalKeyspaceId, Database, HashMap, Keyspace, WalRecoveryStats,
};
use byteorder::ReadBytesExt;
use lsm_tree::{coding::Decode, CompressionType, SeqNo, UserKey, UserValue, ValueType};
use std::io::Read;
use varint_rs::VarintReader;

#[derive(Debug)]
struct DecodedItem {
    keyspace_id: InternalKeyspaceId,
    key: UserKey,
    value: UserValue,
    value_type: ValueType,
    seqno: SeqNo,
}

struct BatchIterator<'a, R: Read> {
    reader: &'a mut R,
    remaining: u64,
    batch_seqno: SeqNo,
}

impl<R: Read> Iterator for BatchIterator<'_, R> {
    type Item = crate::Result<DecodedItem>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }

        self.remaining -= 1;
        Some(decode_item(self.reader, self.batch_seqno))
    }
}

enum DecodedRecord<'a, R: Read> {
    Single(DecodedItem),
    Full(BatchIterator<'a, R>),
}

fn decode_item<R: Read>(reader: &mut R, batch_seqno: SeqNo) -> crate::Result<DecodedItem> {
    let keyspace_id = reader.read_u64_varint()?;

    let value_type = {
        let tag = reader.read_u8()?;

        match ValueType::try_from(tag) {
            // NOTE: Indirections only exist inside tables, they are never written to the WAL
            Ok(ValueType::Indirection) | Err(()) => {
                return Err(crate::Error::InvalidTag(("ValueType", tag)));
            }
            Ok(value_type) => value_type,
        }
    };

    let key_len = usize::from(reader.read_u16_varint()?);
    let key = UserKey::from_reader(reader, key_len)?;

    let value_len = reader.read_u32_varint()? as usize;

    let value = if value_len > 0 {
        let compression = CompressionType::decode_from(reader)?;

        match compression {
            CompressionType::None => UserValue::from_reader(reader, value_len)?,

            #[cfg(feature = "lz4_flex_1")]
            CompressionType::Lz4 => {
                let compressed_value_len = reader.read_u32_varint()? as usize;

                let compressed_value = UserValue::from_reader(reader, compressed_value_len)?;

                #[expect(unsafe_code)]
                let mut uncompressed_value = unsafe { UserValue::builder_unzeroed(value_len) };

                let uncompressed_len =
                    lz4_flex::block::decompress_into(&compressed_value, &mut uncompressed_value)
                        .map_err(|e| {
                            log::error!("LZ4 decompression failed: {e}");
                            crate::Error::Decompress(CompressionType::Lz4)
                        })?;

                if uncompressed_len != uncompressed_value.len() {
                    log::error!("Decompressed size does not match expected value size");
                    return Err(crate::Error::Decompress(CompressionType::Lz4));
                }

                UserValue::from(uncompressed_value.freeze())
            }
        }
    } else {
        UserValue::default()
    };

    Ok(DecodedItem {
        keyspace_id,
        key,
        value,
        value_type,
        seqno: batch_seqno,
    })
}

fn decode_wal_record<R: Read>(reader: &mut R) -> crate::Result<DecodedRecord<'_, R>> {
    let record_type = match reader.read_u8()? {
        value if value == super::RecordType::Single as u8 => super::RecordType::Single,
        value if value == super::RecordType::Full as u8 => super::RecordType::Full,
        value => return Err(crate::Error::InvalidTag(("WalRecordType", value))),
    };

    let batch_seqno = reader.read_u64_varint()?;

    match record_type {
        super::RecordType::Single => Ok(DecodedRecord::Single(decode_item(reader, batch_seqno)?)),
        super::RecordType::Full => {
            let remaining = reader.read_u64_varint()?;

            Ok(DecodedRecord::Full(BatchIterator {
                reader,
                remaining,
                batch_seqno,
            }))
        }
    }
}

pub type Watermarks = HashMap<hwal::FragmentId, HashMap<InternalKeyspaceId, SeqNo>>;

struct WalRecovery<'a> {
    /// NOTE: IDs that are not in here belong to deleted keyspaces
    keyspaces_by_id: &'a HashMap<InternalKeyspaceId, &'a Keyspace>,
    watermarks: Watermarks,

    /// Flush watermark of each keyspace, as recovered from the manifest.
    ///
    /// Every WAL item up to that seqno is already contained in the keyspace's
    /// tables (flush), or was removed on purpose (compaction, drop range, clear),
    /// so it must not be replayed.
    ///
    /// NOTE: This is not the version seqno, which is used for snapshots.
    ///
    /// See <https://github.com/fjall-rs/fjall/pull/332>
    flush_watermarks: HashMap<InternalKeyspaceId, Option<SeqNo>>,

    replayed_bytes: u64,
    replayed_count: usize,
}

impl<'a> WalRecovery<'a> {
    fn new(keyspaces_by_id: &'a HashMap<InternalKeyspaceId, &'a Keyspace>) -> Self {
        use crate::AbstractTree;

        let flush_watermarks = keyspaces_by_id
            .iter()
            .map(|(&id, ks)| (id, ks.tree.get_flush_watermark()))
            .collect();

        Self {
            keyspaces_by_id,
            watermarks: HashMap::default(),
            flush_watermarks,
            replayed_bytes: 0,
            replayed_count: 0,
        }
    }

    fn replay_item(&mut self, fragment_id: hwal::FragmentId, item: DecodedItem) {
        use crate::AbstractTree;

        if let Some(Some(flush_watermark)) = self.flush_watermarks.get(&item.keyspace_id) {
            if item.seqno <= *flush_watermark {
                return;
            }
        }

        // NOTE: Items of deleted keyspaces are skipped
        let Some(keyspace) = self.keyspaces_by_id.get(&item.keyspace_id) else {
            return;
        };

        let (item_size, _) = match item.value_type {
            ValueType::Value => keyspace.tree.insert(item.key, item.value, item.seqno),
            ValueType::Tombstone => keyspace.tree.remove(item.key, item.seqno),
            ValueType::WeakTombstone => keyspace.tree.remove_weak(item.key, item.seqno),
            ValueType::Indirection => unreachable!("rejected by decode_item"),
        };

        self.replayed_bytes += item_size;
        self.replayed_count += 1;

        self.watermarks
            .entry(fragment_id)
            .or_default()
            .entry(item.keyspace_id)
            .and_modify(|prev| *prev = (*prev).max(item.seqno))
            .or_insert(item.seqno);
    }

    fn into_watermarks(self) -> HashMap<hwal::FragmentId, HashMap<InternalKeyspaceId, SeqNo>> {
        self.watermarks
    }
}

/// Recovers the WAL and replays its records into the available keyspaces.
pub fn recover_wal(
    db: &Database,
    keyspaces: &Keyspaces,
    keyspaces_by_id: &HashMap<InternalKeyspaceId, &Keyspace>,
) -> crate::Result<Option<SeqNo>> {
    log::info!("Recovering WAL at {}", db.path().display());

    let start = std::time::Instant::now();

    let mut ledger = db.supervisor.ledger()?;

    let wal = &mut ledger.wal;

    let mut hwal_recovery = wal.inner.recover()?;
    let mut recovery = WalRecovery::new(keyspaces_by_id);

    // NOTE: `None` if the WAL has no items
    let mut highest_seqno: Option<SeqNo> = None;

    for record in hwal_recovery.by_ref() {
        let record = record?;

        let wal_fragment_id = record.fragment_id();
        let payload = record.payload();
        let mut reader = payload;

        match decode_wal_record(&mut reader)? {
            DecodedRecord::Single(item) => {
                highest_seqno = highest_seqno.max(Some(item.seqno));
                recovery.replay_item(wal_fragment_id, item);
            }
            DecodedRecord::Full(batch) => {
                highest_seqno = highest_seqno.max(Some(batch.batch_seqno));

                for item in batch {
                    recovery.replay_item(wal_fragment_id, item?);
                }
            }
        }

        if !reader.is_empty() {
            log::error!(
                "WAL record in fragment #{wal_fragment_id} has {} bytes left after decoding",
                reader.len(),
            );
            return Err(crate::Error::Unrecoverable);
        }
    }

    // NOTE: Replayed items now sit in memtables, so they count towards the write buffer
    db.supervisor
        .write_buffer_size
        .allocate(recovery.replayed_bytes);

    let replayed_count = recovery.replayed_count;

    let watermarks = recovery.into_watermarks();
    log::trace!("WAL watermarks: {watermarks:?}");

    // IMPORTANT: Finish recovery
    hwal_recovery.finish()?;

    // NOTE: The replayed items are in memtables now, so sealed fragments are kept until their
    // keyspaces are flushed; fragments that only contain flushed items are pruned right away
    wal.set_recovered_watermarks(watermarks);
    wal.prune(keyspaces)?;

    db.stats
        .wal_recovery
        .set(WalRecoveryStats {
            duration: start.elapsed(),
            replayed_count,
        })
        .ok();

    Ok(highest_seqno)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wal::encoder::Encoder;
    use test_log::test;

    #[test]
    fn wal_kv_coding_roundtrip() -> crate::Result<()> {
        let mut encoder = Encoder::default();
        encoder.encode_kv(0, b"hello", b"world", ValueType::Value)?;
        let encoded_bytes = encoder.to_vec();

        let decoded = decode_item(&mut encoded_bytes.as_slice(), 5)?;
        assert_eq!(b"hello", &*decoded.key);
        assert_eq!(b"world", &*decoded.value);
        assert_eq!(5, decoded.seqno);
        assert_eq!(0, decoded.keyspace_id);
        assert_eq!(ValueType::Value, decoded.value_type);

        Ok(())
    }

    #[test]
    fn wal_kv_decode_rejects_indirection() -> crate::Result<()> {
        let mut encoder = Encoder::default();
        encoder.encode_kv(0, b"hello", b"world", ValueType::Indirection)?;
        let encoded_bytes = encoder.to_vec();

        assert!(matches!(
            decode_item(&mut encoded_bytes.as_slice(), 5),
            Err(crate::Error::InvalidTag(("ValueType", 4))),
        ));

        Ok(())
    }

    #[test]
    #[cfg(feature = "lz4_flex_1")]
    fn wal_kv_coding_roundtrip_compressed_lz4() -> crate::Result<()> {
        use lsm_tree::CompressionType::Lz4;

        let mut encoder = Encoder::default().with_compression(Lz4, 0);
        encoder.encode_kv(0, b"hello", b"world", ValueType::Value)?;
        let encoded_bytes = encoder.to_vec();

        let decoded = decode_item(&mut encoded_bytes.as_slice(), 5)?;
        assert_eq!(b"hello", &*decoded.key);
        assert_eq!(b"world", &*decoded.value);
        assert_eq!(5, decoded.seqno);
        assert_eq!(0, decoded.keyspace_id);
        assert_eq!(ValueType::Value, decoded.value_type);

        Ok(())
    }
}
