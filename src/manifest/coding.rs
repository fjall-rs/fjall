// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::{keyspace::InternalKeyspaceId, manifest::DbEditRecord};
use byteorder::WriteBytesExt;
use lsm_tree::coding::Encode;
use varint_rs::VarintWriter;

/// Record marker: database-level edits (e.g. keyspaces being created or deleted)
pub const RECORD_DB_EDIT: u8 = 0;

/// Record marker: version edit of a single keyspace
///
/// NOTE: Not written anymore (only read), [`RECORD_KEYSPACE_VERSION_EDITS`] is used instead.
pub const RECORD_KEYSPACE_VERSION_EDIT: u8 = 1;

/// Record marker: version edits of multiple keyspaces, applied as a whole
pub const RECORD_KEYSPACE_VERSION_EDITS: u8 = 2;

pub fn encode_db_edit(version_edit: &[DbEditRecord]) -> crate::Result<Vec<u8>> {
    let mut buf = vec![];

    buf.write_u8(RECORD_DB_EDIT)?;
    buf.write_u32_varint(version_edit.len() as u32)?;

    for record in version_edit {
        record.encode_into(&mut buf)?;
    }

    Ok(buf)
}

/// Encodes the version edits of multiple keyspaces as one record,
/// so either all of them are applied, or none.
pub fn encode_keyspace_version_edits(
    version_edits: &[(InternalKeyspaceId, &lsm_tree::VersionEdit)],
) -> crate::Result<Vec<u8>> {
    let mut buf = vec![];
    buf.write_u8(RECORD_KEYSPACE_VERSION_EDITS)?;

    #[expect(
        clippy::cast_possible_truncation,
        reason = "there are less than 4 billion keyspaces"
    )]
    buf.write_u32_varint(version_edits.len() as u32)?;

    for (keyspace_id, version_edit) in version_edits {
        buf.write_u64_varint(*keyspace_id)?;
        version_edit.encode_into(&mut buf)?;
    }

    Ok(buf)
}
