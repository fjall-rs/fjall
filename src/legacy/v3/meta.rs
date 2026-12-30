// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::{
    keyspace::KeyspaceKey,
    recovery::{KeyspaceInfo, MetaKeyspaceInfo},
    HashMap,
};
use byteorder::{ReadBytesExt, BE};
use lsm_tree::{AbstractTree, Guard, SeqNo};
use std::{path::Path, sync::Arc};

pub fn read_meta_keyspace(path: &Path) -> crate::Result<MetaKeyspaceInfo> {
    // Open the LSM-tree at keyspaces/0 (the meta keyspace in v3)
    //
    // Meta keyspace writes never ran through the journal,
    // so no need to look at the journal; we just need to read
    // the V3 tree "current" version (method provided by lsm-tree)
    let path = path.join("keyspaces").join("0");

    let tree_version = lsm_tree::legacy::v3::load_manifest(
        &path,
        // TODO: this should not really require cache & FD cache
        // because we are just reading the manifest data;
        // tables should be loaded in a separate step
        &Arc::new(lsm_tree::Cache::with_capacity_bytes(
            /* 1 MiB */ 1_024 * 1_024 * 1_024,
        )),
        // TODO: -----------v rename to descriptor_cache?
        &Arc::new(lsm_tree::DescriptorTable::new(5)),
        None,
    )?;

    let version_provider =
        Arc::new(lsm_tree::MemorySuperVersionSetProvider::with_initial_version(tree_version));

    let tree = lsm_tree::Config::new(path, version_provider).open()?;

    let mut result = MetaKeyspaceInfo::default();

    // Read all KVs, and put them into a list
    for g in tree.iter(SeqNo::MAX, None).rev() {
        let (k, v) = g.into_inner()?;
        let kstr = String::from_utf8_lossy(&k);

        if kstr.starts_with('n') {
            #[expect(clippy::indexing_slicing, reason = "we trust the key schema")]
            let mut k = &k[1..];

            let keyspace_id = k.read_u64::<BE>()?;

            let keyspace_name = std::str::from_utf8(&v).map_err(|_e| {
                log::error!("V3 keyspace name is not UTF-8");
                crate::Error::Unrecoverable
            })?;

            result
                .entry(keyspace_id)
                .and_modify(|entry| {
                    entry.id = keyspace_id;
                    entry.name = KeyspaceKey::new(keyspace_name);
                })
                .or_insert_with(|| KeyspaceInfo {
                    id: keyspace_id,
                    name: KeyspaceKey::new(keyspace_name),
                    config: HashMap::default(),
                });
        } else if kstr.starts_with('c') {
            #[expect(clippy::indexing_slicing, reason = "we trust the key schema")]
            let mut k = &k[1..];

            let keyspace_id = k.read_u64::<BE>()?;

            let config_name = std::str::from_utf8(k).map_err(|_e| {
                log::error!("config name is not UTF-8");
                crate::Error::Unrecoverable
            })?;

            if let Some(i) = result.get_mut(&keyspace_id) {
                i.config.insert(config_name.to_string(), v.to_vec());
            }
        } else {
            log::error!("Invalid V3 meta keyspace entry: {kstr:?} => {v:?}");
            return Err(crate::Error::Unrecoverable);
        }
    }

    Ok(result)
}
