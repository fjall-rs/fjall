// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::{
    config::{
        BlockSizePolicy, BloomConstructionPolicy, CompressionPolicy, FilterPolicy,
        FilterPolicyEntry, HashRatioPolicy, PartitioningPolicy, PinningPolicy,
        RestartIntervalPolicy,
    },
    keyspace::{config::DecodeConfig, InternalKeyspaceId},
};
use byteorder::ReadBytesExt;
use byteview::{ByteView, StrView};
use lsm_tree::{
    compaction::Factory as CompactionFilterFactory, CompressionType, KvSeparationOptions, UserValue,
};
use std::sync::Arc;

/// Options to configure a keyspace
#[expect(clippy::module_name_repetitions)]
#[derive(Clone)]
pub struct CreateOptions {
    /// Number of levels of the LSM tree (depth of tree).
    pub(crate) level_count: u8,

    /// Maximum size of this keyspace's memtable - can be changed during runtime
    pub(crate) max_memtable_size: u64,

    /// Data block hash ratio
    #[doc(hidden)]
    pub data_block_hash_ratio_policy: HashRatioPolicy,

    /// Block size of data blocks.
    #[doc(hidden)]
    pub data_block_size_policy: BlockSizePolicy,

    #[doc(hidden)]
    pub data_block_restart_interval_policy: RestartIntervalPolicy,

    #[doc(hidden)]
    pub index_block_restart_interval_policy: RestartIntervalPolicy,

    #[doc(hidden)]
    pub index_block_pinning_policy: PinningPolicy,

    #[doc(hidden)]
    pub filter_block_pinning_policy: PinningPolicy,

    #[doc(hidden)]
    pub filter_block_partitioning_policy: PartitioningPolicy,

    #[doc(hidden)]
    pub index_block_partitioning_policy: PartitioningPolicy,

    /// If `true`, the last level will not build filters, reducing the filter size of a database
    /// by ~90% typically.
    #[doc(hidden)]
    pub expect_point_read_hits: bool,

    /// Filter construction policy.
    #[doc(hidden)]
    pub filter_policy: FilterPolicy,

    /// Compression to use for data blocks.
    #[doc(hidden)]
    pub data_block_compression_policy: CompressionPolicy,

    /// Compression to use for index blocks.
    #[doc(hidden)]
    pub index_block_compression_policy: CompressionPolicy,

    #[doc(hidden)]
    pub compaction_strategy: Arc<dyn lsm_tree::compaction::CompactionStrategy + Send + Sync>,

    #[doc(hidden)]
    pub kv_separation_opts: Option<KvSeparationOptions>,

    pub(crate) compaction_filter_factory: Option<Arc<dyn CompactionFilterFactory>>,
}

impl Default for CreateOptions {
    fn default() -> Self {
        Self {
            max_memtable_size: /* 64 MiB */ 64 * 1_024 * 1_024,

            data_block_hash_ratio_policy: HashRatioPolicy::all(0.0),

            data_block_size_policy: BlockSizePolicy::all(/* 4 KiB */ 4 * 1_024),

            data_block_restart_interval_policy:  RestartIntervalPolicy::new([10, 16]),
            index_block_restart_interval_policy:  RestartIntervalPolicy::all(1),

            index_block_pinning_policy: PinningPolicy::new([true, true, false]),
            filter_block_pinning_policy: PinningPolicy::new([true, false]),

            index_block_partitioning_policy: PartitioningPolicy::new([false, false, false, true]),
            filter_block_partitioning_policy: PartitioningPolicy::new([false, false, false, true]),

            expect_point_read_hits: false,

            filter_policy: FilterPolicy::new([
                FilterPolicyEntry::Bloom(BloomConstructionPolicy::FalsePositiveRate(0.0001)),
                FilterPolicyEntry::Bloom(BloomConstructionPolicy::BitsPerKey(10.0)),
            ]),

            level_count: lsm_tree::DEFAULT_LEVEL_COUNT,

            #[cfg(feature = "lz4_flex_1")]
            data_block_compression_policy: CompressionPolicy::new([CompressionType::None, CompressionType::None, CompressionType::Lz4]),

            #[cfg(not(feature = "lz4_flex_1"))]
            data_block_compression_policy: CompressionPolicy::new(&[CompressionType::None]),

            index_block_compression_policy: CompressionPolicy::all(CompressionType::None),

            compaction_strategy: Arc::new(
                crate::compaction::Leveled::default()
            ),

            kv_separation_opts: None,

            compaction_filter_factory: None,
        }
    }
}

/*
macro_rules! policy {
    ($keyspace_id:expr, $name:expr, $field:expr) => {{
        let key = encode_config_key($keyspace_id, $name);
        (key.into(), $field.encode())
    }};
}
 */

pub trait ConfigProvider {
    fn get_kv_for_config(&self, config_name: &str) -> crate::Result<Option<UserValue>>;
}

impl CreateOptions {
    /// Installs a compaction filter factory.
    pub(crate) fn with_compaction_filter_factory(
        mut self,
        factory: Arc<dyn CompactionFilterFactory + 'static>,
    ) -> Self {
        self.compaction_filter_factory = Some(factory);
        self
    }

    #[expect(clippy::expect_used, clippy::too_many_lines)]
    pub(crate) fn from_kvs(config_provider: &impl ConfigProvider) -> crate::Result<Self> {
        let blob = config_provider.get_kv_for_config("blob")?;

        let data_block_compression_policy = config_provider
            .get_kv_for_config("data_block_compression_policy")?
            .expect("should exist");
        let data_block_compression_policy =
            CompressionPolicy::decode(&data_block_compression_policy)?;

        let index_block_compression_policy = config_provider
            .get_kv_for_config("index_block_compression_policy")?
            .expect("should exist");
        let index_block_compression_policy =
            CompressionPolicy::decode(&index_block_compression_policy)?;

        let data_block_size_policy = config_provider
            .get_kv_for_config("data_block_size_policy")?
            .expect("should exist");
        let data_block_size_policy = BlockSizePolicy::decode(&data_block_size_policy)?;

        let filter_block_partitioning_policy = config_provider
            .get_kv_for_config("filter_block_partitioning_policy")?
            .expect("should exist");
        let filter_block_partitioning_policy =
            PinningPolicy::decode(&filter_block_partitioning_policy)?;

        let index_block_partitioning_policy = config_provider
            .get_kv_for_config("index_block_partitioning_policy")?
            .expect("should exist");
        let index_block_partitioning_policy =
            PinningPolicy::decode(&index_block_partitioning_policy)?;

        let filter_block_pinning_policy = config_provider
            .get_kv_for_config("filter_block_pinning_policy")?
            .expect("should exist");
        let filter_block_pinning_policy = PinningPolicy::decode(&filter_block_pinning_policy)?;

        let index_block_pinning_policy = config_provider
            .get_kv_for_config("index_block_pinning_policy")?
            .expect("should exist");
        let index_block_pinning_policy = PinningPolicy::decode(&index_block_pinning_policy)?;

        let data_block_restart_interval_policy = config_provider
            .get_kv_for_config("data_block_restart_interval_policy")?
            .expect("should exist");
        let data_block_restart_interval_policy =
            RestartIntervalPolicy::decode(&data_block_restart_interval_policy)?;

        let index_block_restart_interval_policy = config_provider
            .get_kv_for_config("index_block_restart_interval_policy")?
            .expect("should exist");
        let index_block_restart_interval_policy =
            RestartIntervalPolicy::decode(&index_block_restart_interval_policy)?;

        let data_block_hash_ratio_policy = config_provider
            .get_kv_for_config("data_block_hash_ratio_policy")?
            .expect("should exist");
        let data_block_hash_ratio_policy = HashRatioPolicy::decode(&data_block_hash_ratio_policy)?;

        let expect_point_read_hits = config_provider
            .get_kv_for_config("expect_point_read_hits")?
            .expect("should exist");
        let expect_point_read_hits = expect_point_read_hits == [1];

        let filter_policy = config_provider
            .get_kv_for_config("filter_policy")?
            .expect("should exist");
        let filter_policy = FilterPolicy::decode(&filter_policy)?;

        let blob_opts = blob.map(|_| {
            use byteorder::LE;
            use lsm_tree::coding::Decode;

            let blob_age_cutoff = config_provider
                .get_kv_for_config("blob_age_cutoff")?
                .expect("blob_age_cutoff should be defined");
            let blob_age_cutoff = (&mut &blob_age_cutoff[..]).read_f32::<LE>()?;

            let blob_compression = config_provider
                .get_kv_for_config("blob_compression")?
                .expect("blob_compression should be defined");
            let blob_compression = CompressionType::decode_from(&mut &blob_compression[..])?;

            let file_target_size = config_provider
                .get_kv_for_config("blob_file_target_size")?
                .expect("blob_file_target_size should be defined");
            let file_target_size = (&mut &file_target_size[..]).read_u64::<LE>()?;

            let separation_threshold = config_provider
                .get_kv_for_config("blob_separation_threshold")?
                .expect("blob_separation_threshold should be defined");
            let separation_threshold = (&mut &separation_threshold[..]).read_u32::<LE>()?;

            let staleness_threshold = config_provider
                .get_kv_for_config("blob_staleness_threshold")?
                .expect("blob_staleness_threshold should be defined");
            let staleness_threshold = (&mut &staleness_threshold[..]).read_f32::<LE>()?;

            Ok::<_, crate::Error>(
                KvSeparationOptions::default()
                    .compression(blob_compression)
                    .file_target_size(file_target_size)
                    .separation_threshold(separation_threshold)
                    .staleness_threshold(staleness_threshold)
                    .age_cutoff(blob_age_cutoff),
            )
        });

        let compaction_strategy_name = config_provider
            .get_kv_for_config("compaction_strategy")?
            .expect("compaction_strategy should be defined");

        let compaction_strategy_name = std::str::from_utf8(&compaction_strategy_name)
            .expect("compaction_strategy should be UTF-8");

        let compaction_strategy = match compaction_strategy_name {
            lsm_tree::compaction::LEVELED_COMPACTION_NAME => {
                use byteorder::LE;

                let l0_threshold = config_provider
                    .get_kv_for_config("leveled_l0_threshold")?
                    .expect("leveled_l0_threshold should be defined");
                let l0_threshold = (&mut &l0_threshold[..]).read_u8()?;

                let target_size = config_provider
                    .get_kv_for_config("leveled_target_size")?
                    .expect("leveled_target_size should be defined");
                let target_size = (&mut &target_size[..]).read_u64::<LE>()?;

                let level_ratio_policy_bytes = config_provider
                    .get_kv_for_config("leveled_level_ratio_policy")?
                    .expect("leveled_level_ratio_policy should be defined");
                let level_ratio_policy_bytes = &mut &level_ratio_policy_bytes[..];

                let level_ratio_policy_len = level_ratio_policy_bytes.read_u8()?;

                let mut ratios = vec![];

                for _ in 0..level_ratio_policy_len {
                    ratios.push(level_ratio_policy_bytes.read_f32::<LE>()?);
                }

                Arc::new(
                    crate::compaction::Leveled::default()
                        .with_l0_threshold(l0_threshold)
                        .with_table_target_size(target_size)
                        .with_level_ratio_policy(ratios),
                ) as Arc<dyn lsm_tree::compaction::CompactionStrategy + Send + Sync>
            }
            lsm_tree::compaction::FIFO_COMPACTION_NAME => {
                use byteorder::LE;

                let fifo_limit = config_provider
                    .get_kv_for_config("fifo_limit")?
                    .expect("fifo_limit should be defined");
                let fifo_limit = (&mut &fifo_limit[..]).read_u64::<LE>()?;

                let has_ttl = config_provider
                    .get_kv_for_config("fifo_ttl")?
                    .expect("fifo_ttl should be defined")
                    == [1];

                let mut fifo = crate::compaction::Fifo::new(fifo_limit);

                if has_ttl {
                    let fifo_ttl_seconds = config_provider
                        .get_kv_for_config("fifo_ttl_seconds")?
                        .expect("fifo_ttl_seconds should be defined");
                    let fifo_ttl_seconds = (&mut &fifo_ttl_seconds[..]).read_u64::<LE>()?;

                    fifo = fifo.with_ttl(fifo_ttl_seconds);
                }

                Arc::new(fifo)
            }
            name => {
                panic!("Invalid/unsupported compaction strategy: {name:?}");
            }
        };

        let max_memtable_size = config_provider
            .get_kv_for_config("max_memtable_size")?
            .expect("should exist");
        let max_memtable_size = (&mut &max_memtable_size[..]).read_u64::<byteorder::LE>()?;

        Ok(Self {
            data_block_hash_ratio_policy,

            filter_block_partitioning_policy,
            index_block_partitioning_policy,

            filter_block_pinning_policy,
            index_block_pinning_policy,

            data_block_compression_policy,
            index_block_compression_policy,

            data_block_size_policy,

            data_block_restart_interval_policy,
            index_block_restart_interval_policy,

            expect_point_read_hits,
            filter_policy,

            level_count: 7, // Levels are currently hard coded to 7

            max_memtable_size,

            compaction_strategy,

            kv_separation_opts: blob_opts.transpose()?,

            compaction_filter_factory: None,
        })
    }

    pub(crate) fn encode_kvs(&self, _keyspace_id: InternalKeyspaceId) -> Vec<(StrView, ByteView)> {
        use crate::keyspace::config::EncodeConfig;

        fn encode(name: &str, value: impl AsRef<[u8]>) -> (StrView, ByteView) {
            (name.into(), ByteView::new(value.as_ref()))
        }

        let mut kvs = vec![
            encode("compaction_strategy", self.compaction_strategy.get_name()),
            encode(
                "data_block_compression_policy",
                self.data_block_compression_policy.encode(),
            ),
            encode(
                "data_block_hash_ratio_policy",
                self.data_block_hash_ratio_policy.encode(),
            ),
            encode(
                "data_block_restart_interval_policy",
                self.data_block_restart_interval_policy.encode(),
            ),
            encode(
                "data_block_size_policy",
                self.data_block_size_policy.encode(),
            ),
            encode(
                "expect_point_read_hits",
                [u8::from(self.expect_point_read_hits)],
            ),
            encode(
                "filter_block_partitioning_policy",
                self.filter_block_partitioning_policy.encode(),
            ),
            encode(
                "filter_block_pinning_policy",
                self.filter_block_pinning_policy.encode(),
            ),
            encode("filter_policy", self.filter_policy.encode()),
            encode(
                "index_block_compression_policy",
                self.index_block_compression_policy.encode(),
            ),
            encode(
                "index_block_partitioning_policy",
                self.index_block_partitioning_policy.encode(),
            ),
            encode(
                "index_block_pinning_policy",
                self.index_block_pinning_policy.encode(),
            ),
            encode(
                "index_block_restart_interval_policy",
                self.index_block_restart_interval_policy.encode(),
            ),
            encode("level_count", [self.level_count]),
            encode("max_memtable_size", self.max_memtable_size.to_le_bytes()),
            encode("version", [0x4_u8]),
        ];

        match self.compaction_strategy.get_name() {
            "LeveledCompaction" | "FifoCompaction" => {
                kvs.extend(
                    self.compaction_strategy
                        .get_config()
                        .into_iter()
                        .map(|(k, v)| {
                            let Ok(k) = std::str::from_utf8(k.as_ref()) else {
                                unreachable!("compaction strategy should return UTF-8 key");
                            };
                            encode(k, v)
                        }),
                );
            }
            name => {
                panic!("Invalid/unsupported compaction strategy: {name:?}");
            }
        }

        if let Some(blob_opts) = &self.kv_separation_opts {
            kvs.extend([
                encode("blob", [1u8]),
                encode("blob_age_cutoff", blob_opts.age_cutoff.to_le_bytes()),
                encode("blob_compression", {
                    use lsm_tree::coding::Encode;
                    blob_opts.compression.encode_into_vec()
                }),
                encode(
                    "blob_file_target_size",
                    blob_opts.file_target_size.to_le_bytes(),
                ),
                encode(
                    "blob_separation_threshold",
                    blob_opts.separation_threshold.to_le_bytes(),
                ),
                encode(
                    "blob_staleness_threshold",
                    blob_opts.staleness_threshold.to_le_bytes(),
                ),
            ]);
        }

        kvs
    }

    /// Toggles key-value separation.
    #[must_use]
    pub fn with_kv_separation(mut self, opts: Option<KvSeparationOptions>) -> Self {
        self.kv_separation_opts = opts;
        self
    }

    /// Sets the restart interval inside data blocks.
    ///
    /// A higher restart interval saves space while increasing lookup times
    /// inside data blocks.
    ///
    /// Default = 16
    #[must_use]
    pub fn data_block_restart_interval_policy(mut self, policy: RestartIntervalPolicy) -> Self {
        self.data_block_restart_interval_policy = policy;
        self
    }

    // TODO: not supported yet in lsm-tree
    // /// Sets the restart interval inside index blocks.
    // ///
    // /// A higher restart interval saves space while increasing lookup times
    // /// inside index blocks.
    // ///
    // /// Default = 1
    // #[must_use]
    // #[doc(hidden)]
    // pub fn index_block_restart_interval_policy(mut self, policy: RestartIntervalPolicy) -> Self {
    //     self.index_block_restart_interval_policy = policy;
    //     self
    // }

    /// Sets the pinning policy for filter blocks.
    ///
    /// By default, L0 filter blocks are pinned.
    #[must_use]
    pub fn filter_block_pinning_policy(mut self, policy: PinningPolicy) -> Self {
        self.filter_block_pinning_policy = policy;
        self
    }

    /// Sets the pinning policy for index blocks.
    ///
    /// By default, L0 and L1 index blocks are pinned.
    #[must_use]
    pub fn index_block_pinning_policy(mut self, policy: PinningPolicy) -> Self {
        self.index_block_pinning_policy = policy;
        self
    }

    /// Sets the partitioning policy for filter blocks.
    #[must_use]
    pub fn filter_block_partitioning_policy(mut self, policy: PartitioningPolicy) -> Self {
        self.filter_block_partitioning_policy = policy;
        self
    }

    /// Sets the partitioning policy for index blocks.
    #[must_use]
    pub fn index_block_partitioning_policy(mut self, policy: PartitioningPolicy) -> Self {
        self.index_block_partitioning_policy = policy;
        self
    }

    /// Sets the hash ratio for the hash index in data blocks.
    ///
    /// The hash index speeds up point queries by using an embedded
    /// hash map in data blocks, but uses more space/memory.
    ///
    /// In-memory or heavily cached workloads benefit more from a higher hash ratio.
    ///
    /// If 0.0, the hash index is not constructed.
    #[must_use]
    #[doc(hidden)]
    pub fn data_block_hash_ratio_policy(mut self, policy: HashRatioPolicy) -> Self {
        self.data_block_hash_ratio_policy = policy;
        self
    }

    /// Sets the filter policy for data blocks.
    #[must_use]
    pub fn filter_policy(mut self, policy: FilterPolicy) -> Self {
        self.filter_policy = policy;
        self
    }

    /// If `true`, the last level will not build filters, reducing the filter size of a database
    /// by ~90% typically.
    ///
    /// **Enable this only if you know that point reads generally are expected to find a key-value pair.**
    #[must_use]
    pub fn expect_point_read_hits(mut self, b: bool) -> Self {
        self.expect_point_read_hits = b;
        self
    }

    /// Sets the compression policy for data blocks.
    #[must_use]
    pub fn data_block_compression_policy(mut self, policy: CompressionPolicy) -> Self {
        self.data_block_compression_policy = policy;
        self
    }

    /// Sets the compression policy for index blocks.
    #[must_use]
    pub fn index_block_compression_policy(mut self, policy: CompressionPolicy) -> Self {
        self.index_block_compression_policy = policy;
        self
    }

    /// Sets the compaction strategy.
    ///
    /// Default = Leveled
    #[must_use]
    pub fn compaction_strategy(
        mut self,
        compaction_strategy: Arc<dyn lsm_tree::compaction::CompactionStrategy + Send + Sync>,
    ) -> Self {
        self.compaction_strategy = compaction_strategy;
        self
    }

    /// Sets the maximum memtable size.
    ///
    /// Default = 64 MiB
    ///
    /// Recommended size 8 - 64 MiB, depending on how much memory
    /// is available.
    ///
    /// Conversely, if `max_memtable_size` is larger than 64 MiB,
    /// it may require increasing the database's `max_write_buffer_size`.
    #[must_use]
    pub fn max_memtable_size(mut self, bytes: u64) -> Self {
        self.max_memtable_size = bytes;
        self
    }

    /// Sets the block size.
    ///
    /// Once set for a keyspace, this property is not considered in the future.
    ///
    /// Default = 4 KiB
    ///
    /// For point read heavy workloads (get) a sensible default is
    /// somewhere between 4 - 8 KiB, depending on the average value size.
    ///
    /// For more space efficiency, block size between 16 - 64 KiB are sensible.
    ///
    /// # Panics
    ///
    /// Panics if the block size is smaller than 1 KiB or larger than 1 MiB.
    #[must_use]
    pub fn data_block_size_policy(mut self, policy: BlockSizePolicy) -> Self {
        self.data_block_size_policy = policy;
        self
    }
}

/// Read-only view of a keyspace's configuration
///
/// See [`crate::Keyspace::config`].
#[doc(hidden)]
#[derive(Clone, Copy)]
pub struct KeyspaceConfig<'a>(pub(crate) &'a CreateOptions);

impl<'a> KeyspaceConfig<'a> {
    /// Returns the key-value separation options, if key-value separation is enabled.
    #[must_use]
    pub fn kv_separation(&self) -> Option<&'a KvSeparationOptions> {
        self.0.kv_separation_opts.as_ref()
    }

    /// Returns the restart interval policy of data blocks.
    #[must_use]
    pub fn data_block_restart_interval_policy(&self) -> &'a RestartIntervalPolicy {
        &self.0.data_block_restart_interval_policy
    }

    /// Returns the pinning policy of filter blocks.
    #[must_use]
    pub fn filter_block_pinning_policy(&self) -> &'a PinningPolicy {
        &self.0.filter_block_pinning_policy
    }

    /// Returns the pinning policy of index blocks.
    #[must_use]
    pub fn index_block_pinning_policy(&self) -> &'a PinningPolicy {
        &self.0.index_block_pinning_policy
    }

    /// Returns the partitioning policy of filter blocks.
    #[must_use]
    pub fn filter_block_partitioning_policy(&self) -> &'a PartitioningPolicy {
        &self.0.filter_block_partitioning_policy
    }

    /// Returns the partitioning policy of index blocks.
    #[must_use]
    pub fn index_block_partitioning_policy(&self) -> &'a PartitioningPolicy {
        &self.0.index_block_partitioning_policy
    }

    /// Returns the hash ratio policy of the hash index in data blocks.
    #[must_use]
    pub fn data_block_hash_ratio_policy(&self) -> &'a HashRatioPolicy {
        &self.0.data_block_hash_ratio_policy
    }

    /// Returns the filter policy.
    #[must_use]
    pub fn filter_policy(&self) -> &'a FilterPolicy {
        &self.0.filter_policy
    }

    /// Returns whether point reads are expected to find an item,
    /// so the last level does not build filters.
    #[must_use]
    pub fn expect_point_read_hits(&self) -> bool {
        self.0.expect_point_read_hits
    }

    /// Returns the compression policy of data blocks.
    #[must_use]
    pub fn data_block_compression_policy(&self) -> &'a CompressionPolicy {
        &self.0.data_block_compression_policy
    }

    /// Returns the compression policy of index blocks.
    #[must_use]
    pub fn index_block_compression_policy(&self) -> &'a CompressionPolicy {
        &self.0.index_block_compression_policy
    }

    /// Returns the compaction strategy.
    #[must_use]
    pub fn compaction_strategy(
        &self,
    ) -> &'a Arc<dyn lsm_tree::compaction::CompactionStrategy + Send + Sync> {
        &self.0.compaction_strategy
    }

    /// Returns the maximum memtable size in bytes.
    #[must_use]
    pub fn max_memtable_size(&self) -> u64 {
        self.0.max_memtable_size
    }

    /// Returns the block size policy of data blocks.
    #[must_use]
    pub fn data_block_size_policy(&self) -> &'a BlockSizePolicy {
        &self.0.data_block_size_policy
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_log::test;

    /// Manifest snapshots re-encode the configuration from memory (`encode_kvs` of the options
    /// decoded with `from_kvs`), so the round-trip must be exact
    #[test]
    fn keyspace_opts_kvs_roundtrip() -> crate::Result<()> {
        let variants = [
            CreateOptions::default(),
            CreateOptions::default()
                .with_kv_separation(Some(KvSeparationOptions::default().separation_threshold(1))),
            CreateOptions::default().compaction_strategy(Arc::new(
                crate::compaction::Leveled::default().with_l0_threshold(2),
            )),
            CreateOptions::default()
                .compaction_strategy(Arc::new(crate::compaction::Fifo::new(1_000_000))),
            CreateOptions::default()
                .data_block_compression_policy(CompressionPolicy::disabled())
                .max_memtable_size(1_234),
        ];

        for (idx, opts) in variants.into_iter().enumerate() {
            let kvs = opts.encode_kvs(0);

            let info = crate::recovery::KeyspaceInfo {
                id: 0,
                name: "test".into(),
                config: kvs
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_vec()))
                    .collect(),
            };

            let decoded = CreateOptions::from_kvs(&&info)?;

            assert_eq!(kvs, decoded.encode_kvs(0), "variant #{idx}");
        }

        Ok(())
    }

    #[test]
    #[cfg(not(feature = "lz4_flex_1"))]
    fn keyspace_opts_compression_none() {
        let mut c = CreateOptions::default();
        assert_eq!(
            c.data_block_compression_policy,
            CompressionPolicy::disabled(),
        );
        assert_eq!(c.kv_separation_opts, None);

        c = c.with_kv_separation(Some(KvSeparationOptions::default()));
        assert_eq!(
            c.kv_separation_opts.as_ref().unwrap().compression,
            CompressionType::None,
        );

        c = c.data_block_compression_policy(CompressionPolicy::disabled());
        assert_eq!(
            c.data_block_compression_policy,
            CompressionPolicy::disabled(),
        );
        assert_eq!(
            c.kv_separation_opts.unwrap().compression,
            CompressionType::None,
        );
    }

    #[test]
    #[expect(clippy::unwrap_used)]
    #[cfg(feature = "lz4_flex_1")]
    fn keyspace_opts_compression_default() {
        use CompressionType::{Lz4, None as Uncompressed};

        let mut c = CreateOptions::default();
        assert_eq!(
            c.data_block_compression_policy,
            CompressionPolicy::new([Uncompressed, Uncompressed, Lz4]),
        );
        assert_eq!(c.kv_separation_opts, None);

        c = c.with_kv_separation(Some(KvSeparationOptions::default()));
        assert_eq!(c.kv_separation_opts.as_ref().unwrap().compression, Lz4);

        c = c.data_block_compression_policy(CompressionPolicy::disabled());
        assert_eq!(
            c.data_block_compression_policy,
            CompressionPolicy::disabled(),
        );
        assert_eq!(c.kv_separation_opts.as_ref().unwrap().compression, Lz4);
    }
}
