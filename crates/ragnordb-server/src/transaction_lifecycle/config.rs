use super::*;

/// Runtime limits for distributed transaction tracking, cleanup, and MVCC
/// history protection. Each environment variable has a conservative default;
/// all work-related values are validated before listeners are opened.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransactionRuntimeConfig {
    pub footprint: TransactionFootprintPolicy,
    pub max_active_transactions: usize,
    pub status_lease_ms: u64,
    pub heartbeat_interval: Duration,
    pub heartbeat_batch_size: usize,
    pub heartbeat_concurrency: usize,
    pub cleaner_interval: Duration,
    pub cleaner_policy: IntentCleanerPolicy,
    pub gc_sweep_interval: Duration,
    pub gc_protection_idle_grace: Duration,
    pub gc_protection_lease_ms: u64,
    /// Maximum permitted pairwise wall-clock difference between cluster nodes.
    /// GC lease expiry is delayed by this amount to prevent a fast proposer
    /// from expiring a lease still considered live by its owner.
    pub max_clock_skew_ms: u64,
    pub metadata_timeout: Duration,
}

impl TransactionRuntimeConfig {
    pub fn from_environment(statement_timeout_ms: u64) -> Result<Self> {
        let defaults = TransactionFootprintPolicy::default();
        let footprint = TransactionFootprintPolicy {
            max_age_ms: env_value("RAGNORDB_TXN_MAX_AGE_MS", defaults.max_age_ms)?,
            max_write_bytes: env_value("RAGNORDB_TXN_MAX_WRITE_BYTES", defaults.max_write_bytes)?,
            max_write_keys: env_value("RAGNORDB_TXN_MAX_WRITE_KEYS", defaults.max_write_keys)?,
            max_read_spans: env_value("RAGNORDB_TXN_MAX_READ_SPANS", defaults.max_read_spans)?,
            max_participant_tablets: env_value(
                "RAGNORDB_TXN_MAX_PARTICIPANT_TABLETS",
                defaults.max_participant_tablets,
            )?,
            max_intent_accounting_bytes: env_value(
                "RAGNORDB_TXN_MAX_INTENT_ACCOUNTING_BYTES",
                defaults.max_intent_accounting_bytes,
            )?,
            max_participant_command_bytes: env_value(
                "RAGNORDB_TXN_MAX_PARTICIPANT_COMMAND_BYTES",
                defaults.max_participant_command_bytes,
            )?,
        };
        footprint.validate()?;

        let status_lease_ms = env_value("RAGNORDB_TXN_STATUS_LEASE_MS", 300_000_u64)?;
        let heartbeat_interval_ms = env_value("RAGNORDB_TXN_HEARTBEAT_INTERVAL_MS", 1_000_u64)?;
        let heartbeat_batch_size = env_value("RAGNORDB_TXN_HEARTBEAT_BATCH_SIZE", 128_usize)?;
        let heartbeat_concurrency = env_value("RAGNORDB_TXN_HEARTBEAT_CONCURRENCY", 64_usize)?;
        let max_active_transactions = env_value("RAGNORDB_TXN_MAX_ACTIVE", 1_024_usize)?;
        let rpc_timeout = Duration::from_millis(HEARTBEAT_RPC_TIMEOUT_MS);
        let cleaner_timeout_ms = env_value("RAGNORDB_TXN_BACKGROUND_RPC_TIMEOUT_MS", 2_000_u64)?;
        let cleaner_policy = IntentCleanerPolicy {
            page_size: env_value("RAGNORDB_TXN_CLEANER_PAGE_SIZE", 64_u32)?,
            max_pages_per_tablet: env_value("RAGNORDB_TXN_CLEANER_PAGES_PER_TABLET", 2_usize)?,
            max_tablets_per_pass: env_value("RAGNORDB_TXN_CLEANER_TABLETS_PER_PASS", 16_usize)?,
            max_bytes_per_page: env_value(
                "RAGNORDB_TXN_CLEANER_MAX_BYTES_PER_PAGE",
                1_048_576_u32,
            )?,
            timeout: Duration::from_millis(cleaner_timeout_ms),
            heartbeat_silence: Duration::from_millis(
                heartbeat_interval_ms.saturating_mul(
                    2 * max_active_transactions
                        .div_ceil(heartbeat_batch_size.max(1))
                        .max(4) as u64,
                ),
            ),
            observation_retention: Duration::from_millis(status_lease_ms),
        }
        .validate()?;
        let gc_sweep_interval =
            Duration::from_millis(env_value("RAGNORDB_TXN_GC_SWEEP_INTERVAL_MS", 5_000_u64)?);
        let gc_protection_idle_grace = Duration::from_millis(env_value(
            "RAGNORDB_TXN_GC_PROTECTION_IDLE_GRACE_MS",
            5_000_u64,
        )?);
        let max_clock_skew_ms = env_value("RAGNORDB_TXN_MAX_CLOCK_SKEW_MS", 30_000_u64)?;
        let gc_protection_lease_ms = env_value(
            "RAGNORDB_TXN_GC_PROTECTION_LEASE_MS",
            footprint
                .max_age_ms
                .saturating_add(status_lease_ms)
                .saturating_add(statement_timeout_ms.saturating_mul(2))
                .saturating_add(max_clock_skew_ms),
        )?;
        let config = Self {
            footprint,
            max_active_transactions,
            status_lease_ms,
            heartbeat_interval: Duration::from_millis(heartbeat_interval_ms),
            heartbeat_batch_size,
            heartbeat_concurrency,
            cleaner_interval: Duration::from_millis(env_value(
                "RAGNORDB_TXN_CLEANER_INTERVAL_MS",
                1_000_u64,
            )?),
            cleaner_policy,
            gc_sweep_interval,
            gc_protection_idle_grace,
            gc_protection_lease_ms,
            max_clock_skew_ms,
            metadata_timeout: Duration::from_millis(env_value(
                "RAGNORDB_TXN_METADATA_TIMEOUT_MS",
                5_000_u64,
            )?),
        };
        config.validate(statement_timeout_ms, rpc_timeout)?;
        Ok(config)
    }

    pub(super) fn validate(
        self,
        statement_timeout_ms: u64,
        heartbeat_rpc_timeout: Duration,
    ) -> Result<()> {
        if self.max_active_transactions == 0
            || self.max_active_transactions > MAX_LIFECYCLE_ENTRIES
            || self.status_lease_ms == 0
            || self.heartbeat_interval.is_zero()
            || self.heartbeat_batch_size == 0
            || self.heartbeat_batch_size > 256
            || self.heartbeat_concurrency == 0
            || self.heartbeat_concurrency > 64
            || self.heartbeat_concurrency > self.heartbeat_batch_size
            || self.cleaner_interval.is_zero()
            || self.gc_sweep_interval.is_zero()
            || self.gc_protection_idle_grace.is_zero()
            || self.max_clock_skew_ms == 0
            || self.gc_protection_idle_grace.as_millis() >= self.gc_protection_lease_ms as u128
            || self
                .gc_sweep_interval
                .as_millis()
                .saturating_add(self.metadata_timeout.as_millis())
                .saturating_add(u128::from(self.max_clock_skew_ms))
                >= u128::from(self.gc_protection_lease_ms / 2)
            || self.gc_protection_lease_ms
                < self
                    .footprint
                    .max_age_ms
                    .saturating_add(self.status_lease_ms)
                    .saturating_add(statement_timeout_ms)
                    .saturating_add(self.max_clock_skew_ms)
            || self.metadata_timeout.is_zero()
            || self.heartbeat_interval.as_millis() >= self.status_lease_ms as u128
        {
            return Err(Error::Configuration(
                "transaction runtime bounds and lease timings are inconsistent".to_string(),
            ));
        }

        // Every registry entry must receive one attempt before its status lease
        // expires, even when each bounded RPC reaches its timeout. One candidate
        // performs a status read and at most one replicated heartbeat proposal.
        let candidates_per_round = self.heartbeat_batch_size as u128;
        let round_count = self
            .max_active_transactions
            .div_ceil(self.heartbeat_batch_size) as u128;
        let concurrent_waves = self
            .heartbeat_batch_size
            .div_ceil(self.heartbeat_concurrency) as u128;
        let rpc_timeout_ms = heartbeat_rpc_timeout.as_millis();
        let round_work_ms = concurrent_waves
            .saturating_mul(
                rpc_timeout_ms
                    .saturating_mul(2)
                    .saturating_add(self.metadata_timeout.as_millis()),
            )
            .saturating_add(self.heartbeat_interval.as_millis());
        let full_rotation_ms = round_count.saturating_mul(round_work_ms);
        if full_rotation_ms >= self.status_lease_ms as u128 || candidates_per_round == 0 {
            return Err(Error::Configuration(
                "transaction status lease is too short for the configured bounded heartbeat rotation"
                    .to_string(),
            ));
        }
        Ok(())
    }
}

fn env_value<T>(name: &'static str, default: T) -> Result<T>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    let Ok(value) = env::var(name) else {
        return Ok(default);
    };
    value.parse().map_err(|error| {
        Error::Configuration(format!("{name} must contain a valid value: {error}"))
    })
}
