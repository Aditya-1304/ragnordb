use super::*;

/// Inputs sampled together when publishing the reactor's read-only status.
///
/// Keeping owner references in one context makes the status boundary explicit
/// without copying tablet state or splitting its sampling cadence.
pub(super) struct ReactorStatusContext<'a, S = InMemoryMvcc> {
    pub(super) serving_leader: bool,
    pub(super) snapshot: (u64, u64),
    pub(super) snapshot_install_pending: bool,
    pub(super) pending_proposals: usize,
    pub(super) tablet: &'a TabletCommandApplier<S>,
    pub(super) last_state_diagnostics_sample_at: &'a mut Instant,
    pub(super) ownership: ReactorOwnership,
    pub(super) status: &'a RwLock<ReplicatedTabletStatus>,
}

pub(super) fn publish_status<W, LS, SS, S: MvccStorage>(
    ready_loop: &RaftReadyLoop<W, LS, SS>,
    context: ReactorStatusContext<'_, S>,
) where
    W: RaftWal,
    LS: LogStore<Vec<u8>>,
    SS: StableStore,
{
    let ReactorStatusContext {
        serving_leader,
        snapshot,
        snapshot_install_pending,
        pending_proposals,
        tablet,
        last_state_diagnostics_sample_at,
        ownership,
        status,
    } = context;
    let sampled_state_diagnostics = if crate::metrics::stage35_diagnostics_enabled()
        && last_state_diagnostics_sample_at.elapsed() >= Duration::from_secs(5)
    {
        *last_state_diagnostics_sample_at = Instant::now();
        Some((
            tablet.state_machine().state_diagnostics(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
                .min(u128::from(u64::MAX)) as u64,
        ))
    } else {
        None
    };
    let mut published = status
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    published.leader_replica_id = ready_loop
        .raft()
        .leader_id()
        .map(|replica_id| replica_id.get());
    published.role = Some((*ready_loop.raft().role()).into());
    published.current_election_timeout_ticks = ready_loop.raft().current_election_timeout();
    published.term = ready_loop.raft().hard_state().current_term;
    published.commit_index = ready_loop.raft().hard_state().commit;
    published.last_log_index = ready_loop.raft().last_log_index();
    published.serving_leader = serving_leader;
    published.snapshot_index = snapshot.0;
    published.tablet_epoch = tablet.state_machine().epoch();
    published.absorbed_index = tablet.state_machine().absorbed_index();
    published.snapshot_term = snapshot.1;
    if let Some(frontier) = ready_loop.applied_frontier() {
        published.applied_index = frontier.index;
        published.applied_term = frontier.term;
    } else {
        published.applied_index = 0;
        published.applied_term = 0;
    }
    published.uncommitted_bytes = ready_loop.raft().uncommitted_bytes();
    published.replica_inflight_bytes = ready_loop
        .raft()
        .conf_state()
        .replication_targets()
        .into_iter()
        .filter_map(|replica_id| {
            ready_loop
                .raft()
                .progress(replica_id)
                .map(|progress| (replica_id.get(), progress.inflight_bytes))
        })
        .collect();
    published.replication_inflight_bytes = published
        .replica_inflight_bytes
        .iter()
        .map(|(_, bytes)| *bytes)
        .sum();
    published.pending_proposals = pending_proposals;
    let apply_backlog = ready_loop.apply_backlog_status();
    published.apply_backlog_entries = apply_backlog.entries;
    published.apply_backlog_bytes = apply_backlog.bytes;
    published.apply_backlog_age_ms = apply_backlog.age_ms;
    published.apply_backlog_generations = apply_backlog.generations;
    let conf_state = ready_loop.raft().conf_state();
    published.conf_state_version = Some(conf_state.version);
    published.joining = ready_loop.raft().is_joining();
    published.voters = conf_state
        .voters
        .iter()
        .map(|replica_id| replica_id.get())
        .collect();
    published.learners = conf_state
        .learners
        .iter()
        .map(|replica_id| replica_id.get())
        .collect();
    published.outgoing_voters = conf_state
        .outgoing_voters
        .iter()
        .map(|replica_id| replica_id.get())
        .collect();
    published.replica_match_indices = ready_loop
        .raft()
        .replication_match_indices()
        .into_iter()
        .map(|(replica_id, index)| (replica_id.get(), index))
        .collect();
    if let Some((diagnostics, sampled_at_unix_nanos)) = sampled_state_diagnostics {
        record_tablet_state_diagnostics_metrics(
            ready_loop.persistence().log_view().identity(),
            &diagnostics,
            sampled_at_unix_nanos,
        );
        published.tablet_state_diagnostics = Some(diagnostics);
        published.state_diagnostics_sample_unix_nanos = Some(sampled_at_unix_nanos);
    }
    published.pending_conf_change_index = ready_loop.raft().pending_conf_change_index();
    published.last_conf_change = ready_loop.raft().last_applied_conf_change();
    published.last_removed_replica = ready_loop
        .raft()
        .last_removed_replica()
        .map(|(replica_id, index, term, version)| (replica_id.get(), index, term, version));
    published.snapshot_install_pending = snapshot_install_pending;
    published.reactor_id = ownership.reactor_id;
    published.owner_generation = ownership.generation;
    let local_replica = ready_loop.raft().id();
    published.replica_in_conf_state = ready_loop
        .raft()
        .durable_conf_state()
        .map(|conf_state| conf_state.contains(local_replica));
}

fn record_tablet_state_diagnostics_metrics(
    identity: RaftReplicaIdentity,
    diagnostics: &ragnordb_tablet::command::TabletStateDiagnostics,
    sampled_at_unix_nanos: u64,
) {
    let group_id = identity.raft_group_id.0.to_string();
    let replica_id = identity.replica_id.0.to_string();
    let mvcc = diagnostics.mvcc;
    macro_rules! set_state_gauge {
        ($name:literal, $value:expr) => {
            metrics::gauge!(
                $name,
                "raft_group_id" => group_id.clone(),
                "replica_id" => replica_id.clone()
            )
            .set($value as f64)
        };
    }

    set_state_gauge!("ragnordb_tablet_mvcc_default_keys", mvcc.default_keys);
    set_state_gauge!(
        "ragnordb_tablet_mvcc_default_versions",
        mvcc.default_versions
    );
    set_state_gauge!(
        "ragnordb_tablet_mvcc_default_chain_max",
        mvcc.default_version_chains.max_per_key
    );
    set_state_gauge!(
        "ragnordb_tablet_mvcc_default_chain_one_key_count",
        mvcc.default_version_chains.one
    );
    set_state_gauge!(
        "ragnordb_tablet_mvcc_default_chain_two_to_four_key_count",
        mvcc.default_version_chains.two_to_four
    );
    set_state_gauge!(
        "ragnordb_tablet_mvcc_default_chain_five_to_sixteen_key_count",
        mvcc.default_version_chains.five_to_sixteen
    );
    set_state_gauge!(
        "ragnordb_tablet_mvcc_default_chain_more_than_sixteen_key_count",
        mvcc.default_version_chains.more_than_sixteen
    );
    set_state_gauge!("ragnordb_tablet_mvcc_write_keys", mvcc.write_keys);
    set_state_gauge!("ragnordb_tablet_mvcc_write_records", mvcc.write_records);
    set_state_gauge!(
        "ragnordb_tablet_mvcc_write_chain_max",
        mvcc.write_record_chains.max_per_key
    );
    set_state_gauge!(
        "ragnordb_tablet_mvcc_write_chain_one_key_count",
        mvcc.write_record_chains.one
    );
    set_state_gauge!(
        "ragnordb_tablet_mvcc_write_chain_two_to_four_key_count",
        mvcc.write_record_chains.two_to_four
    );
    set_state_gauge!(
        "ragnordb_tablet_mvcc_write_chain_five_to_sixteen_key_count",
        mvcc.write_record_chains.five_to_sixteen
    );
    set_state_gauge!(
        "ragnordb_tablet_mvcc_write_chain_more_than_sixteen_key_count",
        mvcc.write_record_chains.more_than_sixteen
    );
    set_state_gauge!(
        "ragnordb_tablet_cached_legacy_outcomes",
        diagnostics.legacy_cached_outcomes
    );
    set_state_gauge!(
        "ragnordb_tablet_cached_logical_outcomes",
        diagnostics.logical_cached_outcomes
    );
    set_state_gauge!(
        "ragnordb_tablet_retry_floor_entries",
        diagnostics.retry_floor_entries
    );
    set_state_gauge!(
        "ragnordb_tablet_transaction_status_records",
        diagnostics.transaction_status_records
    );
    set_state_gauge!("ragnordb_tablet_mvcc_locks", mvcc.locks);
    metrics::gauge!(
        "ragnordb_tablet_state_diagnostics_sample_unix_seconds",
        "raft_group_id" => group_id,
        "replica_id" => replica_id
    )
    .set(sampled_at_unix_nanos as f64 / 1_000_000_000.0);
}
