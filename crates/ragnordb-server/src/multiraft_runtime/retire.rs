use super::*;

impl TabletLifecycleManager {
    /// Publish the second, metadata-owned half of a removal proof. This is
    /// intentionally separate from the Raft configuration proposal: a crash
    /// between the two commits simply causes this idempotent command to be
    /// proposed again after restart.
    pub(super) fn reconcile_retirement_records(
        &mut self,
        host: &mut MultiRaftHost<LocalWal>,
        metadata: &MetadataRuntimeHandle,
    ) -> Result<()> {
        let Some(metadata_control) = &self.metadata_control else {
            return Ok(());
        };
        let state = metadata.state_snapshot();
        for status in host.status().groups {
            let group_id = status.identity.raft_group_id;
            let Some((replica_id, removal_index, removal_term, removed_version)) =
                status.last_removed_replica
            else {
                continue;
            };
            let Some(placement) = state
                .tablet_for_raft_group(group_id)
                .and_then(|descriptor| state.desired_placement(descriptor.tablet_id))
            else {
                continue;
            };
            if state.is_replica_retired(group_id, replica_id)
                || placement
                    .replicas
                    .iter()
                    .any(|replica| replica.replica_id == replica_id)
                || !conf_state_excludes_replica(&status_conf_state(&status)?, replica_id)
                || !self
                    .pending_retirements
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .insert((group_id, replica_id))
            {
                continue;
            }
            let command = MetadataCommand::RecordReplicaRetirement {
                raft_group_id: group_id,
                replica_id,
                desired_configuration_epoch: placement.configuration_epoch,
                removed_conf_state_version: removed_version,
                removal_index,
                removal_term,
            };
            let metadata_control = metadata_control.clone();
            let pending = self.pending_retirements.clone();
            let _ = thread::Builder::new()
                .name("ragnordb-replica-retirement".to_string())
                .spawn(move || {
                    if let Err(error) =
                        metadata_control.propose_admin_command(command, Duration::from_secs(2))
                    {
                        tracing::debug!(%error, "replica retirement proposal will be retried");
                    }
                    thread::sleep(PROPOSAL_RETRY_INTERVAL);
                    pending
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .remove(&(group_id, replica_id));
                });
        }
        Ok(())
    }

    /// Reconcile local lifetimes whose removal has been durably authorized by
    /// metadata and by the recovered/current Raft ConfState.
    ///
    /// Desired-placement absence is deliberately insufficient: a stale
    /// placement can be observed before the corresponding committed
    /// membership removal. The terminal registry tombstone is published before
    /// route, runtime, snapshot, or retention cleanup so every crash point
    /// resumes from a permanent identity fence.
    pub(super) fn reconcile_retired(
        &mut self,
        host: &mut MultiRaftHost<LocalWal>,
        metadata: &MetadataState,
        active: bool,
    ) -> Result<()> {
        for record in self.registry.records()? {
            let key = record.key();
            let identity = RaftReplicaIdentity::new(key.raft_group_id, key.replica_id)
                .map_err(|source| Error::Configuration(source.to_string()))?;

            if !metadata.is_replica_retired(key.raft_group_id, key.replica_id) {
                if record.lifecycle == ReplicaLifecycle::Tombstoned {
                    return Err(Error::RecoveryFailed {
                        reason: format!(
                            "local tombstone for replica {} of group {} has no metadata retirement authority",
                            key.replica_id.0, key.raft_group_id.0
                        ),
                    });
                }
                continue;
            }

            if record.lifecycle != ReplicaLifecycle::Tombstoned {
                if let Some(bootstrap) = self.durable_bootstrap(identity)? {
                    let initial =
                        bootstrap
                            .to_core_conf_state()
                            .map_err(|source| Error::RecoveryFailed {
                                reason: source.to_string(),
                            })?;
                    self.registry.set_initial_configuration(
                        key,
                        InitialReplicaConfiguration::from_core(&initial)?,
                    )?;
                }
                self.registry.mark_destroying(key)?;
                // This write is the identity fence. It intentionally precedes
                // every cleanup operation below.
                self.registry.mark_tombstoned(key)?;
            }

            if active && !self.cleaned_retirements.contains(&identity) {
                // This helper also covers the restart case where cleanup had
                // already removed the in-memory reactor and WAL handle.
                self.ensure_tombstone_writer(host, identity, true)?;
                self.cleanup_retired_replica(record, identity)?;
                if self
                    .joins
                    .record(identity.raft_group_id, identity.replica_id)?
                    .is_some()
                {
                    self.joins.advance(
                        identity.raft_group_id,
                        identity.replica_id,
                        JoiningReplicaLifecycle::Retired,
                    )?;
                }
                self.cleaned_retirements.insert(identity);
            }
        }
        Ok(())
    }

    fn conf_state_proves_removed(&self, identity: RaftReplicaIdentity) -> bool {
        if let Some(runtime) = self.runtimes.get(&identity) {
            return runtime.handle().status().replica_in_conf_state == Some(false);
        }

        self.recovered
            .replica(identity)
            .and_then(|replica| replica.conf_state())
            .is_some_and(|conf_state| conf_state_excludes_replica(conf_state, identity.replica_id))
    }

    /// Remove in-process routes and local snapshot artifacts after the
    /// terminal tombstone has been durably published.
    fn cleanup_retired_replica(
        &mut self,
        record: LocalReplicaRecord,
        identity: RaftReplicaIdentity,
    ) -> Result<()> {
        let bootstrap = self.durable_bootstrap(identity)?;
        let owns_bootstrap = bootstrap.is_some();

        if let Some(bootstrap) = &bootstrap
            && self
                .registry
                .record(record.key())?
                .and_then(|record| record.initial_configuration)
                .is_none()
        {
            let initial =
                bootstrap
                    .to_core_conf_state()
                    .map_err(|source| Error::RecoveryFailed {
                        reason: source.to_string(),
                    })?;
            self.registry.set_initial_configuration(
                record.key(),
                InitialReplicaConfiguration::from_core(&initial)?,
            )?;
        }

        if let Some(bootstrap) = bootstrap {
            self.transport
                .unregister_group(&bootstrap)
                .map_err(|source| Error::RecoveryFailed {
                    reason: format!("unregister tablet Raft transport: {source}"),
                })?;
        }
        if let Some(join) = self
            .joins
            .record(identity.raft_group_id, identity.replica_id)?
        {
            self.transport
                .unregister_dynamic_route(
                    identity.raft_group_id,
                    identity.replica_id,
                    join.physical_node_id,
                )
                .map_err(|source| Error::RecoveryFailed {
                    reason: format!("unregister dynamic tablet Raft route: {source}"),
                })?;
        }
        self.snapshot_transport
            .unregister_group(identity.raft_group_id, identity.replica_id)
            .map_err(|source| Error::RecoveryFailed {
                reason: format!("unregister tablet snapshot route: {source}"),
            })?;

        // Detach the host proxy before dropping the runtime so no scheduler
        // turn can race with reactor shutdown.
        drop(self.runtimes.remove(&identity));
        if !self
            .runtimes
            .keys()
            .any(|live| live.raft_group_id == identity.raft_group_id)
        {
            self.tablet_handles
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .remove(&identity.raft_group_id);
        }

        if let Some(mut writer) = self.writers.remove(&identity) {
            writer
                .prune_before(self.wal.durable_lsn())
                .map_err(|reason| Error::RecoveryFailed {
                    reason: format!("release tombstoned replica WAL retention: {reason}"),
                })?;
            writer
                .release_retention()
                .map_err(|reason| Error::RecoveryFailed {
                    reason: format!("remove tombstoned replica WAL retention: {reason}"),
                })?;
        }

        if let Some(store) = self.memtable_budget.table_store() {
            store.remove(record.raft_group_id, record.replica_id)?;
        }
        self.snapshot_store
            .remove_replica_state(record.raft_group_id, record.replica_id, record.tablet_id)
            .map_err(|source| Error::RecoveryFailed {
                reason: format!("remove tombstoned tablet snapshots: {source}"),
            })?;

        if owns_bootstrap {
            self.bootstraps.remove(&identity.raft_group_id);
            self.bootstrap_store
                .remove_durable_bootstrap(identity.raft_group_id)
                .map_err(|source| Error::RecoveryFailed {
                    reason: format!("remove tombstoned tablet bootstrap: {source}"),
                })?;
        }
        Ok(())
    }

    fn durable_bootstrap(
        &self,
        identity: RaftReplicaIdentity,
    ) -> Result<Option<RaftGroupBootstrap>> {
        let bootstrap = load_durable_group_bootstrap(&self.bootstrap_store, identity.raft_group_id)
            .map_err(|source| Error::RecoveryFailed {
                reason: source.to_string(),
            })?;
        Ok(bootstrap.filter(|bootstrap| {
            bootstrap.replica_on_node(self.config.node_id) == Some(identity.replica_id)
        }))
    }

    fn ensure_tombstone_writer(
        &mut self,
        host: &mut MultiRaftHost<LocalWal>,
        identity: RaftReplicaIdentity,
        active: bool,
    ) -> Result<()> {
        if let std::collections::btree_map::Entry::Vacant(entry) = self.writers.entry(identity) {
            let writer = if active {
                host.issue_group_writer_after_activation(identity)
                    .map_err(host_error)?
            } else {
                host.issue_group_writer(identity).map_err(host_error)?
            };
            entry.insert(writer);
        }
        if active {
            host.tombstone_group(identity).map_err(host_error)?;
        } else {
            host.register_tombstoned_identity(identity)
                .map_err(host_error)?;
        }
        Ok(())
    }

    /// Account tombstoned registry records that have no corresponding WAL
    /// records after an earlier cleanup. They still need a live admission
    /// fence and an identity-bound retention entry before activation.
    pub(super) fn register_local_tombstones(
        &mut self,
        host: &mut MultiRaftHost<LocalWal>,
        metadata: &MetadataRuntimeHandle,
    ) -> Result<()> {
        let state = metadata.state_snapshot();
        for record in self.registry.records()? {
            if record.lifecycle != ReplicaLifecycle::Tombstoned {
                continue;
            }
            if !state.is_replica_retired(record.raft_group_id, record.replica_id) {
                return Err(Error::RecoveryFailed {
                    reason: format!(
                        "local tombstone for replica {} of group {} has no metadata retirement authority",
                        record.replica_id.0, record.raft_group_id.0
                    ),
                });
            }
            let identity = RaftReplicaIdentity::new(record.raft_group_id, record.replica_id)
                .map_err(|source| Error::Configuration(source.to_string()))?;
            self.ensure_tombstone_writer(host, identity, false)?;
        }
        Ok(())
    }

    /// Reject recovered lifetimes that cannot be explained by the committed
    /// metadata placement, an explicitly supported legacy group, or a durable
    /// retirement/tombstone record. Retired identities are registered as
    /// tombstones before activation so stale traffic is fenced during startup.
    pub(super) fn register_unmaterialized_recovered(
        &mut self,
        host: &mut MultiRaftHost<LocalWal>,
        metadata: &MetadataRuntimeHandle,
        metadata_identity: RaftReplicaIdentity,
        legacy_identity: RaftReplicaIdentity,
    ) -> Result<()> {
        let metadata_state = metadata.state_snapshot();
        let materialized = self
            .runtimes
            .keys()
            .copied()
            .collect::<std::collections::BTreeSet<_>>();
        let recovered_identities = self
            .recovered
            .replicas()
            .map(|(identity, _)| *identity)
            .collect::<Vec<_>>();
        for identity in recovered_identities {
            if identity == metadata_identity
                || identity == legacy_identity
                || materialized.contains(&identity)
            {
                continue;
            }

            let key = LocalReplicaKey {
                raft_group_id: identity.raft_group_id,
                replica_id: identity.replica_id,
            };
            if self.registry.record(key)?.is_some()
                && !metadata_state.is_replica_retired(key.raft_group_id, key.replica_id)
                && (self.conf_state_proves_removed(identity)
                    || self
                        .joins
                        .record(identity.raft_group_id, identity.replica_id)?
                        .is_some_and(|join| join.lifecycle == JoiningReplicaLifecycle::Removed))
            {
                // Removal may already be committed locally while the
                // metadata retirement command is still outstanding. Keep the
                // durable recovery image until another active metadata
                // replica publishes that exact proof.
                self.ensure_tombstone_writer(host, identity, false)?;
                continue;
            }
            if let Some(record) = self.registry.record(key)?
                && matches!(
                    record.lifecycle,
                    ReplicaLifecycle::Active
                        | ReplicaLifecycle::Destroying
                        | ReplicaLifecycle::Tombstoned
                )
                && metadata_state.is_replica_retired(key.raft_group_id, key.replica_id)
            {
                if record.lifecycle != ReplicaLifecycle::Tombstoned {
                    self.registry.mark_destroying(key)?;
                    self.registry.mark_tombstoned(key)?;
                }
                self.ensure_tombstone_writer(host, identity, false)?;
                continue;
            }

            return Err(Error::RecoveryFailed {
                reason: format!(
                    "recovered local replica {:?} has no committed metadata placement",
                    identity
                ),
            });
        }
        Ok(())
    }
}
