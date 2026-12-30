use super::*;

impl<W> MultiRaftHost<W>
where
    W: RaftWal + Send + 'static,
{
    pub fn register_new_group(
        &mut self,
        group: Box<dyn HostedRaftGroup>,
    ) -> Result<(), MultiRaftHostError> {
        self.register_group(group, false)
    }

    pub fn register_recovered_group(
        &mut self,
        group: Box<dyn HostedRaftGroup>,
    ) -> Result<(), MultiRaftHostError> {
        self.register_group(group, true)
    }

    /// Records a recovered replica lifetime which must remain in shared-WAL
    /// retention accounting but has no active runtime after membership
    /// reconstruction (for example, a removed predecessor replica).
    ///
    /// The caller must still have registered this identity with
    /// `NodeRaftWal::group_writer_for` before activation. Keeping retired
    /// identities separate from the active group map avoids conflating a
    /// Raft-group ID with a replica lifetime.
    pub fn register_inactive_recovered_identity(
        &mut self,
        identity: RaftReplicaIdentity,
    ) -> Result<(), MultiRaftHostError> {
        self.ensure_registering()?;
        self.ensure_shared_wal_healthy()?;
        if !self.issued_writers.contains(&identity) {
            return Err(MultiRaftHostError::WalWriterNotIssued(identity));
        }
        if self.pending_recovered.remove(&identity) {
            Ok(())
        } else {
            Err(MultiRaftHostError::UnexpectedRecovered(identity))
        }
    }

    /// Register a durable tombstone discovered during startup recovery.
    ///
    /// The identity-bound writer must be issued first so the shared-WAL
    /// retention registry accounts for the lifetime until cleanup advances its
    /// floor. The operation is idempotent and consumes a matching recovered
    /// identity when one was present in the scan.
    pub fn register_tombstoned_identity(
        &mut self,
        identity: RaftReplicaIdentity,
    ) -> Result<(), MultiRaftHostError> {
        self.ensure_registering()?;
        self.ensure_shared_wal_healthy()?;
        if !self.issued_writers.contains(&identity) {
            return Err(MultiRaftHostError::WalWriterNotIssued(identity));
        }
        self.pending_recovered.remove(&identity);
        self.tombstoned.insert(identity);
        Ok(())
    }

    fn register_group(
        &mut self,
        group: Box<dyn HostedRaftGroup>,
        recovered: bool,
    ) -> Result<(), MultiRaftHostError> {
        self.ensure_registering()?;
        self.ensure_shared_wal_healthy()?;
        let identity = group.identity();
        if self.tombstoned.contains(&identity) {
            return Err(MultiRaftHostError::TombstonedReplica(identity));
        }
        if !self.issued_writers.contains(&identity) {
            return Err(MultiRaftHostError::WalWriterNotIssued(identity));
        }
        if self.groups.contains_key(&identity.raft_group_id) {
            return Err(MultiRaftHostError::DuplicateGroup(identity.raft_group_id));
        }
        if recovered {
            if !self.pending_recovered.remove(&identity) {
                return Err(MultiRaftHostError::UnexpectedRecovered(identity));
            }
        } else if self.pending_recovered.contains(&identity) {
            return Err(MultiRaftHostError::RecoveredIdentityRequiresRecovery(
                identity,
            ));
        }
        self.groups.insert(identity.raft_group_id, group);
        Ok(())
    }

    /// Issue the only valid persistence handle for one replica lifetime.
    ///
    /// The caller must use this handle to construct the corresponding hosted
    /// group. Registration without prior issuance is rejected.
    pub fn issue_group_writer(
        &mut self,
        identity: RaftReplicaIdentity,
    ) -> Result<NodeRaftWalHandle<W>, MultiRaftHostError> {
        self.ensure_registering()?;
        self.ensure_shared_wal_healthy()?;

        if self.tombstoned.contains(&identity) {
            return Err(MultiRaftHostError::TombstonedReplica(identity));
        }

        if !self.issued_writers.insert(identity) {
            return Err(MultiRaftHostError::WalWriterAlreadyIssued(identity));
        }

        self.node_wal
            .group_writer_for(identity)
            .map_err(MultiRaftHostError::WalRegistration)
    }

    /// Issue a writer for a metadata-created replica after the host is live.
    ///
    /// The host remains the sole owner of writer issuance. The new identity is
    /// inserted into shared-WAL retention with an empty floor before any
    /// tablet worker is started, preventing a concurrent prune from deleting
    /// the prefix that the worker will need to recover or publish.
    pub fn issue_group_writer_after_activation(
        &mut self,
        identity: RaftReplicaIdentity,
    ) -> Result<NodeRaftWalHandle<W>, MultiRaftHostError> {
        self.ensure_active()?;
        self.ensure_shared_wal_healthy()?;

        if self.tombstoned.contains(&identity) {
            return Err(MultiRaftHostError::TombstonedReplica(identity));
        }

        if !self.issued_writers.insert(identity) {
            return Err(MultiRaftHostError::WalWriterAlreadyIssued(identity));
        }

        match self.node_wal.group_writer_for_active(identity) {
            Ok(writer) => Ok(writer),
            Err(error) => {
                self.issued_writers.remove(&identity);
                Err(MultiRaftHostError::WalRegistration(error))
            }
        }
    }

    /// Register one fully constructed metadata tablet while the host is
    /// active and make it runnable on the next bounded scheduler turn.
    pub fn register_active_group(
        &mut self,
        group: Box<dyn HostedRaftGroup>,
    ) -> Result<(), MultiRaftHostError> {
        self.ensure_active()?;
        self.ensure_shared_wal_healthy()?;
        let identity = group.identity();
        if self.tombstoned.contains(&identity) {
            return Err(MultiRaftHostError::TombstonedReplica(identity));
        }
        if !self.issued_writers.contains(&identity) {
            return Err(MultiRaftHostError::WalWriterNotIssued(identity));
        }
        if self.groups.contains_key(&identity.raft_group_id) {
            return Err(MultiRaftHostError::DuplicateGroup(identity.raft_group_id));
        }
        let group_id = identity.raft_group_id;
        self.groups.insert(group_id, group);
        self.timers.schedule_after(group_id, 1);
        self.runnable.enqueue(group_id);
        Ok(())
    }

    /// Detach one active group and fence its replica lifetime permanently.
    ///
    /// Registry durability is owned by the server lifecycle manager and must
    /// be committed before this method is called. Removing the scheduler and
    /// pending-message state here makes the host safe to continue serving
    /// unrelated groups while delayed envelopes receive a typed tombstone
    /// error.
    pub fn tombstone_group(
        &mut self,
        identity: RaftReplicaIdentity,
    ) -> Result<(), MultiRaftHostError> {
        self.ensure_active()?;
        self.ensure_shared_wal_healthy()?;
        if self.tombstoned.contains(&identity) {
            return Ok(());
        }
        if !self.issued_writers.contains(&identity) {
            return Err(MultiRaftHostError::WalWriterNotIssued(identity));
        }

        if let Some(group) = self.groups.get(&identity.raft_group_id)
            && group.identity() != identity
        {
            return Err(MultiRaftHostError::ReplicaIdentityMismatch {
                raft_group_id: identity.raft_group_id,
                expected: group.identity(),
                received: identity,
            });
        }

        self.groups.remove(&identity.raft_group_id);
        self.runnable.remove(identity.raft_group_id);
        self.timers.remove(identity.raft_group_id);
        self.timer_due.remove(&identity.raft_group_id);
        self.remove_pending_group(identity.raft_group_id);
        self.quarantined.remove(&identity.raft_group_id);
        self.tombstoned.insert(identity);
        Ok(())
    }

    /// Seals local replica discovery and permits Ready processing.
    pub fn activate(&mut self) -> Result<(), MultiRaftHostError> {
        self.ensure_registering()?;
        self.ensure_shared_wal_healthy()?;
        if !self.pending_recovered.is_empty() {
            return Err(MultiRaftHostError::MissingRecovered(
                self.pending_recovered.iter().copied().collect(),
            ));
        }
        self.node_wal
            .seal_retention_registry()
            .map_err(MultiRaftHostError::RetentionRegistry)?;
        self.state = HostState::Active;
        Ok(())
    }
}
