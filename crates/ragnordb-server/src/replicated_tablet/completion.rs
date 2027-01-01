use super::*;

pub(super) fn envelope_from_commit_for_identity(
    local_id: u64,
    commit: SingleNodeTxnCommit,
    identity: &TabletRuntimeIdentity,
    tablet_epoch: u64,
) -> Result<TabletCommandEnvelope> {
    if commit.table_id != identity.target.table_id {
        return Err(Error::InvalidArgument(format!(
            "replicated tablet owns table {}, received table {}",
            identity.target.table_id.0, commit.table_id.0
        )));
    }
    let writes = commit
        .writes
        .into_iter()
        .map(|(key, mutation)| match mutation {
            WalMutation::Put(row) => Ok(WriteEntry {
                key,
                row: Some(decode_row(&row)?),
                op: WriteKind::Put,
            }),
            WalMutation::Delete => Ok(WriteEntry {
                key,
                row: None,
                op: WriteKind::Delete,
            }),
        })
        .collect::<Result<Vec<_>>>()?;
    let client_id = (u128::from(local_id) << 64) | u128::from(commit.txn_id.0);
    TabletCommandEnvelope::new(
        RequestId {
            client_id,
            sequence: 1,
            raft_group_id: identity.target.raft_group_id,
        },
        identity.target.tablet_id,
        tablet_epoch,
        TabletCommand::SingleShardCommit(SingleShardCommitCommand {
            txn_id: commit.txn_id,
            start_timestamp: commit.start_timestamp,
            commit_timestamp: commit.commit_timestamp,
            writes,
        }),
    )
    .map_err(|source| Error::InvalidArgument(source.to_string()))
}

#[cfg(test)]
pub(super) fn envelope_from_catalog(
    local_id: u64,
    update: &CatalogLogRecord,
) -> Result<TabletCommandEnvelope> {
    let identity = TabletRuntimeIdentity::new(TabletSnapshotInstallTarget {
        cluster_id: String::new(),
        raft_group_id: TABLET_RAFT_GROUP_ID,
        replica_id: ReplicaId(1),
        tablet_id: TABLET_ID,
        table_id: TABLE_ID,
        tablet_epoch: INITIAL_TABLET_EPOCH,
    });
    envelope_from_catalog_for_identity(local_id, update, &identity, INITIAL_TABLET_EPOCH)
}

pub(super) fn envelope_from_catalog_for_identity(
    local_id: u64,
    update: &CatalogLogRecord,
    identity: &TabletRuntimeIdentity,
    tablet_epoch: u64,
) -> Result<TabletCommandEnvelope> {
    let namespace = local_id.rotate_left(17) ^ update.table_id.0;
    let client_id = (u128::from(update.update_timestamp.0) << 64) | u128::from(namespace);
    TabletCommandEnvelope::new(
        RequestId {
            client_id,
            sequence: 1,
            raft_group_id: identity.target.raft_group_id,
        },
        identity.target.tablet_id,
        tablet_epoch,
        TabletCommand::Catalog(update.command.clone()),
    )
    .map_err(|source| Error::InvalidArgument(source.to_string()))
}

/// Publish every durable side effect of an applied command before making its
/// result or applied frontier visible to the rest of the process.
///
/// In particular, a locally proposed catalog update must reach the recoverable
/// catalog cache before its proposal waiter can observe success. Returning an
/// error leaves that waiter pending and prevents the caller from advancing the
/// applied frontier or generating a snapshot past the missing cache record.
pub(super) fn publish_committed_entry(
    bytes: &[u8],
    entry: CommittedTabletCommandEntry,
    registry: &mut ProposalRegistry<TabletCommandApplyOutcome, TabletCommandApplyError>,
    database: &SharedLocalDatabase,
    catalog_cache: &dyn CatalogCacheWriter,
    identity: &TabletRuntimeIdentity,
) -> std::result::Result<(), String> {
    match entry {
        CommittedTabletCommandEntry::Single(disposition) => {
            let envelope =
                TabletCommandEnvelope::decode(bytes).map_err(|error| error.to_string())?;
            let locally_proposed = registry.is_pending(&envelope.request_id);
            publish_committed_command(
                &envelope,
                locally_proposed,
                disposition,
                database,
                catalog_cache,
                identity,
            )
        }
        CommittedTabletCommandEntry::Batch(dispositions) => {
            let batch =
                TabletCommandBatchEnvelope::decode(bytes).map_err(|error| error.to_string())?;
            if batch.commands.len() != dispositions.len() {
                return Err(format!(
                    "committed batch produced {} dispositions for {} commands",
                    dispositions.len(),
                    batch.commands.len()
                ));
            }
            for (envelope, disposition) in batch.commands.iter().zip(dispositions) {
                let locally_proposed = registry.is_pending(&envelope.request_id);
                publish_committed_command(
                    envelope,
                    locally_proposed,
                    disposition,
                    database,
                    catalog_cache,
                    identity,
                )?;
            }
            Ok(())
        }
    }
}

pub(super) fn publish_committed_command(
    envelope: &TabletCommandEnvelope,
    locally_proposed: bool,
    disposition: CommittedTabletCommandDisposition,
    database: &SharedLocalDatabase,
    catalog_cache: &dyn CatalogCacheWriter,
    identity: &TabletRuntimeIdentity,
) -> std::result::Result<(), String> {
    if matches!(disposition, CommittedTabletCommandDisposition::Applied(_)) {
        if let TabletCommand::SingleShardCommit(command) = &envelope.command
            && !locally_proposed
        {
            let mut database = database.blocking_lock();
            if identity.sql_mirror_enabled {
                database
                    .apply_replicated_commit(command)
                    .map_err(|error| error.to_string())?;
            } else {
                // A metadata tablet has no SQL mirror, but every follower
                // still needs the committed timestamp floor before it
                // serves a routed read or becomes leader.
                database
                    .observe_replicated_commit_high_water(command)
                    .map_err(|error| error.to_string())?;
            }
        }

        if let TabletCommand::Catalog(command) = &envelope.command {
            let update_timestamp =
                ragnordb_common::ids::Timestamp((envelope.request_id.client_id >> 64) as u64);
            catalog_cache
                .append_catalog_update(&CatalogLogRecord {
                    table_id: identity.target.table_id,
                    update_timestamp,
                    command: command.clone(),
                })
                .map_err(|error| error.to_string())?;

            // Followers do not have a local SQL execution path that publishes
            // the schema, so their in-memory catalog mirror is updated here.
            if !locally_proposed {
                database
                    .blocking_lock()
                    .apply_replicated_catalog(command, update_timestamp)
                    .map_err(|error| error.to_string())?;
            }
        }
    }

    Ok(())
}

/// Resolve proposal waiters only after the complete Ready prefix has been
/// published and both the storage and Raft applied frontiers have advanced.
pub(super) fn resolve_committed_entry_outcomes(
    entry: CommittedTabletCommandEntry,
    raft_frontier: Option<AppliedRaftFrontier>,
    tablet_frontier: Option<ragnordb_storage::lsm::RecoveryFrontier>,
    registry: &mut ProposalRegistry<TabletCommandApplyOutcome, TabletCommandApplyError>,
) -> std::result::Result<(), String> {
    let applied_frontier = raft_frontier.ok_or_else(|| {
        "cannot resolve command outcomes before the Raft applied frontier is established"
            .to_string()
    })?;
    match tablet_frontier {
        Some(ragnordb_storage::lsm::RecoveryFrontier::ReplicatedTablet {
            applied_index,
            applied_term,
            ..
        }) if applied_index == applied_frontier.index && applied_term == applied_frontier.term => {}
        _ => {
            return Err(
                "cannot resolve command outcomes before the tablet storage frontier matches Raft"
                    .to_string(),
            );
        }
    }

    let dispositions = match entry {
        CommittedTabletCommandEntry::Single(disposition) => vec![disposition],
        CommittedTabletCommandEntry::Batch(dispositions) => dispositions,
    };

    if let Some(position) = dispositions
        .iter()
        .map(|disposition| match disposition {
            CommittedTabletCommandDisposition::Applied(applied) => applied.position,
            CommittedTabletCommandDisposition::Rejected(rejected) => rejected.position,
        })
        .find(|position| {
            position.index > applied_frontier.index
                || (position.index == applied_frontier.index
                    && position.term != applied_frontier.term)
        })
    {
        return Err(format!(
            "cannot resolve command at applied index {} before frontier {}",
            position.index, applied_frontier.index
        ));
    }

    let mut resolve =
        |disposition: CommittedTabletCommandDisposition| -> std::result::Result<(), String> {
            let request_id = match &disposition {
                CommittedTabletCommandDisposition::Applied(applied) => &applied.request_id,
                CommittedTabletCommandDisposition::Rejected(rejected) => &rejected.request_id,
            };
            if registry.is_pending(request_id) {
                disposition
                    .resolve(registry)
                    .map_err(|error| error.to_string())?;
            }
            Ok(())
        };

    for disposition in dispositions {
        resolve(disposition)?;
    }
    Ok(())
}

pub(super) fn forward_completions(
    clients: &mut Vec<PendingClient>,
    tablet: &TabletCommandApplier<impl MvccStorage>,
    database: &SharedLocalDatabase,
    serving_leader: bool,
    leader_replica_id: Option<u64>,
    identity: &TabletRuntimeIdentity,
) {
    let mut pending = Vec::with_capacity(clients.len());
    for client in clients.drain(..) {
        match client.ticket.try_recv() {
            Ok(completion) => {
                let reply_started = Instant::now();
                let mut shared = completion.clone();
                if let ProposalCompletion::Applied { result, .. } = &mut shared {
                    result.deduplicated = true;
                }
                let followers = client.followers.into_iter().map(|r| (r, shared.clone()));
                for (reply, completion) in
                    std::iter::once((client.reply, completion)).chain(followers)
                {
                    forward_completion(
                        reply,
                        completion,
                        tablet,
                        database,
                        serving_leader,
                        leader_replica_id,
                        identity,
                    );
                }
                crate::metrics::histogram_record(
                    "ragnordb_tablet_apply_to_reply_seconds",
                    reply_started.elapsed().as_secs_f64(),
                );
            }
            Err(mpsc::TryRecvError::Empty) => pending.push(client),
            Err(mpsc::TryRecvError::Disconnected) => {
                for reply in std::iter::once(client.reply).chain(client.followers) {
                    send_client_error(
                        reply,
                        Error::ProposalUnavailable {
                            reason: "proposal completion channel closed".to_string(),
                        },
                    );
                }
            }
        }
    }
    *clients = pending;
}

fn forward_completion(
    reply: ClientReply,
    completion: Completion,
    tablet: &TabletCommandApplier<impl MvccStorage>,
    database: &SharedLocalDatabase,
    serving_leader: bool,
    leader_replica_id: Option<u64>,
    identity: &TabletRuntimeIdentity,
) {
    match completion {
        ProposalCompletion::Applied {
            position, result, ..
        } => match reply {
            ClientReply::Commit(sender) => {
                let _ = sender.send(Ok(DurableWalExtent::from_raw(
                    position.index,
                    position.index.saturating_add(1),
                )));
            }
            ClientReply::Barrier(sender, _) => {
                let _ = sender.send(Ok(()));
            }
            ClientReply::Catalog(sender) => {
                let _ = sender.send(Ok(CatalogLogExtent {
                    start_lsn: position.index,
                    end_lsn: position.index.saturating_add(1),
                }));
            }
            ClientReply::Command(sender) => {
                let _ = sender.send(Ok(result));
            }
            ClientReply::RpcCommand {
                token,
                completion,
                remote_commit,
            } => {
                let result = match remote_commit {
                    Some(command) => database
                        .blocking_lock()
                        .observe_replicated_commit_high_water(&command)
                        .map(|()| result),
                    None => Ok(result),
                };
                completion.publish(token, TabletRpcCompletion::Command(result));
            }
            ClientReply::RpcReadPoint {
                token,
                completion,
                request,
                deadline,
            } => {
                completion.publish(
                    token,
                    TabletRpcCompletion::Read(evaluate_point_read(
                        request,
                        tablet,
                        serving_leader,
                        leader_replica_id,
                        identity,
                        deadline,
                    )),
                );
            }
            ClientReply::RpcTransactionStatus {
                token,
                completion,
                request,
                deadline,
            } => {
                completion.publish(
                    token,
                    TabletRpcCompletion::TransactionStatus(evaluate_transaction_status_request(
                        request,
                        tablet,
                        serving_leader,
                        leader_replica_id,
                        identity,
                        deadline,
                    )),
                );
            }
            ClientReply::RpcPointInspection {
                token,
                completion,
                request,
                deadline,
            } => {
                completion.publish(
                    token,
                    TabletRpcCompletion::PointInspection(evaluate_point_inspection_request(
                        request,
                        tablet,
                        serving_leader,
                        leader_replica_id,
                        identity,
                        deadline,
                    )),
                );
            }
            ClientReply::RpcScan {
                token,
                completion,
                request,
                deadline,
            } => {
                completion.publish(
                    token,
                    TabletRpcCompletion::Scan(evaluate_scan_request(
                        request,
                        tablet,
                        serving_leader,
                        leader_replica_id,
                        identity,
                        deadline,
                    )),
                );
            }
        },
        ProposalCompletion::Rejected { rejection, .. } => {
            send_client_error(reply, map_tablet_rejection(rejection));
        }
        ProposalCompletion::Retryable { failure, .. } => {
            send_client_error(
                reply,
                Error::ProposalUnavailable {
                    reason: format!("{failure:?}"),
                },
            );
        }
    }
}

pub(super) fn map_tablet_rejection(rejection: TabletCommandApplyError) -> Error {
    match rejection {
        TabletCommandApplyError::WriteConflict { reason } => Error::WriteConflict(reason),
        TabletCommandApplyError::TabletEpochMismatch {
            current_epoch,
            expected_epoch,
        } => Error::StaleTabletEpoch {
            current_epoch,
            expected_epoch,
        },
        TabletCommandApplyError::RequestIdExpired {
            client_id,
            session_epoch,
            sequence,
            ..
        } => Error::RequestIdExpired {
            identity: format!("client={client_id:#034x}/epoch={session_epoch}/sequence={sequence}"),
        },
        other => Error::InvalidArgument(other.to_string()),
    }
}

pub(super) fn reply_error(request: HostRequest, error: Error) {
    match request {
        HostRequest::Commit { reply, .. } => {
            let _ = reply.send(Err(error));
        }
        HostRequest::Campaign | HostRequest::Flush | HostRequest::TransferLeader { .. } => {}
        HostRequest::Barrier { reply, .. } => {
            send_client_error(reply, error);
        }
        HostRequest::Catalog { reply, .. } => {
            let _ = reply.send(Err(error));
        }
        HostRequest::Command { reply, .. } | HostRequest::Topology { reply, .. } => {
            let _ = reply.send(Err(error));
        }
        HostRequest::ReadPoint { reply, .. } => {
            let _ = reply.send(Err(error));
        }
        HostRequest::TransactionStatus { reply, .. } => {
            let _ = reply.send(Err(error));
        }
        HostRequest::Scan { reply, .. } => {
            let _ = reply.send(Err(error));
        }
        HostRequest::OutcomeQuery { reply, .. } => {
            let _ = reply.send(Err(error));
        }
        HostRequest::RpcCommand {
            completion, token, ..
        } => completion.publish(token, TabletRpcCompletion::Command(Err(error))),
        HostRequest::RpcReadPoint {
            completion, token, ..
        } => completion.publish(token, TabletRpcCompletion::Read(Err(error))),
        HostRequest::RpcTransactionStatus {
            completion, token, ..
        } => completion.publish(token, TabletRpcCompletion::TransactionStatus(Err(error))),
        HostRequest::RpcPointInspection {
            completion, token, ..
        } => completion.publish(token, TabletRpcCompletion::PointInspection(Err(error))),
        HostRequest::RpcScan {
            completion, token, ..
        } => completion.publish(token, TabletRpcCompletion::Scan(Err(error))),
        HostRequest::RpcOutcomeQuery {
            completion, token, ..
        } => completion.publish(token, TabletRpcCompletion::Outcome(Err(error))),
    }
}

pub(super) fn send_client_error(reply: ClientReply, error: Error) {
    match reply {
        ClientReply::Commit(sender) => {
            let _ = sender.send(Err(error));
        }
        ClientReply::Barrier(sender, _) => {
            let _ = sender.send(Err(error));
        }
        ClientReply::Catalog(sender) => {
            let _ = sender.send(Err(error));
        }
        ClientReply::Command(sender) => {
            let _ = sender.send(Err(error));
        }
        ClientReply::RpcCommand {
            token, completion, ..
        } => completion.publish(token, TabletRpcCompletion::Command(Err(error))),
        ClientReply::RpcReadPoint {
            token, completion, ..
        } => completion.publish(token, TabletRpcCompletion::Read(Err(error))),
        ClientReply::RpcTransactionStatus {
            token, completion, ..
        } => completion.publish(token, TabletRpcCompletion::TransactionStatus(Err(error))),
        ClientReply::RpcPointInspection {
            token, completion, ..
        } => completion.publish(token, TabletRpcCompletion::PointInspection(Err(error))),
        ClientReply::RpcScan {
            token, completion, ..
        } => completion.publish(token, TabletRpcCompletion::Scan(Err(error))),
    }
}
