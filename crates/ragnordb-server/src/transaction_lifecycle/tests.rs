use super::*;

fn pending_status(txn_id: u64) -> TxnStatusRecord {
    let row_key =
        ragnordb_storage::key::make_row_key(TableId(1), &[Value::Int(txn_id as i64)]).unwrap();
    let primary_key = ragnordb_storage::key::encode_row_key(&row_key).unwrap();
    TxnStatusRecord {
        txn_id: TxnId(txn_id),
        start_timestamp: Timestamp(txn_id + 100),
        commit_timestamp: None,
        status: TxnStatus::Pending,
        primary_key,
        participant_tablet_ids: vec![1],
        last_heartbeat_timestamp: None,
        lease_deadline_ms: None,
    }
}

fn valid_transaction_runtime_config() -> TransactionRuntimeConfig {
    TransactionRuntimeConfig {
        footprint: TransactionFootprintPolicy::default(),
        max_active_transactions: 1,
        status_lease_ms: 300_000,
        heartbeat_interval: Duration::from_millis(1_000),
        heartbeat_batch_size: 1,
        heartbeat_concurrency: 1,
        cleaner_interval: Duration::from_millis(1_000),
        cleaner_policy: IntentCleanerPolicy {
            page_size: 1,
            max_pages_per_tablet: 1,
            max_tablets_per_pass: 1,
            max_bytes_per_page: 1_024,
            timeout: Duration::from_millis(2_000),
            heartbeat_silence: Duration::from_millis(16_000),
            observation_retention: Duration::from_millis(300_000),
        },
        gc_sweep_interval: Duration::from_millis(5_000),
        gc_protection_idle_grace: Duration::from_millis(5_000),
        gc_protection_lease_ms: 420_000,
        max_clock_skew_ms: 30_000,
        metadata_timeout: Duration::from_millis(5_000),
    }
}

#[test]
fn heartbeat_restarts_the_observed_silence() {
    let mut progress = IntentCleanerProgress::default();
    let start = Instant::now();
    let after = |seconds| start + Duration::from_secs(seconds);
    let mut silence = |deadline_ms, now| {
        progress
            .observe_silence(TxnId(1), deadline_ms, now)
            .as_secs()
    };
    assert_eq!(silence(1_000, start), 0);
    assert_eq!(silence(1_000, after(10)), 10);
    assert_eq!(silence(2_000, after(15)), 0);
    assert_eq!(silence(2_000, after(20)), 5);
}

#[test]
fn gc_protection_lease_cannot_expire_before_a_pending_status_lease() {
    // This catches a crash-recovery hole where an abandoned transaction
    // still has a live pending status after its MVCC history pin expires.
    let mut config = valid_transaction_runtime_config();
    config.gc_protection_lease_ms = 120_000;

    assert!(
        config
            .validate(30_000, Duration::from_millis(1_000))
            .is_err()
    );
}

#[test]
fn gc_lease_must_cover_a_sweep_and_metadata_proposal_after_renewal_threshold() {
    let mut config = valid_transaction_runtime_config();
    config.gc_protection_lease_ms = 400_000;
    config.gc_sweep_interval = Duration::from_millis(195_000);

    assert!(
        config
            .validate(30_000, Duration::from_millis(1_000))
            .is_err(),
        "maintenance work that consumes the lease's remaining half must be rejected"
    );
}

/// Realistic bug caught: a lease shorter than the clock-skew safety window
/// can be expired by a fast node before its owner stops using the pin.
#[test]
fn configured_clock_skew_must_fit_inside_the_gc_lease_budget() {
    let mut config = valid_transaction_runtime_config();
    config.max_clock_skew_ms = 200_000;

    assert!(
        config
            .validate(30_000, Duration::from_millis(1_000))
            .is_err()
    );
}

/// Realistic bug caught: a fast safe-point proposer must not expire a
/// protection until its wall clock is later than the deadline by the full
/// configured pairwise-skew allowance.
#[test]
fn safe_point_expiry_waits_until_deadline_plus_clock_skew() {
    use ragnordb_catalog::MetadataState;
    use ragnordb_common::metadata_codec::MetadataCommand;

    let owner_id = 1;
    let protection_id = 1;
    let protected_timestamp = Timestamp(40);
    let lease_deadline_ms = 1_000;
    let max_clock_skew_ms = 30;
    let mut metadata = MetadataState::new();

    assert_eq!(
        metadata.apply(MetadataCommand::ClusterInitialized {
            cluster_id: "gc-skew-test".to_string(),
        }),
        MetadataApplyOutcome::Applied,
    );
    assert_eq!(
        metadata.apply(MetadataCommand::RegisterGcProtection {
            owner_id,
            protection_id,
            protected_timestamp,
            lease_deadline_ms,
            now_ms: 100,
        }),
        MetadataApplyOutcome::Applied,
    );

    let before_safe_expiry = conservative_gc_expiration_time_ms(
        lease_deadline_ms + max_clock_skew_ms - 1,
        max_clock_skew_ms,
    );
    assert_eq!(before_safe_expiry, lease_deadline_ms - 1);
    metadata.apply(MetadataCommand::AdvanceGcSafePoint {
        candidate: Timestamp(100),
        now_ms: before_safe_expiry,
    });
    assert!(metadata.gc_protection(owner_id, protection_id).is_some());
    assert_eq!(metadata.gc_safe_point(), protected_timestamp);

    let after_safe_expiry = conservative_gc_expiration_time_ms(
        lease_deadline_ms + max_clock_skew_ms,
        max_clock_skew_ms,
    );
    assert_eq!(after_safe_expiry, lease_deadline_ms);
    metadata.apply(MetadataCommand::AdvanceGcSafePoint {
        candidate: Timestamp(100),
        now_ms: after_safe_expiry,
    });
    assert!(metadata.gc_protection(owner_id, protection_id).is_none());
    assert_eq!(metadata.gc_safe_point(), Timestamp(100));
}

#[test]
fn initial_lease_is_stable_across_prewrite_retries() {
    let registry = TransactionLifecycleRegistry::new(2, 1_000, 1_000).unwrap();
    let original = pending_status(7);

    let first = registry.prepare_primary_status(&original, 10_000).unwrap();
    let retry = registry.prepare_primary_status(&original, 10_500).unwrap();

    assert_eq!(first.lease_deadline_ms, Some(11_000));
    assert_eq!(
        first.last_heartbeat_timestamp,
        Some(original.start_timestamp)
    );
    assert_eq!(retry, first);
}

#[test]
fn buffered_footprints_do_not_activate_or_consume_heartbeat_slots() {
    let registry = TransactionLifecycleRegistry::new(1, 1_000, 1_000).unwrap();
    let footprint = TransactionFootprint {
        age_ms: 10,
        write_bytes: 100,
        write_keys: 1,
        read_spans: 1,
        participant_tablets: 1,
        intent_accounting_bytes: 164,
        participant_command_bytes: 200,
    };

    registry
        .record_transaction_footprint(TxnId(7), footprint)
        .unwrap();
    assert_eq!(registry.status_snapshot(10).active_count, 0);
    assert!(registry.heartbeat_candidates(10).is_empty());

    let pending = registry
        .prepare_primary_status(&pending_status(7), 10_000)
        .unwrap();
    registry.activate(pending, Instant::now());
    assert_eq!(registry.status_snapshot(10).active_count, 1);
    assert!(matches!(
        registry.prepare_primary_status(&pending_status(8), 10_000),
        Err(Error::ProposalUnavailable { .. })
    ));

    registry.unregister(TxnId(7));
    assert_eq!(registry.status_snapshot(10).active_count, 0);
    assert!(
        registry
            .prepare_primary_status(&pending_status(8), 10_000)
            .is_ok()
    );
}

/// A terminal unregister must return a staged footprint slot to the bound.
#[test]
fn terminal_transaction_releases_staged_footprint_capacity() {
    let registry = TransactionLifecycleRegistry::new(1, 1_000, 1_000).unwrap();
    let footprint = TransactionFootprint {
        age_ms: 10,
        write_bytes: 100,
        write_keys: 1,
        read_spans: 0,
        participant_tablets: 0,
        intent_accounting_bytes: 164,
        participant_command_bytes: 0,
    };

    registry
        .record_transaction_footprint(TxnId(7), footprint)
        .unwrap();
    registry.unregister(TxnId(7));

    assert!(
        registry
            .record_transaction_footprint(TxnId(8), footprint)
            .is_ok()
    );
}

#[test]
fn active_status_snapshot_keeps_the_staged_transaction_footprint() {
    let registry = TransactionLifecycleRegistry::new(1, 1_000, 1_000).unwrap();
    registry
        .record_transaction_footprint(
            TxnId(7),
            TransactionFootprint {
                age_ms: 10,
                write_bytes: 40,
                write_keys: 2,
                read_spans: 3,
                participant_tablets: 1,
                intent_accounting_bytes: 168,
                participant_command_bytes: 0,
            },
        )
        .unwrap();
    registry.activate(pending_status(7), Instant::now());

    let row = registry.status_snapshot(1).into_result_set();

    assert_eq!(row.rows[0].values[4], Value::Int(2));
    assert_eq!(row.rows[0].values[5], Value::Int(40));
    assert_eq!(row.rows[0].values[6], Value::Int(3));
}

#[test]
fn show_transaction_projection_contains_counts_but_no_mutation_data() {
    let registry = TransactionLifecycleRegistry::new(2, 1_000, 1_000).unwrap();
    let mut status = pending_status(7);
    status.lease_deadline_ms = Some(unix_time_millis().saturating_add(10_000));
    status.last_heartbeat_timestamp = Some(status.start_timestamp);
    registry
        .record_transaction_footprint(
            TxnId(7),
            TransactionFootprint {
                age_ms: 10,
                write_bytes: 37,
                write_keys: 1,
                read_spans: 3,
                participant_tablets: 1,
                intent_accounting_bytes: 101,
                participant_command_bytes: 0,
            },
        )
        .unwrap();
    registry.activate(status, Instant::now());
    {
        let mut state = registry.state.lock().unwrap();
        let tracked = state.active.get_mut(&TxnId(7)).unwrap();
        tracked.participant_command_bytes = 200;
    }

    let rows = registry.status_snapshot(10).into_result_set();
    let rendered = format!("{rows:?}");
    assert_eq!(rows.rows.len(), 1);
    assert!(!rendered.contains("private-row-value"));
    assert_eq!(rows.rows[0].values[4], Value::Int(1));
    assert_eq!(rows.rows[0].values[5], Value::Int(37));
    assert_eq!(rows.rows[0].values[6], Value::Int(3));
    assert_eq!(rows.rows[0].values[8], Value::Int(200));
}

#[test]
fn gc_protection_tracker_publishes_one_aggregate_lease_for_multiple_transactions() {
    let tracker = GcProtectionTracker::default();

    assert!(tracker.register(TxnId(1), Timestamp(10), 100));
    assert!(!tracker.register(TxnId(2), Timestamp(20), 100));
    assert_eq!(tracker.active_count(), 2);
    assert!(tracker.release(TxnId(1)));
    assert!(tracker.release(TxnId(2)));
    assert_eq!(tracker.active_count(), 0);
}

/// Realistic bug caught: a statement error or streaming cancellation that
/// returns through `?` must not strand its process-local history pin.
#[test]
fn statement_scope_releases_gc_protection_after_success_failure_or_cancellation() {
    for (result, expected_success) in [
        (Ok(()), true),
        (
            Err(Error::WriteConflict(
                "statement execution failed".to_string(),
            )),
            false,
        ),
        (
            Err(Error::ProposalUnavailable {
                reason: "stream was cancelled".to_string(),
            }),
            false,
        ),
    ] {
        let tracker = GcProtectionTracker::default();
        let lifecycle = TransactionLifecycleRegistry::new(4, 1_000, 1_000).unwrap();
        assert!(tracker.register(TxnId(1), Timestamp(10), 100));

        let result: Result<()> = {
            let _ownership = GcProtectionOwnership {
                tracker: tracker.clone(),
                lifecycle,
                txn_id: TxnId(1),
            };
            result
        };

        assert_eq!(result.is_ok(), expected_success);
        assert_eq!(tracker.active_count(), 0);
    }
}

/// Realistic bug caught: dropping the SQL owner after an uncertain commit
/// must leave the history pin with the active transaction recovery owner.
#[test]
fn statement_scope_transfers_gc_protection_to_recovery_after_unknown_outcome() {
    let tracker = GcProtectionTracker::default();
    let lifecycle = TransactionLifecycleRegistry::new(4, 1_000, 1_000).unwrap();
    assert!(tracker.register(TxnId(7), Timestamp(107), 100));

    let status = pending_status(7);
    let prepared = lifecycle.prepare_primary_status(&status, 1_000).unwrap();
    lifecycle.activate(prepared, Instant::now());

    drop(GcProtectionOwnership {
        tracker: tracker.clone(),
        lifecycle: lifecycle.clone(),
        txn_id: TxnId(7),
    });

    assert!(lifecycle.is_active(TxnId(7)));
    assert_eq!(tracker.active_count(), 1);
}

/// Realistic bug caught: once recovery observes a terminal status, its
/// ownership must release the local pin so aggregate reconciliation can
/// eventually retire the durable floor.
#[test]
fn terminal_recovery_releases_transferred_gc_protection() {
    let tracker = GcProtectionTracker::default();
    let lifecycle = TransactionLifecycleRegistry::new(4, 1_000, 1_000).unwrap();
    assert!(tracker.register(TxnId(8), Timestamp(108), 100));

    let status = pending_status(8);
    let prepared = lifecycle.prepare_primary_status(&status, 1_000).unwrap();
    lifecycle.activate(prepared, Instant::now());
    assert!(lifecycle.is_active(TxnId(8)));

    release_recovered_transaction_ownership(&lifecycle, &tracker, TxnId(8));

    assert!(!lifecycle.is_active(TxnId(8)));
    assert_eq!(tracker.active_count(), 0);
}

#[test]
fn healthy_cached_gc_floor_is_reused_without_publication() {
    let tracker = GcProtectionTracker::default();

    assert_eq!(
        tracker
            .register_with_publish(TxnId(1), Timestamp(10), 1_000, 100, 500, |_| Ok(()),)
            .unwrap(),
        Some(GcProtectionPublication::Register {
            floor: Timestamp(10),
            deadline_ms: 1_000,
        })
    );

    assert!(tracker.release(TxnId(1)));
    let mut published = false;

    assert_eq!(
        tracker
            .register_with_publish(TxnId(2), Timestamp(20), 1_100, 200, 650, |_| {
                published = true;
                Ok(())
            },)
            .unwrap(),
        None
    );
    assert!(
        !published,
        "healthy conservative floor must remain a local fast path"
    );
}

#[test]
fn duplicate_gc_registration_does_not_replace_the_tracked_read_timestamp() {
    let tracker = GcProtectionTracker::default();
    tracker
        .register_with_publish(TxnId(1), Timestamp(10), 1_000, 100, 500, |_| Ok(()))
        .unwrap();

    assert_eq!(
        tracker
            .register_with_publish(TxnId(1), Timestamp(5), 1_100, 200, 650, |_| Ok(()))
            .unwrap(),
        None
    );

    let mut published = false;
    assert_eq!(
        tracker
            .register_with_publish(TxnId(2), Timestamp(20), 1_100, 200, 650, |_| {
                published = true;
                Ok(())
            },)
            .unwrap(),
        None
    );
    assert!(
        !published,
        "duplicate admission must preserve the original aggregate floor"
    );
}

#[test]
fn near_expiry_cached_gc_floor_is_renewed_before_reader_admission() {
    let tracker = GcProtectionTracker::default();
    tracker
        .register_with_publish(TxnId(1), Timestamp(10), 1_000, 100, 500, |_| Ok(()))
        .unwrap();
    assert!(tracker.release(TxnId(1)));

    assert_eq!(
        tracker
            .register_with_publish(TxnId(2), Timestamp(20), 1_900, 900, 1_400, |_| Ok(()),)
            .unwrap(),
        Some(GcProtectionPublication::Renew { deadline_ms: 1_900 })
    );
}

#[test]
fn expired_lease_fences_old_transactions_and_admits_new_ones() {
    let tracker = GcProtectionTracker::default();
    assert!(tracker.register(TxnId(1), Timestamp(10), 1_000));
    let old_health = tracker.lease_health();
    let publication = tracker
        .register_with_publish(TxnId(2), Timestamp(50), 3_000, 1_000, 2_000, |_| Ok(()))
        .unwrap();
    assert_eq!(
        publication,
        Some(GcProtectionPublication::Register {
            floor: Timestamp(50),
            deadline_ms: 3_000,
        })
    );
    assert!(!old_health.load(Ordering::Acquire));
    assert!(tracker.lease_health().load(Ordering::Acquire));
    assert!(tracker.ensure_protected(TxnId(1)).is_err());
    assert!(tracker.ensure_protected(TxnId(2)).is_ok());
    tracker.release(TxnId(1));
    assert_eq!(tracker.active_count(), 1);
}

/// Realistic bug caught: after a process restarts, a delayed renewal from
/// the previous owner must not extend the replacement process's lease.
#[test]
fn restarted_gc_owner_cannot_revive_an_expired_previous_owner() {
    use ragnordb_catalog::MetadataState;
    use ragnordb_common::metadata_codec::MetadataCommand;

    let previous_owner_id = new_gc_protection_owner_id().unwrap();
    let restarted_owner_id = new_gc_protection_owner_id().unwrap();
    assert_ne!(previous_owner_id, restarted_owner_id);

    let protection_id = 1;
    let protected_timestamp = Timestamp(40);
    let mut metadata = MetadataState::new();
    assert_eq!(
        metadata.apply(MetadataCommand::ClusterInitialized {
            cluster_id: "gc-owner-restart-test".to_string(),
        }),
        MetadataApplyOutcome::Applied,
    );
    assert_eq!(
        metadata.apply(MetadataCommand::RegisterGcProtection {
            owner_id: previous_owner_id,
            protection_id,
            protected_timestamp,
            lease_deadline_ms: 300,
            now_ms: 100,
        }),
        MetadataApplyOutcome::Applied,
    );
    assert_eq!(
        metadata.apply(MetadataCommand::AdvanceGcSafePoint {
            candidate: protected_timestamp,
            now_ms: 300,
        }),
        MetadataApplyOutcome::Applied,
    );
    assert_eq!(
        metadata.gc_protection(previous_owner_id, protection_id),
        None,
    );

    assert_eq!(
        metadata.apply(MetadataCommand::RegisterGcProtection {
            owner_id: restarted_owner_id,
            protection_id,
            protected_timestamp,
            lease_deadline_ms: 900,
            now_ms: 301,
        }),
        MetadataApplyOutcome::Applied,
    );

    assert_eq!(
        metadata.apply(MetadataCommand::RenewGcProtection {
            owner_id: previous_owner_id,
            protection_id,
            lease_deadline_ms: 1_200,
            now_ms: 400,
        }),
        MetadataApplyOutcome::Rejected(MetadataRejection::UnknownGcProtection {
            owner_id: previous_owner_id,
            protection_id,
        }),
    );
    assert_eq!(
        metadata
            .gc_protection(restarted_owner_id, protection_id)
            .map(|protection| protection.lease_deadline_ms),
        Some(900),
    );
}

#[test]
fn failed_admission_time_gc_renewal_rolls_back_local_membership() {
    let tracker = GcProtectionTracker::default();
    tracker
        .register_with_publish(TxnId(1), Timestamp(10), 1_000, 100, 500, |_| Ok(()))
        .unwrap();
    assert!(tracker.release(TxnId(1)));

    let error = tracker
        .register_with_publish(TxnId(2), Timestamp(20), 1_900, 900, 1_400, |_| {
            Err(Error::ProposalUnavailable {
                reason: "synthetic Metadata Raft failure".to_string(),
            })
        })
        .unwrap_err();

    assert!(matches!(error, Error::ProposalUnavailable { .. }));
    assert_eq!(tracker.active_count(), 0);
}

/// Realistic regression: registering a transaction with an older snapshot
/// requires lowering the aggregate floor, while the old durable floor
/// continues to protect transactions already in flight.
#[test]
fn successful_admission_floor_update_does_not_fence_existing_readers() {
    let tracker = GcProtectionTracker::default();
    let now_ms = unix_time_millis();
    let initial_deadline_ms = now_ms + 120_000;

    tracker
        .register_with_publish(
            TxnId(1),
            Timestamp(10),
            initial_deadline_ms,
            now_ms,
            now_ms + 60_000,
            |_| Ok(()),
        )
        .unwrap();

    let health = tracker.lease_health();
    let publication = tracker
        .register_with_publish(
            TxnId(2),
            Timestamp(5),
            now_ms + 180_000,
            now_ms + 1,
            now_ms + 60_000,
            |publication| {
                assert!(matches!(
                    publication,
                    GcProtectionPublication::Update {
                        floor: Timestamp(5),
                        ..
                    }
                ));
                assert!(
                    health.load(Ordering::Acquire),
                    "a valid old floor must remain usable during admission publication"
                );
                Ok(())
            },
        )
        .unwrap();

    assert!(matches!(
        publication,
        Some(GcProtectionPublication::Update {
            floor: Timestamp(5),
            ..
        })
    ));
    assert!(health.load(Ordering::Acquire));
}

/// Realistic regression: routine floor maintenance must not reject a
/// foreground operation while the more-conservative old durable floor is
/// still authoritative.
#[test]
fn successful_background_floor_update_does_not_fence_live_readers() {
    let tracker = GcProtectionTracker::default();
    let now_ms = unix_time_millis();
    let initial_deadline_ms = now_ms + 120_000;

    tracker
        .register_with_publish(
            TxnId(1),
            Timestamp(10),
            initial_deadline_ms,
            now_ms,
            now_ms + 60_000,
            |_| Ok(()),
        )
        .unwrap();
    tracker
        .register_with_publish(
            TxnId(2),
            Timestamp(20),
            initial_deadline_ms,
            now_ms + 1,
            now_ms + 60_000,
            |_| Ok(()),
        )
        .unwrap();
    assert!(tracker.release(TxnId(1)));

    let health = tracker.lease_health();
    let next_deadline_ms = now_ms + 180_000;
    let publication = tracker
        .reconcile_with_publish(
            Instant::now(),
            Duration::from_secs(5),
            next_deadline_ms,
            now_ms + 90_000,
            |publication| {
                assert!(matches!(
                    publication,
                    GcProtectionPublication::Update {
                        floor: Timestamp(20),
                        ..
                    }
                ));
                assert!(
                    health.load(Ordering::Acquire),
                    "a successful conservative floor update must not fence readers"
                );
                Ok(())
            },
        )
        .unwrap();

    assert_eq!(
        publication,
        Some(GcProtectionPublication::Update {
            floor: Timestamp(20),
            deadline_ms: next_deadline_ms,
        })
    );
    assert!(health.load(Ordering::Acquire));
}

/// Realistic regression: the prior durable deadline stays authoritative
/// during a successful background renewal and must not create a brief
/// foreground availability failure.
#[test]
fn successful_background_renewal_does_not_fence_live_readers() {
    let tracker = GcProtectionTracker::default();
    let now_ms = unix_time_millis();
    let initial_deadline_ms = now_ms + 60_000;

    tracker
        .register_with_publish(
            TxnId(1),
            Timestamp(10),
            initial_deadline_ms,
            now_ms,
            now_ms + 30_000,
            |_| Ok(()),
        )
        .unwrap();

    let health = tracker.lease_health();
    let published_deadline = tracker.lease_deadline();
    let next_deadline_ms = now_ms + 120_000;
    let publication = tracker
        .reconcile_with_publish(
            Instant::now(),
            Duration::from_secs(5),
            next_deadline_ms,
            initial_deadline_ms,
            |publication| {
                assert!(matches!(publication, GcProtectionPublication::Renew { .. }));
                assert!(health.load(Ordering::Acquire));
                assert_eq!(
                    published_deadline.load(Ordering::Acquire),
                    initial_deadline_ms,
                    "the previous deadline remains published until renewal succeeds"
                );
                Ok(())
            },
        )
        .unwrap();

    assert_eq!(
        publication,
        Some(GcProtectionPublication::Renew {
            deadline_ms: next_deadline_ms,
        })
    );
    assert_eq!(published_deadline.load(Ordering::Acquire), next_deadline_ms);
    assert!(health.load(Ordering::Acquire));
}

/// Realistic regression: heartbeat-driven renewals use a separate tracker
/// path and must leave existing readers usable until a proposal fails.
#[test]
fn successful_direct_renewal_does_not_fence_live_readers() {
    let tracker = GcProtectionTracker::default();
    let now_ms = unix_time_millis();
    let initial_deadline_ms = now_ms + 60_000;
    tracker
        .register_with_publish(
            TxnId(1),
            Timestamp(10),
            initial_deadline_ms,
            now_ms,
            now_ms + 30_000,
            |_| Ok(()),
        )
        .unwrap();

    let health = tracker.lease_health();
    let published_deadline = tracker.lease_deadline();
    let next_deadline_ms = now_ms + 120_000;
    assert!(
        tracker
            .renew(next_deadline_ms, || {
                assert!(health.load(Ordering::Acquire));
                assert_eq!(
                    published_deadline.load(Ordering::Acquire),
                    initial_deadline_ms
                );
                Ok(())
            })
            .unwrap()
    );

    assert_eq!(published_deadline.load(Ordering::Acquire), next_deadline_ms);
    assert!(health.load(Ordering::Acquire));
}

/// A real metadata renewal failure must fence readers without publishing
/// the proposed deadline as though it had committed.
#[test]
fn failed_direct_renewal_fences_readers_and_keeps_the_old_deadline() {
    let tracker = GcProtectionTracker::default();
    let now_ms = unix_time_millis();
    let initial_deadline_ms = now_ms + 60_000;
    tracker
        .register_with_publish(
            TxnId(1),
            Timestamp(10),
            initial_deadline_ms,
            now_ms,
            now_ms + 30_000,
            |_| Ok(()),
        )
        .unwrap();

    let health = tracker.lease_health();
    let published_deadline = tracker.lease_deadline();
    assert!(matches!(
        tracker.renew(now_ms + 120_000, || {
            Err(Error::ProposalUnavailable {
                reason: "metadata renewal unavailable".to_string(),
            })
        }),
        Err(Error::ProposalUnavailable { .. })
    ));

    assert!(!health.load(Ordering::Acquire));
    assert_eq!(
        published_deadline.load(Ordering::Acquire),
        initial_deadline_ms,
        "failed renewal must not publish an uncommitted deadline"
    );
}

/// Realistic bug caught: when Metadata Raft cannot renew a live aggregate
/// lease, readers already using that lease must stop until a renewal is
/// acknowledged; rejecting only later admissions leaves them unfenced.
#[test]
fn failed_active_gc_lease_renewal_fences_statement_contexts_until_retry() {
    let tracker = GcProtectionTracker::default();
    let mut request_context = ragnordb_exec::TabletRequestContext::new(91).unwrap();
    let published_deadline = tracker.lease_deadline();
    request_context.set_gc_protection_lease_health(
        Some(tracker.lease_health()),
        Some(Arc::clone(&published_deadline)),
        0,
        true,
    );

    let now_ms = unix_time_millis();
    let first_deadline_ms = now_ms + 10_000;
    tracker
        .register_with_publish(
            TxnId(1),
            Timestamp(10),
            first_deadline_ms,
            now_ms,
            now_ms + 5_000,
            |_| Ok(()),
        )
        .unwrap();
    assert_eq!(
        published_deadline.load(Ordering::Acquire),
        first_deadline_ms
    );
    assert!(request_context.remaining_timeout().is_ok());

    let renewed_deadline_ms = now_ms + 30_000;
    let renewal_error = tracker.reconcile_with_publish(
        Instant::now(),
        Duration::from_secs(1),
        renewed_deadline_ms,
        now_ms + 15_000,
        |_| {
            Err(Error::ProposalUnavailable {
                reason: "metadata renewal unavailable".to_string(),
            })
        },
    );
    assert!(matches!(
        renewal_error,
        Err(Error::ProposalUnavailable { .. })
    ));
    assert_eq!(tracker.active_count(), 1);
    assert!(matches!(
        request_context.remaining_timeout(),
        Err(Error::ProposalUnavailable { reason })
            if reason.contains("history protection lease")
    ));

    assert_eq!(
        tracker
            .reconcile_with_publish(
                Instant::now(),
                Duration::from_secs(1),
                renewed_deadline_ms,
                now_ms + 15_000,
                |_| Ok(()),
            )
            .unwrap(),
        Some(GcProtectionPublication::Update {
            floor: Timestamp(10),
            deadline_ms: renewed_deadline_ms,
        }),
    );
    assert_eq!(
        published_deadline.load(Ordering::Acquire),
        renewed_deadline_ms
    );
    assert!(request_context.remaining_timeout().is_ok());
}

/// Realistic bug caught: a timed-out aggregate release may already have
/// applied. Reconciliation retains one bounded retry state and treats an
/// already-removed protection as successful when that retry is acknowledged.
#[test]
fn failed_aggregate_release_is_retried_before_new_admission() {
    let tracker = GcProtectionTracker::default();
    assert!(tracker.register(TxnId(1), Timestamp(10), 100));
    assert!(tracker.release(TxnId(1)));
    let now = Instant::now();

    assert!(matches!(
        tracker.reconcile_with_publish(
            now + Duration::from_secs(2),
            Duration::from_secs(1),
            200,
            100,
            |_| Err(Error::ProposalUnavailable {
                reason: "metadata release outcome unknown".to_string(),
            }),
        ),
        Err(Error::ProposalUnavailable { .. })
    ));
    assert!(!tracker.lease_health().load(Ordering::Acquire));

    assert_eq!(
        tracker
            .reconcile_with_publish(
                now + Duration::from_secs(3),
                Duration::from_secs(1),
                300,
                150,
                |_| Ok(()),
            )
            .unwrap(),
        Some(GcProtectionPublication::Release),
    );
    assert!(tracker.lease_health().load(Ordering::Acquire));

    assert!(
        tracker
            .register_with_publish(TxnId(2), Timestamp(20), 400, 150, 250, |_| Ok(()))
            .unwrap()
            .is_some()
    );
}

#[test]
fn zero_timestamp_frontier_does_not_propose_gc_safe_point() {
    let current = Timestamp(0);
    let result = advance_gc_safe_point_if_reserved(Timestamp(0), current, |_| {
        panic!("zero timestamp frontier must not reach metadata proposal")
    })
    .unwrap();

    assert_eq!(result, current);
}

/// Realistic bug caught: sequential autocommit statements must reuse one
/// conservative durable floor instead of synchronously releasing and
/// registering it around every statement.
#[test]
fn gc_protection_release_is_deferred_until_idle_grace() {
    let tracker = GcProtectionTracker::default();
    assert!(
        tracker
            .register_with_publish(TxnId(1), Timestamp(10), 100, 10, 60, |_| Ok(()))
            .unwrap()
            .is_some()
    );
    assert!(tracker.release(TxnId(1)));
    assert_eq!(
        tracker
            .register_with_publish(TxnId(2), Timestamp(20), 200, 20, 70, |_| Ok(()))
            .unwrap(),
        None
    );
    assert!(tracker.release(TxnId(2)));
    let now = Instant::now();
    assert!(
        tracker
            .reconcile_with_publish(now, Duration::from_secs(1), 200, 99, |_| Ok(()))
            .unwrap()
            .is_none()
    );
    assert_eq!(
        tracker
            .reconcile_with_publish(
                now + Duration::from_secs(2),
                Duration::from_secs(1),
                200,
                100,
                |_| Ok(())
            )
            .unwrap(),
        Some(GcProtectionPublication::Release)
    );
}

/// Realistic bug caught: a sustained stream of short transactions can
/// reuse one durable floor longer than its first lease. Background renewal
/// must keep that conservative floor live without returning a Metadata
/// Raft round trip to the foreground path.
#[test]
fn gc_protection_reconciliation_renews_a_reused_floor_before_expiry() {
    let tracker = GcProtectionTracker::default();
    assert!(tracker.register(TxnId(1), Timestamp(10), 100));
    assert!(tracker.release(TxnId(1)));

    assert_eq!(
        tracker
            .reconcile_with_publish(Instant::now(), Duration::from_secs(1), 200, 100, |_| Ok(()))
            .unwrap(),
        Some(GcProtectionPublication::Renew { deadline_ms: 200 })
    );
}

#[test]
fn gc_protection_admission_blocks_safe_point_until_registration_finishes() {
    let tracker = GcProtectionTracker::default();
    let admission = tracker.admission.read().unwrap();
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let sweep_tracker = tracker.clone();
    let sweep = std::thread::spawn(move || {
        let _sweep_admission = sweep_tracker.admission_guard();
        entered_tx.send(()).unwrap();
    });

    assert!(entered_rx.recv_timeout(Duration::from_millis(25)).is_err());
    assert!(tracker.register(TxnId(1), Timestamp(10), 100));
    drop(admission);

    entered_rx
        .recv_timeout(Duration::from_secs(1))
        .expect("safe-point sweep did not enter after transaction admission");
    sweep.join().unwrap();
}

#[test]
fn a_panic_during_gc_publication_fences_readers_and_refuses_new_ones() {
    let tracker = GcProtectionTracker::default();
    assert!(tracker.register(TxnId(1), Timestamp(20), 1_000));
    let publisher = tracker.clone();
    let panicked = std::thread::spawn(move || {
        publisher.register_with_publish(TxnId(2), Timestamp(10), 1_000, 0, 500, |_| {
            panic!("publication stopped halfway")
        })
    })
    .join();
    assert!(panicked.is_err());

    let refused = tracker.register_with_publish(TxnId(3), Timestamp(30), 1_000, 0, 500, |_| Ok(()));
    assert!(matches!(refused, Err(Error::RecoveryRequired { .. })));
    assert!(!tracker.lease_health().load(Ordering::Acquire));
    assert!(!tracker.release_local(TxnId(1)));
}

#[test]
fn lost_idle_protection_is_released_so_the_next_transaction_can_register() {
    let tracker = GcProtectionTracker::default();
    let now_ms = unix_time_millis();
    let register = |txn_id| {
        tracker.register_with_publish(
            txn_id,
            Timestamp(10),
            now_ms + 60_000,
            now_ms,
            now_ms + 30_000,
            |_| Ok(()),
        )
    };
    register(TxnId(1)).unwrap();
    assert!(tracker.release(TxnId(1)));

    let reconcile = |publish: fn(GcProtectionPublication) -> Result<()>| {
        tracker.reconcile_with_publish(
            Instant::now(),
            Duration::from_secs(60),
            now_ms + 120_000,
            now_ms + 90_000,
            publish,
        )
    };
    assert!(reconcile(|_| Err(Error::InvalidArgument("not registered".to_string()))).is_err());
    assert_eq!(
        reconcile(|_| Ok(())).unwrap(),
        Some(GcProtectionPublication::Release)
    );
    assert!(matches!(
        register(TxnId(2)).unwrap(),
        Some(GcProtectionPublication::Register { .. })
    ));
}
