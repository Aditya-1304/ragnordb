use super::*;

use ragnordb_common::{
    ids::{NodeId, RaftGroupId, ReplicaId, TableId, TabletId},
    metadata_codec::{
        DesiredReplica, DesiredReplicaPlacement, NodeDescriptor, NodeLifecycle, PartitionSpec,
        PlacementPolicy,
    },
};

fn node(id: u64) -> NodeDescriptor {
    NodeDescriptor {
        node_id: NodeId(id),
        raft_addr: format!("127.0.0.1:{}", 7000 + id),
        snapshot_addr: format!("127.0.0.1:{}", 7050 + id),
        sql_addr: format!("127.0.0.1:{}", 7100 + id),
        admin_addr: format!("127.0.0.1:{}", 7200 + id),
        region: None,
        zone: None,
        rack: None,
        storage_class: "default".to_string(),
        lifecycle: NodeLifecycle::Active,
    }
}

#[test]
fn metadata_initialization_starts_with_cluster_identity() {
    let handle = MetadataRuntimeHandle::default();

    let command = next_metadata_bootstrap_command(&handle, "cluster-a", &[node(1)])
        .unwrap()
        .unwrap();

    assert_eq!(
        command,
        MetadataCommand::ClusterInitialized {
            cluster_id: "cluster-a".to_string(),
        },
    );
}

#[test]
fn completed_startup_does_not_force_zero_scheduler_wait() {
    assert_eq!(
        host_scheduler_wait(false, Duration::from_millis(250), None),
        Duration::from_millis(250),
    );
}

/// Realistic bug caught: a restarted draining node must retain the
/// metadata lifecycle from its durable directory rather than failing
/// bootstrap because static seed configuration still describes it as
/// Active.
#[test]
fn metadata_bootstrap_directory_match_ignores_lifecycle_state() {
    let expected = node(1);
    let mut persisted = expected.clone();
    persisted.lifecycle = NodeLifecycle::Draining;

    assert!(same_metadata_node_directory(&persisted, &expected));

    persisted.sql_addr = "127.0.0.1:9999".to_string();
    assert!(!same_metadata_node_directory(&persisted, &expected));
}

#[test]
fn metadata_tablet_bootstrap_preserves_committed_membership_roles() {
    let descriptor = TabletDescriptor {
        tablet_id: TabletId(8),
        table_id: TableId(9),
        raft_group_id: RaftGroupId(10),
        tablet_epoch: 1,
        partition: PartitionSpec::Hash {
            bucket: 0,
            bucket_count: 1,
        },
    };
    let placement = DesiredReplicaPlacement {
        tablet_id: descriptor.tablet_id,
        configuration_epoch: 4,
        placement_policy: PlacementPolicy::for_replica_count(1),
        replicas: vec![
            DesiredReplica {
                replica_id: ReplicaId(1),
                node_id: NodeId(3),
                role: DesiredReplicaRole::Voter,
            },
            DesiredReplica {
                replica_id: ReplicaId(2),
                node_id: NodeId(4),
                role: DesiredReplicaRole::Learner,
            },
        ],
    };

    let bootstrap = metadata_tablet_bootstrap("cluster-a", &descriptor, &placement).unwrap();
    assert_eq!(bootstrap.configuration_epoch, 4);
    assert_eq!(bootstrap.node_for_replica(ReplicaId(1)), Some(NodeId(3)));
    assert_eq!(
        bootstrap.initial_voters,
        [ReplicaId(1)].into_iter().collect()
    );
    assert_eq!(
        bootstrap.initial_learners,
        [ReplicaId(2)].into_iter().collect()
    );
}

/// Realistic bug caught: a leadership handoff must not select a learner,
/// a lagging voter, a joint-consensus voter, or a node already leaving the
/// cluster. Selecting any of those targets can make a planned removal
/// loop indefinitely or hand leadership to a replica that cannot safely
/// serve the committed log frontier.
#[test]
fn leadership_transfer_target_requires_caught_up_active_voter() {
    let voters = [ReplicaId(1), ReplicaId(2), ReplicaId(3), ReplicaId(4)];
    let learners = [ReplicaId(5)];
    let outgoing_voters = [ReplicaId(4)];
    let replica_match_indices = [
        (ReplicaId(1), 100),
        (ReplicaId(2), 100),
        (ReplicaId(3), 99),
        (ReplicaId(4), 100),
        (ReplicaId(5), 100),
    ];
    let target = select_transfer_target(
        TransferTargetState {
            leader_replica_id: Some(ReplicaId(1)),
            voters: &voters,
            learners: &learners,
            outgoing_voters: &outgoing_voters,
            replica_match_indices: &replica_match_indices,
            last_log_index: 100,
        },
        &BTreeMap::from([
            (ReplicaId(1), NodeId(1)),
            (ReplicaId(2), NodeId(2)),
            (ReplicaId(3), NodeId(3)),
            (ReplicaId(4), NodeId(4)),
            (ReplicaId(5), NodeId(5)),
        ]),
        &BTreeSet::from([NodeId(1), NodeId(2), NodeId(3), NodeId(5)]),
    );

    assert_eq!(target, Some(ReplicaId(2)));
}

/// Realistic bug caught: a replica in the outgoing voter set is still
/// participating in joint consensus and must not be destroyed merely
/// because it disappeared from the current voter set.
#[test]
fn conf_state_removal_proof_rejects_joint_consensus_members() {
    let mut conf_state = raft::types::ConfState::new(
        4,
        [raft::types::ReplicaId::must(101)],
        [raft::types::ReplicaId::must(202)],
    )
    .unwrap();
    conf_state
        .outgoing_voters
        .insert(raft::types::ReplicaId::must(303));

    assert!(!conf_state_excludes_replica(&conf_state, ReplicaId(303)));
    assert!(!conf_state_excludes_replica(&conf_state, ReplicaId(202)));
    assert!(conf_state_excludes_replica(&conf_state, ReplicaId(404)));
}

/// Realistic bug caught: once tombstone cleanup removes a bootstrap file,
/// startup must still derive the initial configuration from the durable
/// registry witness instead of treating retained configuration entries as
/// unrecoverable.
#[test]
fn recovery_configuration_uses_registry_witness_after_bootstrap_removal() {
    let data = tempfile::tempdir().unwrap();
    let mut config = NodeConfig::new(
        NodeId(7),
        data.path().to_path_buf(),
        "127.0.0.1:0".parse().unwrap(),
    )
    .unwrap();
    config.cluster_id = Some("cluster-a".to_string());

    let bootstrap = RaftGroupBootstrap::new(
        "cluster-a".to_string(),
        RaftGroupId(10),
        1,
        BTreeMap::from([(ReplicaId(101), NodeId(7)), (ReplicaId(202), NodeId(8))]),
        [ReplicaId(101), ReplicaId(202)].into_iter().collect(),
        std::collections::BTreeSet::new(),
    )
    .unwrap();
    let bootstrap_store = FileBootstrapStore::open(data.path().join("raft-bootstrap")).unwrap();
    let mut registry =
        LocalReplicaRegistry::open(data.path().join("replica-registry.json"), "cluster-a").unwrap();
    let record = LocalReplicaRecord::new(
        RaftGroupId(10),
        ReplicaId(101),
        TabletId(20),
        TableId(30),
        1,
        ReplicaLifecycle::Creating,
    );
    registry.ensure_replica(record.clone()).unwrap();
    registry.mark_destroying(record.key()).unwrap();
    registry.mark_tombstoned(record.key()).unwrap();
    registry
        .set_initial_configuration(
            record.key(),
            InitialReplicaConfiguration::from_core(&bootstrap.to_core_conf_state().unwrap())
                .unwrap(),
        )
        .unwrap();
    drop(registry);
    let mut bootstrap_store = bootstrap_store;
    ragnordb_multiraft::bootstrap::bootstrap_group_exactly_once(&mut bootstrap_store, &bootstrap)
        .unwrap();
    bootstrap_store
        .remove_durable_bootstrap(bootstrap.raft_group_id)
        .unwrap();

    let lock = DataDirectoryLock::acquire(&config.data_dir).unwrap();
    let recovered = MultiRaftRuntime::recovery_configurations(&config, &lock).unwrap();
    assert_eq!(
        recovered[&RaftReplicaIdentity::new(RaftGroupId(10), ReplicaId(101)).unwrap()].voters,
        bootstrap.to_core_conf_state().unwrap().voters
    );
}
