use super::*;
use ragnordb_common::catalog_codec::is_dropped_name;

impl LocalExecutor {
    /// Refresh the local SQL catalog cache from committed metadata state.
    ///
    /// Metadata-owned tables do not receive a local MVCC mirror. They remain
    /// visible to SQL schema analysis and `SHOW TABLES`, while point DML is
    /// routed to the assigned tablet through the installed gateway.
    pub fn refresh_metadata_catalog(&mut self) -> Result<()> {
        self.refresh_metadata_catalog_changed().map(|_| ())
    }

    /// Refresh metadata and report whether the published schema/routing view
    /// changed. The caller can use the change bit to advance its immutable view
    /// generation without rebuilding routing structures on every statement.
    pub fn refresh_metadata_catalog_changed(&mut self) -> Result<bool> {
        let Some(creator) = self.metadata_table_creator.clone() else {
            return Ok(false);
        };
        let creator_generation = creator.metadata_generation();
        if creator_generation.is_some() && creator_generation == self.metadata_generation {
            return Ok(false);
        }

        let mut changed = false;
        let (known, new): (Vec<_>, Vec<_>) =
            creator.list_tables().into_iter().partition(|definition| {
                self.catalog
                    .catalog()
                    .table_by_id(TableId(definition.table_id))
                    .is_some()
            });
        for definition in known.into_iter().chain(new) {
            let table_id = TableId(definition.table_id);
            if is_dropped_name(&definition.name) {
                let version = definition.schema_version;
                let current = self.catalog.catalog().table_by_id(table_id);
                if current.is_none_or(|current| current.schema_version < version) {
                    self.catalog.install_replicated_definition(definition)?;
                    changed = true;
                }
                changed |= self.tablet_routers.remove(&table_id).is_some();
                changed |= self.metadata_table_ids.insert(table_id);
                continue;
            }
            let descriptors = creator.table_descriptors(table_id)?;
            let router = self.build_metadata_router(&definition, &descriptors)?;

            let schema = self.catalog.catalog().table_by_id(table_id);

            if let Some(existing) = schema {
                let current = existing.to_definition();
                if definition.schema_version > current.schema_version {
                    self.catalog
                        .install_replicated_definition(definition.clone())?;
                    changed = true;
                } else if current != definition {
                    return Err(Error::CorruptData(format!(
                        "metadata catalog definition for table {} conflicts with the local SQL cache",
                        definition.table_id,
                    )));
                }
            } else {
                self.catalog
                    .install_replicated_definition(definition.clone())?;
                changed = true;
            }

            // The router is built from one complete, validated metadata
            // snapshot before replacing the cached view. Readers therefore
            // observe either the previous topology or the new gap-free cover;
            // they never observe a partially installed split or merge.
            if self.tablet_routers.get(&table_id) != Some(&router) {
                self.tablet_routers.insert(table_id, router);
                changed = true;
            }
            if self.metadata_table_ids.insert(table_id) {
                changed = true;
            }
        }

        if changed {
            self.publish_view();
        }
        self.metadata_generation = creator_generation;
        Ok(changed)
    }

    /// Install a Raft-authoritative catalog command and its local SQL tablet.
    pub fn apply_replicated_catalog(
        &mut self,
        command: &ragnordb_common::command_codec::CatalogCommand,
    ) -> Result<()> {
        let ragnordb_common::command_codec::CatalogOperation::CreateTable(operation) =
            &command.operation;
        if operation.table_def.tablet_count != 1 {
            return Err(Error::CorruptData(format!(
                "replicated catalog table {} declares {} tablets without a metadata routing map",
                operation.table_def.table_id, operation.table_def.tablet_count
            )));
        }

        let table_id = TableId(operation.table_def.table_id);
        let router = TabletRouter::for_single_tablet(table_id, TabletId(table_id.0))?;
        if let Some(existing) = self.tablet_routers.get(&table_id)
            && existing != &router
        {
            return Err(Error::CorruptData(format!(
                "replicated catalog route conflicts with metadata routing for table {}",
                table_id.0
            )));
        }

        let schema = self
            .catalog
            .install_replicated_definition(operation.table_def.clone())?;

        if !self.tablets.contains_key(&schema.id) {
            let tablet = Tablet::new(TabletId(schema.id.0), schema.id)?;
            let coordinator =
                SingleNodeCommitCoordinator::with_participant(tablet, self.commit_log.clone())?;
            self.tablets.insert(schema.id, coordinator);
        }

        self.tablet_routers.entry(table_id).or_insert(router);
        self.publish_view();
        Ok(())
    }

    /// Execute a metadata-owned CREATE TABLE.
    ///
    /// No local table-ID allocator, timestamp allocator, or
    /// `DurableCatalogLog` is consulted. The returned definition is already
    /// authoritative in metadata Raft and is installed only as a local SQL
    /// cache entry.
    pub fn execute_create_table_with_metadata(
        &mut self,
        plan: CreateTablePlan,
        request_id: ragnordb_common::ids::RequestId,
        timeout: Duration,
    ) -> Result<ExecutionResult> {
        self.execute_create_table_with_metadata_and_identity(plan, request_id, None, timeout)
    }

    pub fn execute_create_table_with_metadata_and_identity(
        &mut self,
        plan: CreateTablePlan,
        request_id: ragnordb_common::ids::RequestId,
        logical_request_id: Option<ClientRequestId>,
        timeout: Duration,
    ) -> Result<ExecutionResult> {
        let topology = self.prepare_create_table_with_metadata_and_identity(
            plan,
            request_id,
            logical_request_id,
            timeout,
        )?;
        self.install_metadata_table_topology(topology)
    }

    /// Submit metadata CREATE TABLE without holding mutable executor ownership
    /// across the Raft/RPC wait. The returned topology is complete and
    /// authoritative; callers publish it under a short catalog write section.
    pub fn prepare_create_table_with_metadata_and_identity(
        &self,
        plan: CreateTablePlan,
        request_id: ragnordb_common::ids::RequestId,
        logical_request_id: Option<ClientRequestId>,
        timeout: Duration,
    ) -> Result<MetadataTableTopology> {
        let creator = self
            .metadata_table_creator
            .clone()
            .ok_or(Error::NotImplemented(
                "metadata-backed CREATE TABLE is unavailable",
            ))?;

        let CreateTablePlan {
            table_name,
            columns,
            primary_key_column_ids,
            unique: _,
        } = plan;

        let request = CreateTableRequest {
            table_name,
            columns: columns
                .into_iter()
                .map(|column| ragnordb_common::catalog_codec::ColumnDefinition {
                    column_id: column.id,
                    name: column.name,
                    ty: column.ty,
                    nullable: column.nullable,
                })
                .collect(),
            primary_key_column_ids,
            index: None,
        };

        request
            .validate()
            .map_err(|error: MetadataCommandCodecError| {
                Error::ConstraintViolation(error.to_string())
            })?;

        let expected_request = request.clone();
        let topology = creator.create_table_topology_with_identity(
            request,
            request_id,
            logical_request_id,
            timeout,
        )?;
        let definition = &topology.definition;

        if definition.table_id <= 1 {
            return Err(Error::CorruptData(format!(
                "metadata CREATE TABLE returned reserved table ID {}",
                definition.table_id,
            )));
        }

        if definition.name != expected_request.table_name
            || definition.columns != expected_request.columns
            || definition.primary_key_column_ids != expected_request.primary_key_column_ids
            || definition.schema_version != 1
        {
            return Err(Error::CorruptData(
                "metadata CREATE TABLE returned a definition different from the requested schema"
                    .to_string(),
            ));
        }

        self.build_metadata_router(definition, &topology.tablets)?;

        Ok(topology)
    }

    /// Publish a previously-authoritative metadata topology under the executor
    /// write boundary. No network, Raft, or filesystem operation is performed
    /// by this method.
    pub fn install_metadata_table_topology(
        &mut self,
        topology: MetadataTableTopology,
    ) -> Result<ExecutionResult> {
        let table_id = TableId(topology.definition.table_id);
        let router = self.build_metadata_router(&topology.definition, &topology.tablets)?;

        if self.catalog.catalog().table_by_id(table_id).is_none() {
            self.catalog
                .install_replicated_definition(topology.definition)?;
        }
        self.tablet_routers.insert(table_id, router);
        self.metadata_table_ids.insert(table_id);
        self.publish_view();

        Ok(ExecutionResult::CreatedTable { table_id })
    }

    fn build_metadata_router(
        &self,
        definition: &TableDefinition,
        descriptors: &[TabletDescriptor],
    ) -> Result<TabletRouter> {
        let table_id = TableId(definition.table_id);
        if definition.tablet_count == 0 {
            return Err(Error::CorruptData(format!(
                "metadata table {} declares zero tablets",
                definition.table_id
            )));
        }

        if descriptors.is_empty() {
            return Err(Error::CorruptData(format!(
                "metadata table {} returned no tablet descriptors",
                definition.table_id,
            )));
        }

        let router = TabletRouter::new(table_id, descriptors).map_err(|error| {
            Error::CorruptData(format!(
                "metadata table {} returned an invalid tablet routing map: {}",
                definition.table_id, error
            ))
        })?;

        Ok(router)
    }

    pub(super) fn install_single_tablet_router(&mut self, table_id: TableId) -> Result<()> {
        let router = TabletRouter::for_single_tablet(table_id, TabletId(table_id.0))?;

        if let Some(existing) = self.tablet_routers.get(&table_id) {
            if existing != &router {
                return Err(Error::CorruptData(format!(
                    "single-tablet compatibility route conflicts with table {} metadata",
                    table_id.0
                )));
            }

            return Ok(());
        }

        self.tablet_routers.insert(table_id, router);
        self.publish_view();
        Ok(())
    }

    pub(super) fn router_for(&self, table_id: TableId) -> Result<Arc<TabletRouter>> {
        self.routing_snapshot().router(table_id).ok_or_else(|| {
            Error::CorruptData(format!(
                "catalog table {} has no authoritative tablet routing map",
                table_id.0
            ))
        })
    }
}
