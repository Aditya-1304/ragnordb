use super::*;

/// Immutable SQL schema view published after a complete catalog mutation.
///
/// The view owns a clone of the catalog indexes while retaining the catalog's
/// immutable table-schema Arcs. Readers can therefore hold this value across
/// planning and remote waits without holding the executor's mutation lock.
#[derive(Debug, Clone)]
pub struct SchemaSnapshot {
    pub(super) generation: u64,
    pub(super) catalog: Arc<MemoryCatalog>,
}

impl SchemaSnapshot {
    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn index_generation(&self) -> u64 {
        self.catalog.index_generation()
    }
}

impl Catalog for SchemaSnapshot {
    fn table_by_name(&self, name: &str) -> Option<Arc<TableSchema>> {
        self.catalog.table_by_name(name)
    }

    fn table_by_id(&self, id: TableId) -> Option<Arc<TableSchema>> {
        self.catalog.table_by_id(id)
    }

    fn list_tables(&self) -> Vec<Arc<TableSchema>> {
        self.catalog.list_tables()
    }

    fn index_by_name(&self, name: &str) -> Option<Arc<TableSchema>> {
        self.catalog.index_by_name(name)
    }

    fn indexes_of(&self, id: TableId) -> Vec<Arc<TableSchema>> {
        self.catalog.indexes_of(id)
    }
}

/// Immutable, precompiled tablet routing view for the local executor.
#[derive(Debug, Clone)]
pub struct RoutingSnapshot {
    pub(super) generation: u64,
    pub(super) routers: Arc<BTreeMap<TableId, Arc<TabletRouter>>>,
}

impl RoutingSnapshot {
    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn router(&self, table_id: TableId) -> Option<Arc<TabletRouter>> {
        self.routers.get(&table_id).cloned()
    }
}

/// The schema and routing views are published as one Arc so a reader cannot
/// combine a new schema with an old tablet map during a metadata refresh.
#[derive(Debug, Clone)]
pub struct ExecutorView {
    pub(super) generation: u64,
    pub(super) schema: Arc<SchemaSnapshot>,
    pub(super) routing: Arc<RoutingSnapshot>,
}

impl ExecutorView {
    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn schema(&self) -> Arc<SchemaSnapshot> {
        self.schema.clone()
    }

    pub fn routing(&self) -> Arc<RoutingSnapshot> {
        self.routing.clone()
    }
}
