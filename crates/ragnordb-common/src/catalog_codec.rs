//! this file uses r#type in multiple places
//! The protobuf field `type` is Rust keyword, so prost generates it as `r#type`. The codec uses `self.ty.to_proto() as i32` for the prost field

use crate::ids::ColumnId;
use crate::proto::catalog;

/// This describes a single column in a table schema, used in
/// catalog Raft commands and WAL records
///
/// This is the durable network representation (with the column_id)
/// the in-memory equivalent is ragnordb_catalog::ColumnSchema
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnDefinition {
    pub column_id: ColumnId,
    pub name: String,
    pub ty: DataType,
    pub nullable: bool,
}

/// This is the supported SQL types for now
/// Maps to proto/catalog.proto Datatype enum
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataType {
    Int,
    Text,
    Bool,
    Decimal { precision: u8, scale: u8 },
}

impl DataType {
    pub fn to_proto(&self) -> catalog::DataType {
        match self {
            DataType::Int => catalog::DataType::Int,
            DataType::Text => catalog::DataType::Text,
            DataType::Bool => catalog::DataType::Bool,
            DataType::Decimal { .. } => catalog::DataType::Decimal,
        }
    }

    pub fn from_proto(proto: catalog::DataType) -> Result<Self, &'static str> {
        match proto {
            catalog::DataType::Int => Ok(DataType::Int),
            catalog::DataType::Text => Ok(DataType::Text),
            catalog::DataType::Bool => Ok(DataType::Bool),
            catalog::DataType::Decimal => Ok(DataType::Decimal {
                precision: 0,
                scale: 0,
            }),
            catalog::DataType::Unspecified => Err("unspecified data type"),
        }
    }
}

impl ColumnDefinition {
    pub fn to_proto(&self) -> catalog::ColumnDefinition {
        catalog::ColumnDefinition {
            column_id: self.column_id.0,
            name: self.name.clone(),
            r#type: self.ty.to_proto() as i32, //this is required by prost, to change type to r#type and cast it to i32
            nullable: self.nullable,
            decimal_format: match self.ty {
                DataType::Decimal { precision, scale } => {
                    u32::from(precision) << 8 | u32::from(scale)
                }
                _ => 0,
            },
        }
    }

    pub fn from_proto(proto: catalog::ColumnDefinition) -> Result<Self, &'static str> {
        Ok(ColumnDefinition {
            column_id: ColumnId(proto.column_id),
            name: proto.name,
            ty: match DataType::from_proto(
                catalog::DataType::try_from(proto.r#type).map_err(|_| "invalid enum")?,
            )? {
                DataType::Decimal { .. } => DataType::Decimal {
                    precision: (proto.decimal_format >> 8) as u8,
                    scale: proto.decimal_format as u8,
                },
                ty => ty,
            },
            nullable: proto.nullable,
        })
    }
}

/// Durable table definition as stores inside the catalog
/// raft group and serialized into WAL records / snapshot files
///
/// schema_version: monotonically increasing, bumped on every
///     ALTER TABLE (future)
/// tablet_count: number of tablets this table is hash partitioned into
#[derive(Debug, Clone, PartialEq)]
pub struct TableDefinition {
    pub table_id: u64,
    pub name: String,
    pub columns: Vec<ColumnDefinition>,
    pub primary_key_column_ids: Vec<ColumnId>,
    pub schema_version: u64,
    pub tablet_count: u32,
}

impl TableDefinition {
    pub fn to_proto(&self) -> catalog::TableDefinition {
        catalog::TableDefinition {
            table_id: self.table_id,
            name: self.name.clone(),
            columns: self.columns.iter().map(|c| c.to_proto()).collect(),
            primary_key_column_ids: self
                .primary_key_column_ids
                .iter()
                .map(|column_id| column_id.0)
                .collect(),
            schema_version: self.schema_version,
            tablet_count: self.tablet_count,
        }
    }

    pub fn from_proto(proto: catalog::TableDefinition) -> Result<Self, &'static str> {
        let columns = proto
            .columns
            .into_iter()
            .map(ColumnDefinition::from_proto)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(TableDefinition {
            table_id: proto.table_id,
            name: proto.name,
            columns,
            primary_key_column_ids: proto
                .primary_key_column_ids
                .into_iter()
                .map(ColumnId)
                .collect(),
            schema_version: proto.schema_version,
            tablet_count: proto.tablet_count,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn column_def_roundtrip() {
        let col = ColumnDefinition {
            column_id: ColumnId(1),
            name: "name".to_string(),
            ty: DataType::Text,
            nullable: false,
        };

        let proto = col.to_proto();
        let decoded = ColumnDefinition::from_proto(proto).unwrap();

        assert_eq!(decoded.column_id, ColumnId(1));
        assert_eq!(decoded.name, "name");
        assert!(matches!(decoded.ty, DataType::Text));
        assert!(!decoded.nullable);
    }

    #[test]
    fn table_def_roundtrip() {
        let table = TableDefinition {
            table_id: 100,
            name: "users".to_string(),
            columns: vec![
                ColumnDefinition {
                    column_id: ColumnId(1),
                    name: "id".to_string(),
                    ty: DataType::Int,
                    nullable: false,
                },
                ColumnDefinition {
                    column_id: ColumnId(2),
                    name: "name".to_string(),
                    ty: DataType::Text,
                    nullable: true,
                },
            ],
            primary_key_column_ids: vec![ColumnId(1)],
            schema_version: 1,
            tablet_count: 4,
        };

        let proto = table.to_proto();
        let decoded = TableDefinition::from_proto(proto).unwrap();

        assert_eq!(decoded.table_id, 100);
        assert_eq!(decoded.name, "users");
        assert_eq!(decoded.columns.len(), 2);
        assert_eq!(decoded.primary_key_column_ids, vec![ColumnId(1)]);
        assert_eq!(decoded.schema_version, 1);
        assert_eq!(decoded.tablet_count, 4);
    }

    #[test]
    fn data_type_unspecified_rejected() {
        assert!(DataType::from_proto(catalog::DataType::Unspecified).is_err());
    }
}
