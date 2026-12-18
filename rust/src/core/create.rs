//! Validate and create a Table.

use std::path::Path;

use crate::core::hooks::{Hooks, Step};
use crate::core::python::{PyPath, PyRepr};
use crate::core::system::{Directory, SystemTables};
use crate::error::{Error, Result};
use crate::types::{ColumnType, Identifier};

/// Create Tables in a data directory whose lock is held.
pub struct TableCreation<'a> {
    pub data_dir: &'a Path,
    pub system: &'a mut SystemTables,
    pub hooks: &'a Hooks,
}

impl TableCreation<'_> {
    /// Create a Table and return its Operation ID.
    pub fn create(
        &mut self,
        name: &str,
        columns: &[(String, String)],
        sort_key: &[String],
    ) -> Result<u64> {
        Identifier(name).validate()?;
        if self.system.main.contains_table(name)? {
            return Err(Error::table_exists(format!(
                "Table {} already exists",
                PyRepr(name)
            )));
        }
        Self::validate(columns, sort_key)?;

        let op_id = self.system.next_op_id()?;
        let path = format!("tables/{name}");
        self.system.log.start(op_id, name, "create", None)?;
        if let Err(error) = self.commit(name, columns, sort_key, &path, op_id) {
            // Report the original error; startup recovery finishes a cleanup that fails.
            let _ = self
                .system
                .log
                .set_status(op_id, "failed")
                .and_then(|()| self.system.finish_failed(op_id));
            return Err(error);
        }
        Ok(op_id)
    }

    fn validate(columns: &[(String, String)], sort_key: &[String]) -> Result<()> {
        let mut column_names = Vec::new();
        for (column_name, type_name) in columns {
            Identifier(column_name).validate()?;
            if column_names.contains(&column_name) {
                return Err(Error::schema(format!(
                    "Duplicate column {}",
                    PyRepr(column_name)
                )));
            }
            if ColumnType::from_name(type_name).is_none() {
                return Err(Error::schema(format!(
                    "Unknown column type {}",
                    PyRepr(type_name)
                )));
            }
            column_names.push(column_name);
        }

        if sort_key.is_empty() {
            return Err(Error::schema("Sort Key must contain at least one column"));
        }
        for (index, column_name) in sort_key.iter().enumerate() {
            Identifier(column_name).validate()?;
            if !column_names.contains(&column_name) {
                return Err(Error::schema(format!(
                    "Unknown Sort Key column {}",
                    PyRepr(column_name)
                )));
            }
            if sort_key[..index].contains(column_name) {
                return Err(Error::schema(format!(
                    "Duplicate Sort Key column {}",
                    PyRepr(column_name)
                )));
            }
        }
        Ok(())
    }

    fn commit(
        &mut self,
        name: &str,
        columns: &[(String, String)],
        sort_key: &[String],
        path: &str,
        op_id: u64,
    ) -> Result<()> {
        self.system
            .main
            .add_table(name, columns, sort_key, path, op_id)?;
        let parts_dir = self.data_dir.join(path).join("parts");
        PyPath(&parts_dir).mkdir_parents(true)?;
        self.hooks.hit(Step::TableDirCreated(&parts_dir))?;
        for directory in parts_dir.ancestors().take(3).chain([self.data_dir]) {
            Directory(directory).sync()?;
        }
        self.system.log.set_status(op_id, "committed")
    }
}
