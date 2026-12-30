//! Persist and fold the Catalog, Operation Log, and Part Registry.

use std::collections::HashSet;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use indexmap::IndexMap;
use serde_json::{Value as Json, json};

use crate::core::fsync::Fsync;
use crate::core::hooks::{Hooks, Step};
use crate::core::jsonl::{JsonlFile, Record};
use crate::core::python::{PyJson, PyPath};
use crate::core::remote::owner::Ownership;
use crate::core::stream::{STREAMS_FILENAME, StreamStore};
use crate::error::{Code, Error, IoContext, Result};
use crate::types::{Row, Value};

const PART_ID_WIDTH: usize = 12;

// Filenames for the three System Tables and the recovery file in _system/.
const CATALOG_FILENAME: &str = "catalog.jsonl";
const LOG_FILENAME: &str = "log.jsonl";
const PARTS_FILENAME: &str = "parts.jsonl";
const RECOVERY_FILENAME: &str = "recovery.json";

/// A directory whose entries must survive a crash.
pub(crate) struct Directory<'a>(pub &'a Path);

impl Directory<'_> {
    pub fn sync(&self) -> Result<()> {
        File::open(self.0).at(self.0)?.fsync().unnamed()
    }
}

/// Replace the contents of a file, so that a crash leaves the old ones or the new ones.
pub(crate) fn replace_file(path: &Path, data: &[u8]) -> Result<()> {
    let temporary = path.with_extension("tmp");
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&temporary)
        .at(&temporary)?;
    file.write_all(data).unnamed()?;
    file.fsync().unnamed()?;
    fs::rename(&temporary, path).at(&temporary)?;
    path.parent().map_or(Ok(()), |dir| Directory(dir).sync())
}

/// What a record that commits something needs besides being appended to its file.
#[derive(Debug, Clone)]
pub(crate) enum Commit {
    /// Nothing: the file is synced.
    Local,
    /// Proof that this process still owns the Parts on S3, which another data directory may
    /// otherwise already use.
    Confirm(Arc<Ownership>),
    /// To be published, with everything appended before it.
    Publish(Arc<Ownership>),
}

impl Commit {
    /// Call it right before the append.
    pub fn before(&self) -> Result<()> {
        match self {
            Self::Local | Self::Publish(_) => Ok(()),
            Self::Confirm(owner) => owner.publish(),
        }
    }

    /// Call it after the append, and before anyone is told of the commit.
    pub fn after(&self) -> Result<()> {
        match self {
            Self::Local => Ok(()),
            // Only does something if the append took suspiciously long.
            Self::Confirm(owner) => owner.confirm(),
            Self::Publish(owner) => owner.publish(),
        }
    }
}

/// Turn a JSON object literal into a [`Record`].
fn record(value: Json) -> Record {
    match value {
        Json::Object(map) => map,
        _ => unreachable!("records are objects"),
    }
}

/// The contents of the recovery file, already checked. Unknown keys are kept.
struct RecoveryState(Record);

impl RecoveryState {
    fn counter(&self, key: &str) -> u64 {
        self.0
            .get(key)
            .and_then(|v| PyJson(v).unsigned())
            .unwrap_or(1)
    }

    /// Raise a counter to at least `value`.
    fn advance(&mut self, key: &str, value: u64) {
        let value = self.counter(key).max(value);
        self.0.insert(key.into(), value.into());
    }

    fn entries(&self) -> &Record {
        match self.0.get("entries") {
            Some(Json::Object(entries)) => entries,
            _ => unreachable!("entries are checked on reading"),
        }
    }

    fn entries_mut(&mut self) -> &mut Record {
        match self.0.get_mut("entries") {
            Some(Json::Object(entries)) => entries,
            _ => unreachable!("entries are checked on reading"),
        }
    }
}

/// Persist recovery intent before appending to the System Tables.
#[derive(Debug, Clone)]
struct RecoveryFile {
    path: PathBuf,
    log: JsonlFile,
    parts: JsonlFile,
    /// Set if this file is not on disk but part of what the owner publishes.
    remote: Option<Arc<Ownership>>,
    hooks: Hooks,
}

impl RecoveryFile {
    fn write(&self, state: &RecoveryState) -> Result<()> {
        let data =
            serde_json::to_vec(&state.0).map_err(|error| Error::internal(error.to_string()))?;
        match &self.remote {
            Some(owner) => owner.set_recovery(data),
            None => replace_file(&self.path, &data),
        }
    }

    /// The contents of the file, or None if there is none.
    fn contents(&self) -> Result<Option<Vec<u8>>> {
        if let Some(owner) = &self.remote {
            return Ok(Some(owner.recovery()?).filter(|data| !data.is_empty()));
        }
        match fs::read(&self.path) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            read => read.map(Some).at(&self.path),
        }
    }

    fn exists(&self) -> Result<bool> {
        match &self.remote {
            Some(_) => Ok(self.contents()?.is_some()),
            None => Ok(self.path.exists()),
        }
    }

    fn sync_parent(&self) -> Result<()> {
        if self.remote.is_some() {
            return Ok(());
        }
        self.path
            .parent()
            .map_or(Ok(()), |dir| Directory(dir).sync())
    }

    fn corrupt(&self, problem: &str) -> Error {
        Error::corruption(format!("{}: {problem}", self.path.display()))
    }

    fn read(&self) -> Result<RecoveryState> {
        let data = self
            .contents()?
            .ok_or_else(|| self.corrupt("invalid recovery file"))?;
        let state: Json =
            serde_json::from_slice(&data).map_err(|_| self.corrupt("invalid recovery file"))?;

        let is_counter = |key| {
            state
                .get(key)
                .and_then(|value| PyJson(value).unsigned())
                .is_some_and(|value| value >= 1)
        };
        if !(is_counter("next_op_id") && is_counter("next_part_id")) {
            return Err(self.corrupt("invalid recovery counters"));
        }

        let valid_offset = |offset: &Json| PyJson(offset).unsigned().is_some();
        let valid_entry = |(op_id, entry): (&String, &Json)| {
            !op_id.is_empty()
                && op_id.bytes().all(|b| b.is_ascii_digit())
                && !op_id.starts_with('0')
                && entry.get("log").is_some_and(valid_offset)
                && entry
                    .get("parts")
                    .and_then(Json::as_object)
                    .is_some_and(|parts| {
                        parts.iter().all(|(part_id, offset)| {
                            PartRules::is_part_id(part_id) && valid_offset(offset)
                        })
                    })
        };
        let entries = state.get("entries").and_then(Json::as_object);
        if !entries.is_some_and(|entries| entries.iter().all(valid_entry)) {
            return Err(self.corrupt("invalid recovery entry"));
        }
        Ok(RecoveryState(record(state)))
    }

    fn bootstrap(&self, tables: [&JsonlFile; 3]) -> Result<()> {
        if self.exists()? {
            return Ok(());
        }
        for table in tables {
            if table.append_offset()? > 0 {
                return Err(self.corrupt("missing recovery file for existing records"));
            }
        }
        self.write(&RecoveryState(record(
            json!({"next_op_id": 1, "next_part_id": 1, "entries": {}}),
        )))
    }

    fn start(&self, op_id: u64) -> Result<()> {
        let mut state = self.read()?;
        let key = op_id.to_string();
        if state.entries().contains_key(&key) {
            self.sync_parent()?;
        } else {
            let offset = self.log.append_offset()?;
            state
                .entries_mut()
                .insert(key, json!({"log": offset, "parts": {}}));
            state.advance("next_op_id", op_id.saturating_add(1));
            self.write(&state)?;
        }
        self.hooks.hit(Step::RecoveryStarted)
    }

    fn add_part(&self, op_id: u64, part_id: &str) -> Result<()> {
        let mut state = self.read()?;
        let offset = self.parts.append_offset();
        let entry = state
            .entries_mut()
            .get_mut(&op_id.to_string())
            .and_then(|entry| entry.get_mut("parts"))
            .and_then(Json::as_object_mut)
            .ok_or_else(|| Error::validation(format!("Operation {op_id} has no recovery entry")))?;
        if entry.contains_key(part_id) {
            self.sync_parent()?;
        } else {
            entry.insert(part_id.into(), offset?.into());
            let number: u64 = part_id.parse().unwrap_or(0);
            state.advance("next_part_id", number + 1);
            self.write(&state)?;
        }
        self.hooks.hit(Step::RecoveryPartAdded)
    }

    fn clear(&self, op_id: u64) -> Result<()> {
        self.hooks.hit(Step::ClearingRecovery(op_id))?;
        let mut state = self.read()?;
        if state
            .entries_mut()
            .shift_remove(&op_id.to_string())
            .is_some()
        {
            self.write(&state)?;
        }
        Ok(())
    }
}

/// Records of a System Table folded by their ID.
pub type Folded = IndexMap<String, Record>;

/// What differs between the System Tables.
trait Rules {
    const ID_FIELD: &'static str;

    /// The ID that the record is folded under, or None if the value is not a valid ID.
    fn key(id: &Json) -> Option<String>;

    fn fold(records: &mut Folded, id: String, record: Record) {
        records.entry(id).or_default().extend(record);
    }

    /// Record the intent to append, before appending.
    fn track(_recovery: &RecoveryFile, _record: &Record) -> Result<()> {
        Ok(())
    }
}

#[derive(Debug)]
struct SystemTable<R> {
    file: JsonlFile,
    recovery: Option<RecoveryFile>,
    records: Option<Folded>,
    rules: PhantomData<R>,
}

impl<R: Rules> SystemTable<R> {
    fn new(file: JsonlFile, recovery: Option<RecoveryFile>) -> Self {
        Self {
            file,
            recovery,
            records: None,
            rules: PhantomData,
        }
    }

    /// The folded records, read from the file on first use.
    fn records(&mut self) -> Result<&Folded> {
        if self.records.is_none() {
            let mut records = Folded::new();
            for record in self.file.records()? {
                let record = record?;
                let Some(id) = record.get(R::ID_FIELD).and_then(R::key) else {
                    return Err(Error::corruption(format!(
                        "{}: invalid or missing {}",
                        self.file.path().display(),
                        R::ID_FIELD
                    )));
                };
                R::fold(&mut records, id, record);
            }
            self.records = Some(records);
        }
        Ok(self.records.get_or_insert_default())
    }

    fn append(&mut self, record: Record) -> Result<()> {
        let value = record.get(R::ID_FIELD).unwrap_or(&Json::Null);
        let Some(id) = R::key(value) else {
            return Err(Error::validation(format!(
                "Invalid {}: {}",
                R::ID_FIELD,
                PyJson(value)
            )));
        };
        if let Some(recovery) = &self.recovery {
            R::track(recovery, &record)?;
        }
        self.file.append(&record)?;
        if let Some(records) = &mut self.records {
            R::fold(records, id, record);
        }
        Ok(())
    }
}

#[derive(Debug)]
struct CatalogRules;

impl Rules for CatalogRules {
    const ID_FIELD: &'static str = "table";

    fn key(id: &Json) -> Option<String> {
        id.as_str()
            .filter(|name| !name.is_empty())
            .map(str::to_owned)
    }

    fn fold(records: &mut Folded, id: String, record: Record) {
        if record.contains_key("columns") {
            records.insert(id, record);
        } else {
            // Replayed cleanup can refer to a Table name that has since been reused.
            let current = records.get(&id);
            if current.is_none_or(|current| current.get("op_id") == record.get("op_id")) {
                records.entry(id).or_default().extend(record);
            }
        }
    }
}

#[derive(Debug)]
struct LogRules;

impl Rules for LogRules {
    const ID_FIELD: &'static str = "op_id";

    fn key(id: &Json) -> Option<String> {
        PyJson(id)
            .int_text()
            .filter(|text| !text.starts_with('-') && text != "0")
    }

    fn track(recovery: &RecoveryFile, record: &Record) -> Result<()> {
        match record.get("op_id").and_then(|id| PyJson(id).unsigned()) {
            Some(op_id) if record.contains_key("operation") => recovery.start(op_id),
            _ => Ok(()),
        }
    }
}

#[derive(Debug)]
struct PartRules;

impl PartRules {
    fn is_part_id(id: &str) -> bool {
        id.len() == PART_ID_WIDTH
            && id.bytes().all(|b| b.is_ascii_digit())
            && id.bytes().any(|b| b != b'0')
    }
}

impl Rules for PartRules {
    const ID_FIELD: &'static str = "part_id";

    fn key(id: &Json) -> Option<String> {
        id.as_str()
            .filter(|id| Self::is_part_id(id))
            .map(str::to_owned)
    }

    fn fold(records: &mut Folded, id: String, record: Record) {
        // One record activates a merged Part and deactivates what it replaces.
        if let Some(Json::Array(replaced)) = record.get("replaces")
            && record.get("active") == Some(&Json::Bool(true))
        {
            for old in replaced.iter().filter_map(Json::as_str) {
                if let Some(old) = records.get_mut(old) {
                    old.insert("active".into(), false.into());
                    old.insert("merged_into".into(), id.as_str().into());
                    old.shift_remove("stats");
                }
            }
        }
        // One record retires every Part of a batch, itself among them.
        if let Some(Json::Array(retired)) = record.get("retires") {
            for old in retired.iter().filter_map(Json::as_str) {
                if let Some(old) = records.get_mut(old) {
                    old.insert("active".into(), false.into());
                    old.shift_remove("stats");
                }
            }
        }
        let inactive = record.get("active") == Some(&Json::Bool(false));
        let folded = records.entry(id).or_default();
        folded.extend(record);
        if inactive {
            folded.shift_remove("stats");
        }
    }

    fn track(recovery: &RecoveryFile, record: &Record) -> Result<()> {
        let op_id = record.get("op_id").and_then(|id| PyJson(id).unsigned());
        match (op_id, record.get("part_id").and_then(Json::as_str)) {
            (Some(op_id), Some(part_id)) => recovery.add_part(op_id, part_id),
            _ => Ok(()),
        }
    }
}

/// Store Table definitions under their Table names.
#[derive(Debug)]
pub struct Catalog {
    table: SystemTable<CatalogRules>,
    hooks: Hooks,
}

impl Catalog {
    fn is_visible(record: &Record) -> bool {
        record.get("status").and_then(Json::as_str) != Some("failed")
    }

    pub fn records(&mut self) -> Result<&Folded> {
        self.table.records()
    }

    pub fn contains_table(&mut self, name: &str) -> Result<bool> {
        Ok(self.records()?.get(name).is_some_and(Self::is_visible))
    }

    pub fn add_table(
        &mut self,
        table: &str,
        columns: &[(String, String)],
        sort_key: &[String],
        path: &str,
        op_id: u64,
    ) -> Result<()> {
        let columns: Vec<Json> = columns
            .iter()
            .map(|(name, type_name)| json!([name, type_name]))
            .collect();
        self.table.append(record(json!({
            "table": table,
            "columns": columns,
            "sort_key": sort_key,
            "path": path,
            "op_id": op_id,
        })))?;
        self.hooks.hit(Step::TableAdded)
    }
}

/// Store Operations and their latest Status.
#[derive(Debug)]
pub struct OperationLog {
    table: SystemTable<LogRules>,
    commit: Commit,
    hooks: Hooks,
}

impl OperationLog {
    pub fn records(&mut self) -> Result<&Folded> {
        self.table.records()
    }

    pub fn start(
        &mut self,
        op_id: u64,
        table: &str,
        operation: &str,
        source: Option<Json>,
    ) -> Result<()> {
        let mut entry = record(json!({
            "op_id": op_id,
            "table": table,
            "operation": operation,
            "status": "pending",
        }));
        if let Some(source) = source {
            entry.insert("source".into(), source);
        }
        self.table.append(entry)?;
        self.hooks.hit(Step::OperationStarted)
    }

    pub fn set_status(&mut self, op_id: u64, status: &str) -> Result<()> {
        let committed = status == "committed";
        if committed {
            self.hooks.hit(Step::Committing(op_id))?;
            self.commit.before()?;
        }
        self.table
            .append(record(json!({"op_id": op_id, "status": status})))?;
        if committed {
            self.commit.after()?;
        }
        match &self.table.recovery {
            // The commit is durable. An interrupted cleanup can be retried at startup.
            Some(recovery) if committed => match recovery.clear(op_id) {
                Err(error) if error.code == Code::Internal => Ok(()),
                result => result,
            },
            _ => Ok(()),
        }
    }
}

/// Store Parts, their latest active flags, and Sort Key bounds.
///
/// Fold the records to read registry entries. Individual lines contain updates.
#[derive(Debug)]
pub struct PartRegistry {
    table: SystemTable<PartRules>,
    commit: Commit,
    hooks: Hooks,
}

impl PartRegistry {
    pub fn records(&mut self) -> Result<&Folded> {
        self.table.records()
    }

    /// Append a registry line as it is.
    pub fn append(&mut self, record: Record) -> Result<()> {
        self.table.append(record)
    }

    pub fn add_part(
        &mut self,
        part_id: &str,
        table: &str,
        path: &str,
        op_id: u64,
        row_count: u64,
    ) -> Result<()> {
        self.table.append(record(json!({
            "part_id": part_id,
            "table": table,
            "path": path,
            "active": false,
            "stats": null,
            "op_id": op_id,
            "row_count": row_count,
        })))?;
        self.hooks.hit(Step::PartAdded)
    }

    /// Activate the merged `part_id` in place of the `replaced` Active Parts. It is one record,
    /// so neither a reader nor a crash sees both, or neither. The merged Part takes the place of
    /// the first one in the Snapshot order.
    pub(crate) fn replace_parts(
        &mut self,
        part_id: &str,
        replaced: &[String],
        min: &Row,
        max: &Row,
    ) -> Result<()> {
        let records = self.records()?;
        let active = |id: &String| {
            let flag = records.get(id).and_then(|part| part.get("active"));
            flag == Some(&Json::Bool(true))
        };
        let Some(first) = replaced.first().filter(|_| replaced.iter().all(active)) else {
            return Err(Error::validation("Merge inputs are no longer Active Parts"));
        };
        let order = Self::order(first, &records[first]).to_owned();
        self.commit.before()?;
        self.table.append(record(json!({
            "part_id": part_id,
            "active": true,
            "stats": Self::stats(min, max),
            "order": order,
            "replaces": replaced,
        })))?;
        self.commit.after()?;
        self.hooks.hit(Step::PartsReplaced(part_id))
    }

    /// Deactivate Parts that nothing takes the place of. It is one record, so neither a reader nor
    /// a crash sees some of them. Their files stay.
    pub(crate) fn retire_parts(&mut self, parts: &[String]) -> Result<()> {
        let Some(first) = parts.first() else {
            return Ok(());
        };
        self.hooks.hit(Step::RetiringParts(parts.len()))?;
        self.commit.before()?;
        let retired = self.table.append(record(json!({
            "part_id": first,
            "active": false,
            "stats": null,
            "retires": parts,
        })));
        if retired.is_err() {
            self.reload();
        }
        retired?;
        self.commit.after()?;
        self.hooks.hit(Step::PartsRetired(parts.len()))
    }

    /// Where a Part comes in a Snapshot, which orders rows with equal Sort Keys: its own Part
    /// ID, or that of the oldest Part a merged one took the place of.
    fn order<'a>(part_id: &'a str, part: &'a Record) -> &'a str {
        part.get("order").and_then(Json::as_str).unwrap_or(part_id)
    }

    fn stats(min: &Row, max: &Row) -> Json {
        let key = |row: &Row| row.iter().map(Value::to_json).collect::<Vec<_>>();
        json!({"min": key(min), "max": key(max)})
    }

    /// Forget what was folded, after an append that may or may not have reached the file.
    pub(crate) fn reload(&mut self) {
        self.table.records = None;
    }

    /// Activate or deactivate a Part, with the first and last Sort Keys of an active one.
    pub fn set_active(
        &mut self,
        part_id: &str,
        active: bool,
        stats: Option<(&Row, &Row)>,
    ) -> Result<()> {
        let mut entry = record(json!({"part_id": part_id, "active": active}));
        if !active {
            entry.insert("stats".into(), Json::Null);
        } else if let Some((min, max)) = stats {
            entry.insert("stats".into(), Self::stats(min, max));
        }
        self.table.append(entry)?;
        self.hooks.hit(Step::PartActivated(part_id, active))
    }
}

/// Append to System Tables and load their records on demand for queries.
#[derive(Debug)]
pub struct SystemTables {
    pub main: Catalog,
    pub log: OperationLog,
    pub parts: PartRegistry,
    recovery: RecoveryFile,
    streams: StreamStore,
}

impl SystemTables {
    /// The System Tables whose files `open` finds by name.
    fn new(open: impl Fn(&str) -> JsonlFile, commit: Commit, hooks: Hooks) -> Self {
        let recovery = RecoveryFile {
            path: open(RECOVERY_FILENAME).path().to_owned(),
            log: open(LOG_FILENAME),
            parts: open(PARTS_FILENAME),
            remote: match &commit {
                Commit::Publish(owner) => Some(owner.clone()),
                Commit::Local | Commit::Confirm(_) => None,
            },
            hooks: hooks.clone(),
        };
        Self {
            main: Catalog {
                table: SystemTable::new(open(CATALOG_FILENAME), None),
                hooks: hooks.clone(),
            },
            log: OperationLog {
                table: SystemTable::new(recovery.log.clone(), Some(recovery.clone())),
                commit: commit.clone(),
                hooks: hooks.clone(),
            },
            parts: PartRegistry {
                table: SystemTable::new(recovery.parts.clone(), Some(recovery.clone())),
                commit: commit.clone(),
                hooks,
            },
            recovery,
            streams: StreamStore {
                file: open(STREAMS_FILENAME),
                commit,
            },
        }
    }

    /// Whether a data directory has any of the System Tables.
    pub(crate) fn exist(data_dir: &Path) -> bool {
        let system_dir = data_dir.join("_system");
        [
            CATALOG_FILENAME,
            LOG_FILENAME,
            PARTS_FILENAME,
            RECOVERY_FILENAME,
            STREAMS_FILENAME,
        ]
        .iter()
        .any(|name| system_dir.join(name).symlink_metadata().is_ok())
    }

    pub(crate) fn streams(&self) -> &StreamStore {
        &self.streams
    }

    pub fn bootstrap(data_dir: &Path) -> Result<Self> {
        Self::bootstrap_with(data_dir, Hooks::default())
    }

    pub fn bootstrap_with(data_dir: &Path, hooks: Hooks) -> Result<Self> {
        Self::bootstrap_local(data_dir, Commit::Local, hooks)
    }

    /// The System Tables that `owner` publishes, which are empty in a new Database.
    pub(crate) fn bootstrap_published(owner: &Arc<Ownership>, hooks: Hooks) -> Result<Self> {
        let open = |name: &str| JsonlFile::published(owner.clone(), name, hooks.clone());
        let tables = Self::new(open, Commit::Publish(owner.clone()), hooks.clone());
        tables.bootstrap_recovery()?;
        Ok(tables)
    }

    fn bootstrap_recovery(&self) -> Result<()> {
        let tables = [
            &self.main.table.file,
            &self.log.table.file,
            &self.parts.table.file,
        ];
        self.recovery.bootstrap(tables)
    }

    /// The System Tables in a data directory, created if there are none.
    pub(crate) fn bootstrap_local(data_dir: &Path, commit: Commit, hooks: Hooks) -> Result<Self> {
        let system_dir = data_dir.join("_system");
        // Whatever is already there is left to the opening of the System Tables to reject.
        if system_dir.symlink_metadata().is_err() {
            PyPath(&system_dir).mkdir_parents(false)?;
            Directory(data_dir).sync()?;
        }
        let table_paths =
            [CATALOG_FILENAME, LOG_FILENAME, PARTS_FILENAME].map(|name| system_dir.join(name));
        for path in &table_paths {
            match OpenOptions::new().write(true).create_new(true).open(path) {
                Err(error) if error.kind() != io::ErrorKind::AlreadyExists => {
                    return Err(error).at(path);
                }
                _ => {}
            }
        }
        let open = |name: &str| JsonlFile::with_hooks(system_dir.join(name), hooks.clone());
        let tables = Self::new(open, commit, hooks.clone());
        tables.bootstrap_recovery()?;
        Ok(tables)
    }

    /// Resolve tracked Operations at startup while holding the data directory lock.
    pub fn recover(&mut self) -> Result<()> {
        let mut state = self.recovery.read()?;
        if !state.entries().is_empty() {
            self.recover_entries(state.entries(), false)?;
            state.entries_mut().clear();
            self.recovery.write(&state)?;
        }
        Ok(())
    }

    /// Resolve a tracked failed Operation and clear its recovery entry.
    pub fn finish_failed(&mut self, op_id: u64) -> Result<()> {
        let key = op_id.to_string();
        let state = self.recovery.read()?;
        let Some(entry) = state.entries().get(&key) else {
            let status = self.log.records()?.get(&key).and_then(|r| r.get("status"));
            return if status.and_then(Json::as_str) == Some("failed") {
                Ok(())
            } else {
                Err(Self::not_failed(&key))
            };
        };
        let entries = Record::from_iter([(key, entry.clone())]);
        self.recover_entries(&entries, true)?;
        self.recovery.clear(op_id)
    }

    fn not_failed(op_id: &str) -> Error {
        Error::validation(format!("Operation {op_id} must be failed before cleanup"))
    }

    fn recover_entries(&mut self, entries: &Record, require_failed: bool) -> Result<()> {
        let log = self.recovery.log.clone();
        let parts = self.recovery.parts.clone();
        let offset = |value: Option<&Json>| value.and_then(|v| PyJson(v).unsigned()).unwrap_or(0);

        let first = entries.values().map(|entry| offset(entry.get("log"))).min();
        let mut operations = Folded::new();
        for record in log.records_from(first.unwrap_or(0))? {
            let record = record?;
            let op_id = PyJson(record.get("op_id").unwrap_or(&Json::Null)).text();
            if entries.contains_key(&op_id) {
                operations.entry(op_id).or_default().extend(record);
            }
        }
        let status = |operations: &Folded, op_id: &str| {
            operations
                .get(op_id)
                .and_then(|operation| operation.get("status"))
                .and_then(Json::as_str)
                .map(str::to_owned)
        };

        if require_failed
            && let Some(op_id) = entries.keys().next()
            && status(&operations, op_id).as_deref() != Some("failed")
        {
            return Err(Self::not_failed(op_id));
        }

        let mut part_offsets = IndexMap::new();
        for (op_id, entry) in entries {
            if matches!(
                status(&operations, op_id).as_deref(),
                Some("pending" | "failed")
            ) && let Some(tracked) = entry.get("parts").and_then(Json::as_object)
            {
                for (part_id, start) in tracked {
                    part_offsets.insert(part_id.as_str(), offset(Some(start)));
                }
            }
        }
        let mut active = IndexMap::new();
        // Merged Parts that replaced their inputs, which commits their Operation.
        let mut published = HashSet::new();
        if let Some(&first) = part_offsets.values().min() {
            for record in parts.records_from(first)? {
                let record = record?;
                if let Some(part_id) = record.get("part_id").and_then(Json::as_str)
                    && part_offsets.contains_key(part_id)
                    && let Some(flag) = record.get("active")
                {
                    active.insert(part_id.to_owned(), PyJson(flag).truthy());
                    if record.contains_key("replaces") && flag == &Json::Bool(true) {
                        published.insert(part_id.to_owned());
                    }
                }
            }
        }
        active.retain(|part_id, _| !published.contains(part_id));

        for (op_id, operation) in &operations {
            let status = operation.get("status").and_then(Json::as_str);
            let number: u64 = op_id.parse().map_err(|_| Self::not_failed(op_id))?;
            let parts = entries.get(op_id).and_then(|entry| entry.get("parts"));
            if status != Some("committed")
                && parts
                    .and_then(Json::as_object)
                    .is_some_and(|parts| parts.keys().any(|id| published.contains(id)))
            {
                self.log
                    .table
                    .append(record(json!({"op_id": number, "status": "committed"})))?;
                continue;
            }
            if status == Some("pending") {
                self.log
                    .table
                    .append(record(json!({"op_id": number, "status": "failed"})))?;
            }
            if matches!(status, Some("pending" | "failed"))
                && operation.get("operation").and_then(Json::as_str) == Some("create")
            {
                let table = operation.get("table").ok_or_else(|| Error::key("table"))?;
                self.main.table.append(record(
                    json!({"table": table, "op_id": number, "status": "failed"}),
                ))?;
            }
        }
        for (part_id, is_active) in &active {
            if *is_active {
                self.parts.table.append(record(
                    json!({"part_id": part_id, "active": false, "stats": null}),
                ))?;
            }
        }

        // A previous process may have died after writing a complete line but before syncing it.
        for file in [&log, &parts] {
            file.sync()?;
        }
        Ok(())
    }

    pub fn next_op_id(&self) -> Result<u64> {
        Ok(self.recovery.read()?.counter("next_op_id"))
    }

    pub fn next_part_id(&self) -> Result<String> {
        let next_id = self.recovery.read()?.counter("next_part_id");
        if next_id >= 10u64.pow(PART_ID_WIDTH as u32) {
            return Err(Error::validation("Part ID sequence exhausted"));
        }
        Ok(format!("{next_id:0PART_ID_WIDTH$}"))
    }

    /// The IDs of the Operations that still have a recovery entry.
    pub fn tracked_ops(&self) -> Result<Vec<String>> {
        Ok(self.recovery.read()?.entries().keys().cloned().collect())
    }

    pub fn pending_ops(&mut self) -> Result<Vec<Record>> {
        Ok(self
            .log
            .records()?
            .values()
            .filter(|record| record.get("status").and_then(Json::as_str) == Some("pending"))
            .cloned()
            .collect())
    }

    /// List visible Tables after recovery, between Operations.
    pub fn committed_tables(&mut self) -> Result<Vec<Record>> {
        Ok(self
            .main
            .records()?
            .values()
            .filter(|record| Catalog::is_visible(record))
            .cloned()
            .collect())
    }

    pub fn parts_for_op(&mut self, op_id: u64) -> Result<Vec<Record>> {
        Ok(self
            .parts
            .records()?
            .values()
            .filter(|record| {
                record.get("op_id").and_then(|id| PyJson(id).unsigned()) == Some(op_id)
            })
            .cloned()
            .collect())
    }

    /// The Table's Active Parts in Snapshot order: by Part ID, with a merged Part where the
    /// first Part it replaced was.
    pub fn active_parts(&mut self, table: &str) -> Result<Vec<Record>> {
        let mut parts: Vec<_> = self
            .parts
            .records()?
            .iter()
            .filter(|(_, record)| {
                record.get("table").and_then(Json::as_str) == Some(table)
                    && record.get("active") == Some(&Json::Bool(true))
            })
            .collect();
        parts.sort_by(|(a, left), (b, right)| {
            (PartRegistry::order(a, left), a).cmp(&(PartRegistry::order(b, right), b))
        });
        Ok(parts
            .into_iter()
            .map(|(_, record)| record.clone())
            .collect())
    }
}
