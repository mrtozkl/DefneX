use std::collections::{BTreeMap, HashMap};

use async_trait::async_trait;
use chrono::{NaiveDate, NaiveDateTime};

use replicator_core::{
    CanonicalValue, CdcEvent, ChangeOp, EngineKind, EntityRef, RecordKey, ReplicatorError, Result,
    SourcePosition,
};

/// A single row from Oracle `V$LOGMNR_CONTENTS`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogMinerRow {
    pub scn: u64,
    pub commit_scn: Option<u64>,
    pub timestamp_micros: Option<i64>,
    pub xid: String,
    pub operation_code: i32,
    pub operation: String,
    pub seg_owner: Option<String>,
    pub table_name: Option<String>,
    pub sql_redo: Option<String>,
    pub sql_undo: Option<String>,
    pub csf: u8,
    pub rs_id: String,
    pub ssn: u64,
}

/// Stream of Oracle LogMiner rows for live polling or deterministic test harnesses.
#[async_trait]
pub trait OracleLogMinerRowStream: Send + Sync {
    async fn next_rows(&mut self, start_scn: u64) -> Result<Option<Vec<LogMinerRow>>>;
}

/// Reassembles multi-row `CSF = 1` LogMiner `SQL_REDO` / `SQL_UNDO` fragments.
#[derive(Debug, Default)]
pub struct CsfReassembler {
    pending: Option<LogMinerRow>,
    pending_fragments: Vec<LogMinerRow>,
    replay_idx: usize,
}

impl CsfReassembler {
    pub fn new() -> Self {
        Self {
            pending: None,
            pending_fragments: Vec::new(),
            replay_idx: 0,
        }
    }

    /// Marks the start of a new poll batch so re-polled `CSF = 1` fragments can be deduplicated.
    pub fn begin_poll(&mut self) {
        self.replay_idx = 0;
    }

    /// Returns the `SCN` of the earliest incomplete `CSF = 1` fragment, if any.
    pub fn pending_scn(&self) -> Option<u64> {
        self.pending.as_ref().map(|r| r.scn)
    }

    pub fn push(&mut self, row: LogMinerRow) -> Option<LogMinerRow> {
        if let Some(acc) = &self.pending {
            if (row.scn, row.rs_id.as_str(), row.ssn) < (acc.scn, acc.rs_id.as_str(), acc.ssn) {
                // Re-polled row strictly earlier than the pending CSF=1 fragment; already processed.
                return None;
            }
        }

        if self.replay_idx < self.pending_fragments.len() {
            if self.pending_fragments[self.replay_idx] == row {
                self.replay_idx += 1;
                return None;
            }
            // Stream did not replay earlier fragments (e.g., cursor-based continuation);
            // stop matching against prior fragments and append directly.
            self.replay_idx = self.pending_fragments.len();
        }

        if let Some(mut acc) = self.pending.take() {
            let is_cont = row.csf == 1;
            if is_cont {
                self.pending_fragments.push(row.clone());
                self.replay_idx = self.pending_fragments.len();
            } else {
                self.pending_fragments.clear();
                self.replay_idx = 0;
            }

            if let Some(redo_part) = row.sql_redo {
                match &mut acc.sql_redo {
                    Some(existing) => existing.push_str(&redo_part),
                    None => acc.sql_redo = Some(redo_part),
                }
            }
            if let Some(undo_part) = row.sql_undo {
                match &mut acc.sql_undo {
                    Some(existing) => existing.push_str(&undo_part),
                    None => acc.sql_undo = Some(undo_part),
                }
            }
            acc.csf = row.csf;
            if is_cont {
                self.pending = Some(acc);
                None
            } else {
                Some(acc)
            }
        } else if row.csf == 1 {
            self.pending_fragments.clear();
            self.pending_fragments.push(row.clone());
            self.replay_idx = 1;
            self.pending = Some(row);
            None
        } else {
            Some(row)
        }
    }

    pub fn flush_pending(&mut self) -> Option<LogMinerRow> {
        self.pending_fragments.clear();
        self.replay_idx = 0;
        self.pending.take()
    }
}

/// Parsed Oracle LogMiner `SQL_REDO` statement.
#[derive(Debug, Clone, PartialEq)]
pub enum ParsedSqlRedo {
    Insert {
        entity: EntityRef,
        values: BTreeMap<String, CanonicalValue>,
    },
    Update {
        entity: EntityRef,
        set_values: BTreeMap<String, CanonicalValue>,
        where_values: BTreeMap<String, CanonicalValue>,
    },
    Delete {
        entity: EntityRef,
        where_values: BTreeMap<String, CanonicalValue>,
    },
}

/// Pure-Rust parser for Oracle LogMiner `SQL_REDO` (`INSERT`, `UPDATE`, `DELETE`).
pub struct SqlRedoParser;

impl SqlRedoParser {
    pub fn parse(sql: &str) -> Result<ParsedSqlRedo> {
        let mut p = RedoScanner::new(sql.trim().trim_end_matches(';').trim());
        let kw = p.read_keyword()?;
        match kw.as_str() {
            "INSERT" => {
                p.expect_keyword("INTO")?;
                let entity = p.read_qualified_ident()?;
                p.skip_ws();
                let mut cols: Option<Vec<String>> = None;
                if p.peek_char() == Some('(') {
                    cols = Some(p.read_paren_ident_list()?);
                }
                p.expect_keyword("VALUES")?;
                let vals = p.read_paren_value_list()?;
                let mut map = BTreeMap::new();
                if let Some(col_names) = cols {
                    for (idx, val) in vals.into_iter().enumerate() {
                        let name = col_names
                            .get(idx)
                            .cloned()
                            .unwrap_or_else(|| format!("COL_{idx}"));
                        map.insert(name, val);
                    }
                } else {
                    for (idx, val) in vals.into_iter().enumerate() {
                        map.insert(format!("COL_{idx}"), val);
                    }
                }
                Ok(ParsedSqlRedo::Insert {
                    entity,
                    values: map,
                })
            }
            "UPDATE" => {
                let entity = p.read_qualified_ident()?;
                p.expect_keyword("SET")?;
                let set_values = p.read_set_assignments()?;
                p.skip_ws();
                let where_values = if p.try_keyword("WHERE") {
                    p.read_where_predicates()?
                } else {
                    BTreeMap::new()
                };
                Ok(ParsedSqlRedo::Update {
                    entity,
                    set_values,
                    where_values,
                })
            }
            "DELETE" => {
                let _ = p.try_keyword("FROM");
                let entity = p.read_qualified_ident()?;
                p.skip_ws();
                let where_values = if p.try_keyword("WHERE") {
                    p.read_where_predicates()?
                } else {
                    BTreeMap::new()
                };
                Ok(ParsedSqlRedo::Delete {
                    entity,
                    where_values,
                })
            }
            other => Err(ReplicatorError::protocol(format!(
                "unsupported Oracle SQL_REDO statement starting with '{other}': '{sql}'"
            ))),
        }
    }
}

/// Buffers uncommitted Oracle DML per `XID` until `COMMIT` (`OPERATION_CODE = 7`),
/// discards on `ROLLBACK` (`36`), and tracks `min_active_scn`.
pub struct XidTransactionBuffer {
    active_txs: HashMap<String, ActiveTx>,
    pk_map: HashMap<(Option<String>, String), Vec<String>>,
}

#[derive(Debug, Clone)]
struct ActiveTx {
    first_scn: u64,
    ops: Vec<LogMinerRow>,
}

impl Default for XidTransactionBuffer {
    fn default() -> Self {
        Self::new()
    }
}

impl XidTransactionBuffer {
    pub fn new() -> Self {
        Self {
            active_txs: HashMap::new(),
            pk_map: HashMap::new(),
        }
    }

    pub fn set_table_keys(
        &mut self,
        owner: Option<String>,
        table: String,
        key_columns: Vec<String>,
    ) {
        let norm_owner = owner.map(|s| s.to_ascii_uppercase());
        self.pk_map
            .insert((norm_owner, table.to_ascii_uppercase()), key_columns);
    }

    pub fn active_tx_count(&self) -> usize {
        self.active_txs.len()
    }

    pub fn min_active_scn(&self, fallback_scn: u64) -> u64 {
        self.active_txs
            .values()
            .map(|tx| tx.first_scn)
            .min()
            .unwrap_or(fallback_scn)
    }

    /// Use the COMMIT redo record to order transactions, even when multiple
    /// transactions share a commit SCN or their DML positions interleave.
    pub(super) fn committed_rows(
        &mut self,
        mut row: LogMinerRow,
        checkpoint: Option<&SourcePosition>,
        seq: &mut u64,
        require_catalog: bool,
    ) -> Result<Vec<CdcEvent>> {
        let scn = row.commit_scn.filter(|v| *v > 0).unwrap_or(row.scn);
        row.commit_scn = Some(scn);
        let marker = format!("commit:{}", row.rs_id);
        let ssn = row.ssn;
        if let Some(SourcePosition::OracleScn {
            commit_scn,
            rs_id,
            ssn: old_ssn,
            ..
        }) = checkpoint
        {
            if (scn, marker.as_str(), ssn) <= (*commit_scn, rs_id.as_str(), *old_ssn) {
                self.active_txs.remove(&row.xid);
                return Ok(Vec::new());
            }
        }
        let mut events = self.process_row(row, None, seq)?;
        for event in &mut events {
            let pk = self.lookup_pk(&event.entity);
            if (require_catalog && pk.is_none())
                || event.key.fields.is_empty()
                || pk.is_some_and(|cols| cols.iter().any(|c| !event.key.fields.contains_key(c)))
                || event
                    .key
                    .fields
                    .values()
                    .any(|v| matches!(v, CanonicalValue::Null))
            {
                return Err(ReplicatorError::protocol(
                    "incomplete Oracle primary key in redo",
                ));
            }
            if let ChangeOp::Update { before, .. } = &event.op {
                for (col, value) in &event.key.fields {
                    let original = before.as_ref().and_then(|old| {
                        old.iter()
                            .find(|(k, _)| k.eq_ignore_ascii_case(col))
                            .map(|(_, v)| v)
                    });
                    if original != Some(value) {
                        return Err(ReplicatorError::fatal(
                            "Oracle key change or missing before image requires reconciliation",
                        ));
                    }
                }
            }
            if let SourcePosition::OracleScn {
                rs_id,
                ssn: operation,
                ..
            } = &mut event.position
            {
                rs_id.clone_from(&marker);
                *operation = ssn;
            }
        }
        Ok(events)
    }

    pub fn process_row(
        &mut self,
        row: LogMinerRow,
        checkpoint: Option<&SourcePosition>,
        seq_in_stream: &mut u64,
    ) -> Result<Vec<CdcEvent>> {
        match row.operation_code {
            // INSERT (1), DELETE (2), UPDATE (3)
            1..=3 => {
                let entry = self
                    .active_txs
                    .entry(row.xid.clone())
                    .or_insert_with(|| ActiveTx {
                        first_scn: row.scn,
                        ops: Vec::new(),
                    });
                if row.scn < entry.first_scn {
                    entry.first_scn = row.scn;
                }
                entry.ops.push(row);
                Ok(Vec::new())
            }
            // COMMIT (7)
            7 => {
                let Some(tx) = self.active_txs.remove(&row.xid) else {
                    return Ok(Vec::new());
                };
                let commit_scn = row.commit_scn.unwrap_or(row.scn);
                // A batch can checkpoint between two operations of this commit.
                // Retain its first redo record until a later commit advances the floor.
                let min_active = self.min_active_scn(commit_scn).min(tx.first_scn);
                let mut events = Vec::with_capacity(tx.ops.len());

                let cp = match checkpoint {
                    Some(SourcePosition::OracleScn {
                        commit_scn: cp_scn,
                        rs_id: cp_rs,
                        ssn: cp_ssn,
                        ..
                    }) => Some((*cp_scn, cp_rs.as_str(), *cp_ssn)),
                    Some(other) => {
                        return Err(ReplicatorError::config(format!(
                            "OracleLogMiner expected OracleScn checkpoint, got {}",
                            other.engine()
                        )));
                    }
                    None => None,
                };

                for dml_row in tx.ops {
                    if let Some((cp_scn, cp_rs, cp_ssn)) = cp {
                        if (commit_scn, dml_row.rs_id.as_str(), dml_row.ssn)
                            <= (cp_scn, cp_rs, cp_ssn)
                        {
                            continue;
                        }
                    }

                    let Some(sql_redo) = dml_row.sql_redo.as_deref() else {
                        continue;
                    };
                    let parsed = SqlRedoParser::parse(sql_redo)?;
                    let event_time = dml_row.timestamp_micros.or(row.timestamp_micros);

                    let (entity, key, op) = match parsed {
                        ParsedSqlRedo::Insert { entity, values } => {
                            let resolved_entity = resolve_oracle_entity(
                                &entity,
                                &dml_row.seg_owner,
                                &dml_row.table_name,
                            );
                            let pk_cols = self.lookup_pk(&resolved_entity);
                            let key = extract_oracle_key(pk_cols, &values, None);
                            (resolved_entity, key, ChangeOp::Insert { after: values })
                        }
                        ParsedSqlRedo::Update {
                            entity,
                            set_values,
                            where_values,
                        } => {
                            let resolved_entity = resolve_oracle_entity(
                                &entity,
                                &dml_row.seg_owner,
                                &dml_row.table_name,
                            );
                            let mut after = where_values.clone();
                            for (k, v) in set_values {
                                after.insert(k, v);
                            }
                            let pk_cols = self.lookup_pk(&resolved_entity);
                            let key = extract_oracle_key(pk_cols, &after, Some(&where_values));
                            (
                                resolved_entity,
                                key,
                                ChangeOp::Update {
                                    before: (!where_values.is_empty()).then_some(where_values),
                                    after,
                                    unset_fields: Vec::new(),
                                    is_partial_diff: false,
                                },
                            )
                        }
                        ParsedSqlRedo::Delete {
                            entity,
                            where_values,
                        } => {
                            let resolved_entity = resolve_oracle_entity(
                                &entity,
                                &dml_row.seg_owner,
                                &dml_row.table_name,
                            );
                            let pk_cols = self.lookup_pk(&resolved_entity);
                            let key =
                                extract_oracle_key(pk_cols, &where_values, Some(&where_values));
                            (
                                resolved_entity,
                                key,
                                ChangeOp::Delete {
                                    before: (!where_values.is_empty()).then_some(where_values),
                                },
                            )
                        }
                    };

                    *seq_in_stream += 1;
                    events.push(
                        CdcEvent {
                            seq_in_stream: *seq_in_stream,
                            engine: EngineKind::Oracle,
                            entity,
                            key,
                            op,
                            position: SourcePosition::OracleScn {
                                commit_scn,
                                min_active_scn: min_active,
                                rs_id: dml_row.rs_id,
                                ssn: dml_row.ssn,
                            },
                            event_time_micros: event_time,
                            approx_bytes: 0,
                        }
                        .with_computed_size(),
                    );
                }

                Ok(events)
            }
            // ROLLBACK (36)
            36 => {
                self.active_txs.remove(&row.xid);
                Ok(Vec::new())
            }
            // START (6), DDL (5), INTERNAL, etc.
            _ => Ok(Vec::new()),
        }
    }

    fn lookup_pk(&self, entity: &EntityRef) -> Option<&[String]> {
        let key = (
            entity.namespace.as_ref().map(|s| s.to_ascii_uppercase()),
            entity.name.to_ascii_uppercase(),
        );
        self.pk_map.get(&key).map(Vec::as_slice)
    }
}

fn resolve_oracle_entity(
    parsed: &EntityRef,
    seg_owner: &Option<String>,
    table_name: &Option<String>,
) -> EntityRef {
    let ns = parsed.namespace.clone().or_else(|| seg_owner.clone());
    let name = if parsed.name.is_empty() {
        table_name.clone().unwrap_or_default()
    } else {
        parsed.name.clone()
    };
    EntityRef::new(ns, name)
}

fn extract_oracle_key(
    pk_cols: Option<&[String]>,
    row: &BTreeMap<String, CanonicalValue>,
    where_fallback: Option<&BTreeMap<String, CanonicalValue>>,
) -> RecordKey {
    let mut fields = BTreeMap::new();
    if let Some(pks) = pk_cols {
        for pk in pks {
            if let Some((_, v)) = row.iter().find(|(k, _)| k.eq_ignore_ascii_case(pk)) {
                fields.insert(pk.clone(), v.clone());
            } else if let Some(wf) = where_fallback {
                if let Some((_, v)) = wf.iter().find(|(k, _)| k.eq_ignore_ascii_case(pk)) {
                    fields.insert(pk.clone(), v.clone());
                }
            }
        }
    }
    if fields.is_empty() {
        if let Some(wf) = where_fallback {
            if !wf.is_empty() {
                if let Some((k, v)) = wf.iter().find(|(c, _)| c.eq_ignore_ascii_case("id")) {
                    fields.insert(k.clone(), v.clone());
                } else {
                    fields = wf.clone();
                }
            }
        } else if let Some((k, v)) = row.iter().find(|(c, _)| c.eq_ignore_ascii_case("id")) {
            fields.insert(k.clone(), v.clone());
        }
    }
    RecordKey::from_fields(fields)
}

struct RedoScanner<'a> {
    s: &'a str,
    pos: usize,
}

impl<'a> RedoScanner<'a> {
    fn new(s: &'a str) -> Self {
        Self { s, pos: 0 }
    }

    fn rest(&self) -> &'a str {
        &self.s[self.pos..]
    }

    fn peek_char(&self) -> Option<char> {
        self.rest().chars().next()
    }

    fn skip_ws(&mut self) {
        while let Some(ch) = self.peek_char() {
            if ch.is_whitespace() {
                self.pos += ch.len_utf8();
            } else {
                break;
            }
        }
    }

    fn expect_char(&mut self, target: char) -> Result<()> {
        self.skip_ws();
        match self.peek_char() {
            Some(ch) if ch == target => {
                self.pos += ch.len_utf8();
                Ok(())
            }
            other => Err(ReplicatorError::protocol(format!(
                "expected '{target}' in SQL_REDO near '{}', got {other:?}",
                &self.rest()[..self.rest().len().min(32)]
            ))),
        }
    }

    fn read_keyword(&mut self) -> Result<String> {
        self.skip_ws();
        let start = self.pos;
        while let Some(ch) = self.peek_char() {
            if ch.is_ascii_alphanumeric() || ch == '_' {
                self.pos += ch.len_utf8();
            } else {
                break;
            }
        }
        if self.pos == start {
            return Err(ReplicatorError::protocol(format!(
                "expected keyword in SQL_REDO near '{}'",
                &self.rest()[..self.rest().len().min(32)]
            )));
        }
        Ok(self.s[start..self.pos].to_ascii_uppercase())
    }

    fn try_keyword(&mut self, kw: &str) -> bool {
        self.skip_ws();
        let saved = self.pos;
        if let Ok(read) = self.read_keyword() {
            if read == kw {
                return true;
            }
        }
        self.pos = saved;
        false
    }

    fn expect_keyword(&mut self, kw: &str) -> Result<()> {
        let got = self.read_keyword()?;
        if got != kw {
            return Err(ReplicatorError::protocol(format!(
                "expected keyword '{kw}' in SQL_REDO, got '{got}'"
            )));
        }
        Ok(())
    }

    fn read_ident(&mut self) -> Result<String> {
        self.skip_ws();
        if self.peek_char() == Some('"') {
            self.pos += 1;
            let mut ident = String::new();
            while let Some(ch) = self.peek_char() {
                self.pos += ch.len_utf8();
                if ch == '"' {
                    if self.peek_char() == Some('"') {
                        self.pos += 1;
                        ident.push('"');
                    } else {
                        return Ok(ident);
                    }
                } else {
                    ident.push(ch);
                }
            }
            Err(ReplicatorError::protocol(
                "unterminated quoted identifier in SQL_REDO",
            ))
        } else {
            let start = self.pos;
            while let Some(ch) = self.peek_char() {
                if ch.is_ascii_alphanumeric() || ch == '_' || ch == '$' || ch == '#' {
                    self.pos += ch.len_utf8();
                } else {
                    break;
                }
            }
            if self.pos == start {
                return Err(ReplicatorError::protocol(format!(
                    "expected identifier in SQL_REDO near '{}'",
                    &self.rest()[..self.rest().len().min(32)]
                )));
            }
            Ok(self.s[start..self.pos].to_string())
        }
    }

    fn read_qualified_ident(&mut self) -> Result<EntityRef> {
        let first = self.read_ident()?;
        self.skip_ws();
        if self.peek_char() == Some('.') {
            self.pos += 1;
            let second = self.read_ident()?;
            Ok(EntityRef::new(Some(first), second))
        } else {
            Ok(EntityRef::new(None::<String>, first))
        }
    }

    fn read_paren_ident_list(&mut self) -> Result<Vec<String>> {
        self.expect_char('(')?;
        let mut cols = Vec::new();
        loop {
            self.skip_ws();
            if self.peek_char() == Some(')') {
                self.pos += 1;
                break;
            }
            cols.push(self.read_ident()?);
            self.skip_ws();
            match self.peek_char() {
                Some(',') => self.pos += 1,
                Some(')') => {
                    self.pos += 1;
                    break;
                }
                other => {
                    return Err(ReplicatorError::protocol(format!(
                        "expected ',' or ')' in column list, got {other:?}"
                    )));
                }
            }
        }
        Ok(cols)
    }

    fn read_paren_value_list(&mut self) -> Result<Vec<CanonicalValue>> {
        self.expect_char('(')?;
        let mut vals = Vec::new();
        loop {
            self.skip_ws();
            if self.peek_char() == Some(')') {
                self.pos += 1;
                break;
            }
            vals.push(self.read_value()?);
            self.skip_ws();
            match self.peek_char() {
                Some(',') => self.pos += 1,
                Some(')') => {
                    self.pos += 1;
                    break;
                }
                other => {
                    return Err(ReplicatorError::protocol(format!(
                        "expected ',' or ')' in VALUES list, got {other:?}"
                    )));
                }
            }
        }
        Ok(vals)
    }

    fn read_set_assignments(&mut self) -> Result<BTreeMap<String, CanonicalValue>> {
        let mut map = BTreeMap::new();
        loop {
            let col = self.read_ident()?;
            self.expect_char('=')?;
            let val = self.read_value()?;
            map.insert(col, val);
            self.skip_ws();
            if self.peek_char() == Some(',') {
                self.pos += 1;
            } else {
                break;
            }
        }
        Ok(map)
    }

    fn read_where_predicates(&mut self) -> Result<BTreeMap<String, CanonicalValue>> {
        let mut map = BTreeMap::new();
        loop {
            self.skip_ws();
            if self.rest().is_empty() {
                break;
            }
            let col = self.read_ident()?;
            self.skip_ws();
            let val = if self.peek_char() == Some('=') {
                self.pos += 1;
                self.read_value()?
            } else if self.try_keyword("IS") {
                if self.try_keyword("NULL") {
                    CanonicalValue::Null
                } else {
                    return Err(ReplicatorError::protocol(
                        "expected NULL after IS in SQL_REDO WHERE",
                    ));
                }
            } else {
                return Err(ReplicatorError::protocol(format!(
                    "expected '=' or 'IS NULL' in SQL_REDO WHERE near '{}'",
                    &self.rest()[..self.rest().len().min(32)]
                )));
            };

            if !col.eq_ignore_ascii_case("ROWID") {
                map.insert(col, val);
            }

            if !self.try_keyword("AND") {
                break;
            }
        }
        Ok(map)
    }

    fn read_single_quoted_string(&mut self) -> Result<String> {
        self.expect_char('\'')?;
        let mut out = String::new();
        while let Some(ch) = self.peek_char() {
            self.pos += ch.len_utf8();
            if ch == '\'' {
                if self.peek_char() == Some('\'') {
                    self.pos += 1;
                    out.push('\'');
                } else {
                    return Ok(out);
                }
            } else {
                out.push(ch);
            }
        }
        Err(ReplicatorError::protocol(
            "unterminated single-quoted string in SQL_REDO",
        ))
    }

    fn read_value(&mut self) -> Result<CanonicalValue> {
        self.skip_ws();
        if self.peek_char() == Some('\'') {
            let s = self.read_single_quoted_string()?;
            return Ok(CanonicalValue::String(s));
        }

        // Numeric literal (including optional leading +/-)
        if let Some(ch) = self.peek_char() {
            if ch.is_ascii_digit() || ch == '-' || ch == '+' {
                let start = self.pos;
                self.pos += ch.len_utf8();
                let mut is_decimal = false;
                while let Some(c) = self.peek_char() {
                    if c.is_ascii_digit() {
                        self.pos += 1;
                    } else if c == '.' || c == 'e' || c == 'E' {
                        is_decimal = true;
                        self.pos += 1;
                        if (c == 'e' || c == 'E') && matches!(self.peek_char(), Some('+' | '-')) {
                            self.pos += 1;
                        }
                    } else {
                        break;
                    }
                }
                let raw = &self.s[start..self.pos];
                if !is_decimal {
                    if let Ok(i) = raw.parse::<i64>() {
                        return Ok(CanonicalValue::Int64(i));
                    }
                }
                return Ok(CanonicalValue::Decimal(raw.to_string()));
            }
        }

        let ident = self.read_keyword()?;
        self.skip_ws();
        if self.peek_char() != Some('(') {
            if ident == "NULL" {
                return Ok(CanonicalValue::Null);
            }
            return Ok(CanonicalValue::String(ident));
        }

        // Function call
        let args = self.read_function_args()?;
        match ident.as_str() {
            "HEXTORAW" => {
                let hex = args.first().map(String::as_str).unwrap_or("");
                let bytes = decode_hex(hex).ok_or_else(|| {
                    ReplicatorError::protocol(format!("invalid HEXTORAW hex '{hex}'"))
                })?;
                Ok(CanonicalValue::Bytes(bytes))
            }
            "TO_DATE" => {
                let date_str = args.first().map(String::as_str).unwrap_or("");
                Ok(parse_oracle_to_date(date_str))
            }
            "TO_TIMESTAMP" | "TO_TIMESTAMP_TZ" => {
                let ts_str = args.first().map(String::as_str).unwrap_or("");
                Ok(parse_oracle_to_timestamp(ts_str))
            }
            "EMPTY_CLOB" => Ok(CanonicalValue::String(String::new())),
            "EMPTY_BLOB" => Ok(CanonicalValue::Bytes(Vec::new())),
            "UNISTR" => Ok(CanonicalValue::String(
                args.into_iter().next().unwrap_or_default(),
            )),
            _ => Ok(CanonicalValue::String(
                args.into_iter().next().unwrap_or_default(),
            )),
        }
    }

    fn read_function_args(&mut self) -> Result<Vec<String>> {
        self.expect_char('(')?;
        let mut args = Vec::new();
        loop {
            self.skip_ws();
            if self.peek_char() == Some(')') {
                self.pos += 1;
                break;
            }
            if self.peek_char() == Some('\'') {
                args.push(self.read_single_quoted_string()?);
            } else {
                let start = self.pos;
                while let Some(ch) = self.peek_char() {
                    if ch == ',' || ch == ')' {
                        break;
                    }
                    self.pos += ch.len_utf8();
                }
                args.push(self.s[start..self.pos].trim().to_string());
            }
            self.skip_ws();
            match self.peek_char() {
                Some(',') => self.pos += 1,
                Some(')') => {
                    self.pos += 1;
                    break;
                }
                other => {
                    return Err(ReplicatorError::protocol(format!(
                        "expected ',' or ')' in function args, got {other:?}"
                    )));
                }
            }
        }
        Ok(args)
    }
}

fn decode_hex(hex: &str) -> Option<Vec<u8>> {
    let trimmed = hex.trim();
    if !trimmed.len().is_multiple_of(2) {
        return None;
    }
    let mut out = Vec::with_capacity(trimmed.len() / 2);
    for pair in trimmed.as_bytes().as_chunks::<2>().0 {
        let hi = (pair[0] as char).to_digit(16)?;
        let lo = (pair[1] as char).to_digit(16)?;
        out.push(((hi << 4) | lo) as u8);
    }
    Some(out)
}

fn parse_oracle_to_date(raw: &str) -> CanonicalValue {
    let trimmed = raw.trim();
    for fmt in [
        "%Y-%m-%d %H:%M:%S",
        "%Y/%m/%d %H:%M:%S",
        "%d-%b-%Y %H:%M:%S",
    ] {
        if let Ok(ndt) = NaiveDateTime::parse_from_str(trimmed, fmt) {
            if ndt.time() == chrono::NaiveTime::MIN {
                return CanonicalValue::Date(ndt.date().format("%Y-%m-%d").to_string());
            }
            return CanonicalValue::TimestampMicros {
                micros_utc: ndt.and_utc().timestamp_micros(),
                tz_offset_secs: None,
            };
        }
    }
    for fmt in ["%Y-%m-%d", "%d-%b-%Y", "%d-%b-%y"] {
        if let Ok(d) = NaiveDate::parse_from_str(trimmed, fmt) {
            return CanonicalValue::Date(d.format("%Y-%m-%d").to_string());
        }
    }
    CanonicalValue::Date(trimmed.to_string())
}

fn parse_oracle_to_timestamp(raw: &str) -> CanonicalValue {
    let trimmed = raw.trim();
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(trimmed) {
        return CanonicalValue::TimestampMicros {
            micros_utc: dt.timestamp_micros(),
            tz_offset_secs: Some(dt.offset().local_minus_utc()),
        };
    }
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f %:z",
        "%Y-%m-%d %H:%M:%S %:z",
        "%Y-%m-%d %H:%M:%S%.f %z",
        "%Y-%m-%d %H:%M:%S %z",
    ] {
        if let Ok(dt) = chrono::DateTime::parse_from_str(trimmed, fmt) {
            return CanonicalValue::TimestampMicros {
                micros_utc: dt.timestamp_micros(),
                tz_offset_secs: Some(dt.offset().local_minus_utc()),
            };
        }
    }
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S",
    ] {
        if let Ok(ndt) = NaiveDateTime::parse_from_str(trimmed, fmt) {
            return CanonicalValue::TimestampMicros {
                micros_utc: ndt.and_utc().timestamp_micros(),
                tz_offset_secs: None,
            };
        }
    }
    CanonicalValue::String(trimmed.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sql_redo_parser_handles_insert_update_delete_and_oracle_functions() {
        let ins = SqlRedoParser::parse(
            r#"insert into "HR"."EMP"("ID","NAME","RAW_COL","CREATED","UPDATED","NOTE") values (101,'O''Reilly',HEXTORAW('deadbeef'),TO_DATE('2024-03-15', 'YYYY-MM-DD'),TO_TIMESTAMP('2024-03-15 14:30:00.123456', 'YYYY-MM-DD HH24:MI:SS.FF'),NULL);"#,
        )
        .unwrap();
        match ins {
            ParsedSqlRedo::Insert { entity, values } => {
                assert_eq!(entity, EntityRef::new(Some("HR"), "EMP"));
                assert_eq!(values.get("ID"), Some(&CanonicalValue::Int64(101)));
                assert_eq!(
                    values.get("NAME"),
                    Some(&CanonicalValue::String("O'Reilly".to_string()))
                );
                assert_eq!(
                    values.get("RAW_COL"),
                    Some(&CanonicalValue::Bytes(vec![0xde, 0xad, 0xbe, 0xef]))
                );
                assert_eq!(
                    values.get("CREATED"),
                    Some(&CanonicalValue::Date("2024-03-15".to_string()))
                );
                assert!(matches!(
                    values.get("UPDATED"),
                    Some(CanonicalValue::TimestampMicros { .. })
                ));
                assert_eq!(values.get("NOTE"), Some(&CanonicalValue::Null));
            }
            _ => panic!("expected Insert"),
        }

        let upd = SqlRedoParser::parse(
            r#"update "HR"."EMP" set "NAME" = 'Ada' where "ID" = 101 and "OLD_NULL" IS NULL and ROWID = 'AAAR3qAAEAAAACHAAA';"#,
        )
        .unwrap();
        match upd {
            ParsedSqlRedo::Update {
                set_values,
                where_values,
                ..
            } => {
                assert_eq!(
                    set_values.get("NAME"),
                    Some(&CanonicalValue::String("Ada".to_string()))
                );
                assert_eq!(where_values.get("ID"), Some(&CanonicalValue::Int64(101)));
                assert_eq!(where_values.get("OLD_NULL"), Some(&CanonicalValue::Null));
                assert!(!where_values.contains_key("ROWID"));
            }
            _ => panic!("expected Update"),
        }
    }

    #[test]
    fn csf_reassembly_and_xid_commit_rollback_work() {
        let mut csf = CsfReassembler::new();
        let r1 = LogMinerRow {
            scn: 100,
            commit_scn: None,
            timestamp_micros: None,
            xid: "TX1".to_string(),
            operation_code: 1,
            operation: "INSERT".to_string(),
            seg_owner: Some("HR".to_string()),
            table_name: Some("EMP".to_string()),
            sql_redo: Some("insert into \"HR\".\"EMP\"(\"ID\",\"NAME\") ".to_string()),
            sql_undo: None,
            csf: 1,
            rs_id: "0x01".to_string(),
            ssn: 1,
        };
        let r2 = LogMinerRow {
            scn: 100,
            commit_scn: None,
            timestamp_micros: None,
            xid: "TX1".to_string(),
            operation_code: 1,
            operation: "INSERT".to_string(),
            seg_owner: Some("HR".to_string()),
            table_name: Some("EMP".to_string()),
            sql_redo: Some("values (1,'Grace');".to_string()),
            sql_undo: None,
            csf: 0,
            rs_id: "0x01".to_string(),
            ssn: 1,
        };
        assert!(csf.push(r1).is_none());
        let full = csf.push(r2).unwrap();

        let mut buf = XidTransactionBuffer::new();
        buf.set_table_keys(
            Some("HR".to_string()),
            "EMP".to_string(),
            vec!["ID".to_string()],
        );
        let mut seq = 0;

        // Open TX2 at SCN 90 (will rollback)
        let tx2_ins = LogMinerRow {
            scn: 90,
            xid: "TX2".to_string(),
            sql_redo: Some(
                "insert into \"HR\".\"EMP\"(\"ID\",\"NAME\") values (2,'Temp');".to_string(),
            ),
            ..full.clone()
        };
        assert!(buf.process_row(tx2_ins, None, &mut seq).unwrap().is_empty());
        assert!(buf.process_row(full, None, &mut seq).unwrap().is_empty());
        assert_eq!(buf.min_active_scn(999), 90);

        // Commit TX1 at SCN 110 while TX2 is still open -> min_active_scn remains 90!
        let tx1_commit = LogMinerRow {
            scn: 110,
            commit_scn: Some(110),
            timestamp_micros: None,
            xid: "TX1".to_string(),
            operation_code: 7,
            operation: "COMMIT".to_string(),
            seg_owner: None,
            table_name: None,
            sql_redo: None,
            sql_undo: None,
            csf: 0,
            rs_id: "0x02".to_string(),
            ssn: 1,
        };
        let committed = buf.process_row(tx1_commit, None, &mut seq).unwrap();
        assert_eq!(committed.len(), 1);
        match &committed[0].position {
            SourcePosition::OracleScn {
                commit_scn,
                min_active_scn,
                ..
            } => {
                assert_eq!(*commit_scn, 110);
                assert_eq!(*min_active_scn, 90);
            }
            _ => panic!("expected OracleScn"),
        }

        // Rollback TX2 discards its DML
        let tx2_rb = LogMinerRow {
            scn: 120,
            commit_scn: None,
            timestamp_micros: None,
            xid: "TX2".to_string(),
            operation_code: 36,
            operation: "ROLLBACK".to_string(),
            seg_owner: None,
            table_name: None,
            sql_redo: None,
            sql_undo: None,
            csf: 0,
            rs_id: "0x03".to_string(),
            ssn: 1,
        };
        assert!(buf.process_row(tx2_rb, None, &mut seq).unwrap().is_empty());
        assert_eq!(buf.active_tx_count(), 0);
    }
}
