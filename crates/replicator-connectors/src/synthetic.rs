//! One-shot synthetic datasets. No CDC slots, checkpoints or writes to source tables.
mod generate;
mod llm;
pub use llm::{Protocol, Provider};
mod oracle;
mod output;
mod postgres;
mod profile;
mod progress;
mod protection;
mod quality;
mod rules;
pub use progress::Progress;
#[cfg(test)]
mod tests;

use replicator_core::{
    quote_pg_ident as quote, DatabaseDefinition, EngineKind, ReplicatorError, Result,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

const MAX_TABLES: usize = 32;
const PROFILE_CELLS: usize = 1_000_000;
const BATCH_CELLS: usize = 64_000;
const BATCH_ROWS: usize = 2048;
fn default_sample() -> usize {
    8192
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub database_id: String,
    pub schema: String,
    pub table: String,
    pub rows: usize,
    pub seed: u32,
    pub llm: Option<String>,
    pub model: Option<String>,
    pub output_schema: Option<String>,
    #[serde(default)]
    pub summary_only: bool,
    #[serde(default = "default_sample")]
    pub sample_rows: usize,
    #[serde(default)]
    pub rules: Vec<String>,
    #[serde(default)]
    pub sensitive: Vec<String>,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq, PartialOrd, Ord)]
struct Name {
    schema: String,
    table: String,
}

impl Name {
    fn sql(&self) -> String {
        format!("{}.{}", quote(&self.schema), quote(&self.table))
    }
}

#[derive(Clone, Debug, Serialize, PartialEq)]
struct ForeignKey {
    match_full: bool,
    columns: Vec<String>,
    parent: Name,
    references: Vec<String>,
}

#[derive(Clone, Debug, Serialize, PartialEq)]
struct Column {
    name: String,
    data_type: String,
    nullable: bool,
    #[serde(skip)]
    kind: String,
    #[serde(skip)]
    width: Option<usize>,
    #[serde(skip)]
    scale: i32,
}

#[derive(Clone, Debug, Serialize, PartialEq)]
struct Definition {
    name: Name,
    columns: Vec<Column>,
    primary_key: Vec<String>,
    unique: Vec<Vec<String>>,
    foreign_keys: Vec<ForeignKey>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    virtual_columns: BTreeMap<String, String>,
    #[serde(skip)]
    checks: Vec<String>,
}

impl Definition {
    fn is_key(&self, name: &str) -> bool {
        self.primary_key
            .iter()
            .chain(self.unique.iter().flatten())
            .any(|n| n == name)
    }

    fn is_foreign(&self, name: &str) -> bool {
        self.foreign_keys
            .iter()
            .any(|fk| fk.columns.iter().any(|n| n == name))
    }
}

type Row = BTreeMap<String, Value>;

#[derive(Clone, Debug, Serialize)]
struct Table {
    #[serde(flatten)]
    def: Definition,
    source_rows: i64,
    statistics: BTreeMap<String, Value>,
    #[serde(skip)]
    sample: Vec<Vec<Value>>,
    #[serde(skip)]
    words: BTreeMap<String, Vec<String>>,
    generated_rows: usize,
    #[serde(skip)]
    protected: BTreeMap<String, protection::Mask>,
    quality: Value,
    rows: Vec<Row>,
}

#[derive(Debug, Serialize)]
pub struct Dataset {
    summary_only: bool,
    seed: u32,
    model: Option<String>,
    llm: Option<String>,
    output_schema: Option<String>,
    tables: Vec<Table>,
    #[serde(skip)]
    files: Vec<tokio::fs::File>,
    #[serde(skip)]
    retained: Vec<tempfile::NamedTempFile>,
}

fn invalid(message: impl Into<String>) -> ReplicatorError {
    ReplicatorError::config(message)
}

enum Database {
    Postgres(tokio_postgres::Client),
    Oracle(Box<oracle::Writer>),
}

fn extend_graph(queue: &mut Vec<Name>, cells: &mut usize, def: &Definition) -> Result<()> {
    for fk in &def.foreign_keys {
        if !queue.contains(&fk.parent) {
            if queue.len() >= MAX_TABLES {
                return Err(invalid("More than 32 related tables."));
            }
            queue.push(fk.parent.clone());
        }
    }
    *cells += def.columns.len() + def.foreign_keys.len();
    if *cells > PROFILE_CELLS {
        return Err(invalid("Related tables exceed the sampling budget."));
    }
    Ok(())
}

pub async fn run(
    db: &DatabaseDefinition,
    request: Request,
    provider: Option<&Provider>,
) -> Result<Dataset> {
    run_controlled(db, request, provider, Progress::default()).await
}

pub async fn run_controlled(
    db: &DatabaseDefinition,
    request: Request,
    provider: Option<&Provider>,
    progress: Progress,
) -> Result<Dataset> {
    progress.checkpoint("profiling", 0).await?;
    if request.sample_rows == 0 {
        return Err(invalid("Sample size must be positive."));
    }
    if !matches!(db.engine, EngineKind::Postgres | EngineKind::Oracle) {
        return Err(invalid("Synthetic data requires PostgreSQL or Oracle."));
    }
    let max = if db.engine == EngineKind::Oracle {
        128
    } else {
        63
    };
    let identifier = |s: &str| !s.trim().is_empty() && s.len() <= max && !s.contains('\0');
    if request.rows == 0 || !identifier(&request.schema) || !identifier(&request.table) {
        return Err(invalid(
            "Choose a schema, a table and a positive number of rows.",
        ));
    }
    if request.summary_only && request.output_schema.is_none() {
        return Err(invalid(
            "Summary-only output requires a destination schema.",
        ));
    }
    if let Some(schema) = &request.output_schema {
        if !identifier(schema)
            || schema == &request.schema
            || (db.engine == EngineKind::Postgres && schema.to_ascii_lowercase().starts_with("pg_"))
            || (db.engine == EngineKind::Oracle
                && matches!(
                    schema.to_ascii_uppercase().as_str(),
                    "SYS" | "SYSTEM" | "PUBLIC"
                ))
        {
            return Err(invalid("Choose a separate, non-system output schema."));
        }
    }
    let root = Name {
        schema: request.schema.clone(),
        table: request.table.clone(),
    };
    let (mut client, mut tables) = match db.engine {
        EngineKind::Oracle => {
            let conn = crate::catalog::oracle_client(db)
                .await
                .map_err(|_| invalid("Cannot connect to the saved Oracle database."))?;
            let tables = oracle::profile(&conn, root, &request).await?;
            (
                Database::Oracle(Box::new(oracle::Writer::new(db, conn))),
                tables,
            )
        }
        _ => {
            let mut pg = crate::catalog::postgres_client(db)
                .await
                .map_err(|_| invalid("Cannot connect to the saved PostgreSQL database."))?;
            let tables = postgres::profile(&mut pg, root, &request).await?;
            (Database::Postgres(pg), tables)
        }
    };
    progress.checkpoint("analyzing", 0).await?;
    protection::configure(&mut tables, &request)?;
    let rules = rules::parse(&tables[0], &request.rules)?;
    let mut tables = tokio::task::spawn_blocking(move || {
        for table in &mut tables {
            profile::analyze(table);
        }
        tables
    })
    .await
    .map_err(|_| invalid("Source analysis failed."))?;
    if let Some(provider) = provider {
        progress.checkpoint("text", 0).await?;
        provider
            .suggest(request.model.as_deref(), &mut tables)
            .await?;
    } else if request.llm.is_some() || request.model.is_some() {
        return Err(invalid("Select an existing LLM connection."));
    }
    let result = output::generate(&mut client, tables, request, provider, rules, progress).await;
    if let Database::Oracle(writer) = &mut client {
        writer.cleanup(result.is_err()).await;
    }
    result
}
