//! Read-only discovery for the mapping editor. Only metadata leaves the driver.
use futures::TryStreamExt;
use replicator_core::{DatabaseDefinition, EngineKind, ReplicatorError, Result};
use serde::Serialize;

#[derive(Debug, Serialize)]
pub struct Entry {
    pub name: String,
    pub data_type: Option<String>,
    pub key_position: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub layout: Option<String>,
}

impl Entry {
    fn named(name: String) -> Self {
        Self {
            name,
            data_type: None,
            key_position: None,
            layout: None,
        }
    }
}

pub async fn browse(
    db: &DatabaseDefinition,
    schema: Option<&str>,
    table: Option<&str>,
) -> Result<Vec<Entry>> {
    if schema.is_none() && table.is_some() {
        return Err(ReplicatorError::config("select a schema before a table"));
    }
    match db.engine {
        EngineKind::Postgres => postgres(db, schema, table).await,
        EngineKind::Mssql => mssql(db, schema, table).await,
        EngineKind::Oracle => oracle(db, schema, table).await,
        EngineKind::MongoDb => mongo(db, schema, table).await,
        _ => Err(ReplicatorError::config("catalog unavailable")),
    }
}

fn required(s: &Option<String>) -> Result<&str> {
    s.as_deref()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ReplicatorError::config("incomplete database settings"))
}

fn unavailable(_: impl std::fmt::Display) -> ReplicatorError {
    ReplicatorError::transient("catalog query failed")
}

pub(crate) async fn postgres_client(db: &DatabaseDefinition) -> Result<tokio_postgres::Client> {
    let config = if let Some(dsn) = db
        .connection_string
        .as_deref()
        .filter(|s| !s.trim().is_empty())
    {
        dsn.parse().map_err(unavailable)?
    } else {
        let mut pg = tokio_postgres::Config::new();
        pg.host(db.host.as_deref().unwrap_or("localhost"))
            .port(db.port.unwrap_or(5432))
            .dbname(required(&db.database)?)
            .user(db.username.as_deref().unwrap_or("postgres"));
        if let Some(password) = &db.password {
            pg.password(password);
        }
        pg
    };
    crate::postgres::target::connect_pg(&config, &db.tls).await
}

async fn postgres(
    db: &DatabaseDefinition,
    schema: Option<&str>,
    table: Option<&str>,
) -> Result<Vec<Entry>> {
    use tokio_postgres::types::ToSql;
    let client = postgres_client(db).await?;
    let (sql, args): (&str, &[&(dyn ToSql + Sync)]) = match (schema, table) {
        (None, _) => (
            "SELECT schema_name::text FROM information_schema.schemata
            WHERE schema_name NOT IN ('pg_catalog','information_schema') AND schema_name NOT LIKE 'pg_toast%'
            AND schema_name NOT LIKE 'pg_temp%' ORDER BY 1",
            &[],
        ),
        (Some(_), None) => (
            "SELECT table_name::text FROM information_schema.tables
            WHERE table_schema=$1 AND table_type='BASE TABLE' ORDER BY 1",
            &[&schema],
        ),
        (Some(_), Some(_)) => (
            "SELECT c.column_name::text, pg_catalog.format_type(a.atttypid,a.atttypmod), k.ordinality::int,
                concat_ws('/',t.oid,c.is_nullable,c.is_identity,c.is_generated,a.attcollation,t.relreplident,t.relrowsecurity,
                   encode(sha256(convert_to(jsonb_build_array(c.column_default,c.generation_expression,
                     (SELECT jsonb_agg(pg_get_constraintdef(x.oid) ORDER BY x.oid) FROM pg_constraint x WHERE x.conrelid=t.oid),
                     (SELECT jsonb_agg(pg_get_indexdef(x.indexrelid) ORDER BY x.indexrelid) FROM pg_index x WHERE x.indrelid=t.oid),
                     (SELECT jsonb_agg(jsonb_build_array(pg_get_triggerdef(x.oid),x.tgenabled) ORDER BY x.oid)
                      FROM pg_trigger x WHERE x.tgrelid=t.oid AND NOT x.tgisinternal)
                    )::text,'UTF8')),'hex'))
            FROM information_schema.columns c
            JOIN pg_namespace n ON n.nspname=c.table_schema
            JOIN pg_class t ON t.relnamespace=n.oid AND t.relname=c.table_name
            JOIN pg_attribute a ON a.attrelid=t.oid AND a.attnum=c.ordinal_position
            LEFT JOIN pg_index i ON i.indrelid=t.oid AND i.indisprimary
            LEFT JOIN LATERAL unnest(i.indkey) WITH ORDINALITY k(attnum,ordinality)
              ON k.attnum=c.ordinal_position AND k.ordinality<=i.indnkeyatts
            WHERE c.table_schema=$1 AND c.table_name=$2 ORDER BY c.ordinal_position",
            &[&schema, &table],
        ),
    };
    let rows = client.query(sql, args).await.map_err(unavailable)?;
    rows.iter()
        .map(|row| {
            let mut entry = Entry::named(row.try_get(0).map_err(unavailable)?);
            if table.is_some() {
                entry.data_type = row.try_get(1).map_err(unavailable)?;
                entry.layout = row.try_get(3).map_err(unavailable)?;
                entry.key_position = row.try_get(2).map_err(unavailable)?;
            }
            Ok(entry)
        })
        .collect()
}

async fn mssql(
    db: &DatabaseDefinition,
    schema: Option<&str>,
    table: Option<&str>,
) -> Result<Vec<Entry>> {
    let mut client = crate::mssql::source::connect_tiberius(
        required(&db.host)?,
        db.port.unwrap_or(1433),
        required(&db.database)?,
        required(&db.username)?,
        required(&db.password)?,
        false,
        &db.tls,
    )
    .await?;
    let (sql, args): (&str, &[&dyn tiberius::ToSql]) = match (schema, table) {
        (None, _) => (
            "SELECT name FROM sys.schemas WHERE schema_id NOT BETWEEN 16384 AND 16393 AND name NOT IN ('sys','INFORMATION_SCHEMA','guest') ORDER BY name",
            &[],
        ),
        (Some(_), None) => (
            "SELECT name FROM sys.tables WHERE schema_id=SCHEMA_ID(@P1) AND is_ms_shipped=0 ORDER BY name",
            &[&schema],
        ),
        (Some(_), Some(_)) => (
            "SELECT c.name, TYPE_NAME(c.user_type_id), CAST(k.key_ordinal AS int),
                CONCAT(t.object_id,'/',c.max_length,'/',c.precision,'/',c.scale,'/',c.is_nullable,'/',c.is_identity,'/',c.is_computed,'/',c.collation_name,'/',c.default_object_id)
            FROM sys.columns c JOIN sys.tables t ON t.object_id=c.object_id
            LEFT JOIN sys.indexes i ON i.object_id=t.object_id AND i.is_primary_key=1
            LEFT JOIN sys.index_columns k ON k.object_id=t.object_id AND k.index_id=i.index_id AND k.column_id=c.column_id AND k.key_ordinal>0
            WHERE t.schema_id=SCHEMA_ID(@P1) AND t.name=@P2 AND c.is_hidden=0 ORDER BY c.column_id",
            &[&schema, &table],
        ),
    };
    let rows = client
        .query(sql, args)
        .await
        .map_err(unavailable)?
        .into_first_result()
        .await
        .map_err(unavailable)?;
    rows.iter()
        .map(|row| {
            let mut entry = Entry::named(
                row.try_get::<&str, _>(0)
                    .map_err(unavailable)?
                    .ok_or_else(|| unavailable("name"))?
                    .to_owned(),
            );
            if table.is_some() {
                entry.data_type = row
                    .try_get::<&str, _>(1)
                    .map_err(unavailable)?
                    .map(str::to_owned);
                entry.key_position = row.try_get(2).map_err(unavailable)?;
                entry.layout = row
                    .try_get::<&str, _>(3)
                    .map_err(unavailable)?
                    .map(str::to_owned);
            }
            Ok(entry)
        })
        .collect()
}

pub(crate) async fn oracle_client(db: &DatabaseDefinition) -> Result<oracle_rs::Connection> {
    crate::oracle::source::connect_oracle(
        required(&db.host)?,
        db.port.unwrap_or(1521),
        required(&db.service_name)?,
        required(&db.username)?,
        required(&db.password)?,
        &db.tls,
    )
    .await
}

// oracle-rs 0.1.7 can report the first 100 rows as complete. All callers
// supply deterministic ORDER BY clauses so the catalog is never truncated.
pub(crate) async fn oracle_pages(
    conn: &oracle_rs::Connection,
    sql: &str,
    binds: &[oracle_rs::Value],
) -> Result<Vec<oracle_rs::Row>> {
    let mut out = Vec::new();
    loop {
        let start = out.len();
        let page=format!("SELECT * FROM (SELECT q.*, ROWNUM AS page_n FROM ({sql}) q WHERE ROWNUM <= {}) WHERE page_n > {start} ORDER BY page_n",start+80);
        let rows = crate::oracle::source::query_all(conn, &page, binds)
            .await?
            .rows;
        let done = rows.len() < 80;
        out.extend(rows);
        if done {
            return Ok(out);
        }
    }
}

async fn oracle(
    db: &DatabaseDefinition,
    schema: Option<&str>,
    table: Option<&str>,
) -> Result<Vec<Entry>> {
    let conn = oracle_client(db).await?;
    let sql = match (schema, table) {
        (None, _) => "SELECT owner FROM all_tables WHERE owner NOT IN ('SYS','SYSTEM') UNION SELECT USER FROM dual ORDER BY 1",
        (Some(_), None) => "SELECT table_name FROM all_tables WHERE owner=:1 ORDER BY table_name",
        (Some(_), Some(_)) => "SELECT c.column_name, c.data_type, TO_CHAR(pk.position),
                c.data_length||'/'||c.data_precision||'/'||c.data_scale||'/'||c.nullable||'/'||c.char_used||'/'||c.char_length
            FROM all_tab_columns c LEFT JOIN (
                SELECT k.owner,k.table_name,k.column_name,k.position FROM all_cons_columns k
                JOIN all_constraints a ON a.owner=k.owner AND a.constraint_name=k.constraint_name
                WHERE a.constraint_type='P'
            ) pk ON pk.owner=c.owner AND pk.table_name=c.table_name AND pk.column_name=c.column_name
            WHERE c.owner=:1 AND c.table_name=:2 ORDER BY c.column_id",
    };
    let args: Vec<_> = schema
        .into_iter()
        .chain(table)
        .map(|v| oracle_rs::Value::String(v.to_owned()))
        .collect();
    oracle_pages(&conn, sql, &args)
        .await?
        .iter()
        .map(|row| {
            let mut entry = Entry::named(
                row.get_string(0)
                    .ok_or_else(|| unavailable("name"))?
                    .to_owned(),
            );
            if table.is_some() {
                entry.data_type = row.get_string(1).map(str::to_owned);
                entry.key_position = row.get_string(2).and_then(|v| v.trim().parse().ok());
                entry.layout = row.get_string(3).map(str::to_owned);
            }
            Ok(entry)
        })
        .collect()
}

// Use the declared JSON schema only. Never sample documents to guess fields.
async fn mongo(
    db: &DatabaseDefinition,
    schema: Option<&str>,
    table: Option<&str>,
) -> Result<Vec<Entry>> {
    let client = crate::mongodb::build_mongo_client(required(&db.uri)?, &db.tls).await?;
    let database = db
        .database
        .as_deref()
        .map(|name| client.database(name))
        .or_else(|| client.default_database())
        .ok_or_else(|| ReplicatorError::config("choose a MongoDB database"))?;
    if schema.is_none() {
        return Ok(vec![Entry::named(database.name().to_owned())]);
    }
    if schema != Some(database.name()) {
        return Err(ReplicatorError::config("database mismatch"));
    }
    let Some(table) = table else {
        let mut names = database
            .list_collection_names()
            .await
            .map_err(unavailable)?;
        names.sort();
        return Ok(names.into_iter().map(Entry::named).collect());
    };
    let spec = database
        .list_collections()
        .filter(bson::doc! {"name":table})
        .await
        .map_err(unavailable)?
        .try_next()
        .await
        .map_err(unavailable)?;
    let Some(spec) = spec else { return Ok(vec![]) };
    let mut entries = vec![Entry {
        name: "_id".into(),
        data_type: None,
        key_position: Some(1),
        layout: None,
    }];
    if let Some(properties) = spec
        .options
        .validator
        .as_ref()
        .and_then(|doc| doc.get_document("$jsonSchema").ok())
        .and_then(|doc| doc.get_document("properties").ok())
    {
        for (name, field) in properties {
            if name == "_id" {
                continue;
            }
            entries.push(Entry {
                name: name.clone(),
                data_type: field
                    .as_document()
                    .and_then(|d| d.get_str("bsonType").ok())
                    .map(str::to_owned),
                key_position: None,
                layout: None,
            });
        }
    }
    Ok(entries)
}
