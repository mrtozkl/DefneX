use super::*;
use tokio_postgres::{Client, IsolationLevel, Transaction};

fn sql_error(e: tokio_postgres::Error) -> ReplicatorError {
    // PostgreSQL error details can contain row values.
    let code = e.code().map_or("connection", |status| status.code());
    invalid(format!(
        "Synthetic data SQL failed ({code}). Check permissions, types and constraints."
    ))
}

async fn definition(tx: &Transaction<'_>, name: Name) -> Result<Definition> {
    let rows = tx
        .query(
            "SELECT t.oid, a.attname::text, format_type(a.atttypid,a.atttypmod),
                NOT a.attnotnull, typ.typname::text, a.atttypmod, a.attgenerated <> ''
         FROM pg_class t JOIN pg_namespace n ON n.oid=t.relnamespace
         JOIN pg_attribute a ON a.attrelid=t.oid
         JOIN pg_type typ ON typ.oid=a.atttypid
         WHERE n.nspname=$1 AND t.relname=$2 AND t.relkind IN ('r','p')
           AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum",
            &[&name.schema, &name.table],
        )
        .await
        .map_err(sql_error)?;
    let Some(first) = rows.first() else {
        return Err(invalid(format!("Table {} unavailable.", name.sql())));
    };
    let oid: u32 = first.get(0);
    let mut columns = Vec::new();
    for row in rows {
        let kind: String = row.get(4);
        let modifier: i32 = row.get(5);
        let data_type: String = row.get(2);
        let column: String = row.get(1);
        if row.get::<_, bool>(6)
            || !matches!(
                kind.as_str(),
                "int2"
                    | "int4"
                    | "int8"
                    | "float4"
                    | "float8"
                    | "numeric"
                    | "bool"
                    | "date"
                    | "timestamp"
                    | "timestamptz"
                    | "uuid"
                    | "varchar"
                    | "bpchar"
                    | "text"
            )
        {
            return Err(invalid(format!(
                "Unsupported type or generated column {}.{} ({data_type}).",
                name.sql(),
                quote(&column)
            )));
        }
        let width = if matches!(kind.as_str(), "varchar" | "bpchar") && modifier >= 4 {
            Some((modifier - 4) as usize)
        } else {
            None
        };
        let scale = match kind.as_str() {
            "numeric" if modifier >= 4 => (((modifier - 4) & 2047) ^ 1024) - 1024,
            "numeric" => 6,
            "float4" | "float8" => 8,
            _ => 0,
        };
        columns.push(Column {
            name: column,
            data_type,
            nullable: row.get(3),
            kind,
            width,
            scale,
        });
    }
    if columns.len() > 128 {
        return Err(invalid(
            "Synthetic data supports up to 128 columns per table.",
        ));
    }
    let mut primary_key = Vec::new();
    let mut unique = Vec::new();
    for row in tx
        .query(
            "SELECT i.indisprimary, ARRAY(
             SELECT a.attname::text FROM unnest(i.indkey) WITH ORDINALITY k(num,pos)
             JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.num
             WHERE pos<=i.indnkeyatts ORDER BY pos)
         FROM pg_index i WHERE i.indrelid=$1 AND i.indisunique AND i.indisvalid
           AND i.indpred IS NULL AND i.indexprs IS NULL ORDER BY i.indexrelid",
            &[&oid],
        )
        .await
        .map_err(sql_error)?
    {
        if row.get(0) {
            primary_key = row.get(1);
        } else {
            unique.push(row.get(1));
        }
    }
    let mut foreign_keys = Vec::new();
    for row in tx
        .query(
            "SELECT n.nspname::text,t.relname::text,
                ARRAY(SELECT a.attname::text FROM unnest(c.conkey) WITH ORDINALITY k(num,pos)
                      JOIN pg_attribute a ON a.attrelid=c.conrelid AND a.attnum=k.num ORDER BY pos),
                ARRAY(SELECT a.attname::text FROM unnest(c.confkey) WITH ORDINALITY k(num,pos)
                      JOIN pg_attribute a ON a.attrelid=c.confrelid AND a.attnum=k.num ORDER BY pos),
                c.confmatchtype='f'
         FROM pg_constraint c JOIN pg_class t ON t.oid=c.confrelid
         JOIN pg_namespace n ON n.oid=t.relnamespace
         WHERE c.conrelid=$1 AND c.contype='f' ORDER BY c.oid",
            &[&oid],
        )
        .await
        .map_err(sql_error)?
    {
        foreign_keys.push(ForeignKey {
            match_full: row.get(4),
            columns: row.get(2),
            parent: Name {
                schema: row.get(0),
                table: row.get(1),
            },
            references: row.get(3),
        });
    }
    Ok(Definition {
        name,
        columns,
        primary_key,
        unique,
        foreign_keys,
        virtual_columns: Default::default(),
        checks: vec![],
    })
}

impl Column {
    fn measure(&self) -> Option<String> {
        let c = quote(&self.name);
        match self.kind.as_str() {
            "text" | "varchar" | "bpchar" => Some(format!("char_length({c})")),
            "date" | "timestamp" | "timestamptz" => {
                Some(format!("extract(epoch from {c})::float8"))
            }
            "uuid" => None,
            "bool" => Some(format!("{c}::int")),
            _ => Some(format!("{c}::float8")),
        }
    }

    fn stats(&self, seed: u32) -> String {
        let c = quote(&self.name);
        let extra = self
            .measure()
            .map(|x| {
                format!(
                    ", 'min',min({x}), 'max',max({x}), 'mean',avg({x}), 'stddev',stddev_pop({x}),
               'quartiles',percentile_cont(ARRAY[0.25,0.5,0.75]) WITHIN GROUP (ORDER BY {x})"
                )
            })
            .unwrap_or_default();
        let privacy = if matches!(self.kind.as_str(), "text" | "varchar" | "bpchar") {
            format!(
                ", 'pii',bool_or({c} ~ '{}'), 'reserved',bool_or({c} LIKE '{}%')",
                protection::PATTERN,
                protection::marker(seed)
            )
        } else if self.kind == "uuid" {
            format!(", 'reserved',bool_or({c}::text LIKE '{seed:08x}%')")
        } else {
            String::new()
        };
        format!("json_build_object('nulls',count(*)-count({c}), 'distinct',count(DISTINCT {c}){extra}{privacy})::text")
    }

    // Only retain the text length and equality class. No original strings in the sample.
    fn observation(&self) -> String {
        let c = quote(&self.name);
        match self.kind.as_str() {
            "text" | "varchar" | "bpchar" => format!(
                "CASE WHEN {c} IS NOT NULL THEN
                 json_build_array(char_length({c}),hashtextextended({c}::text,$1)) END"
            ),
            "uuid" => format!("CASE WHEN {c} IS NOT NULL THEN 1 END"),
            _ => self.measure().unwrap(),
        }
    }
}

fn names(cols: &[String]) -> String {
    cols.iter().map(|n| quote(n)).collect::<Vec<_>>().join(",")
}

async fn inspect(tx: &Transaction<'_>, def: Definition, seed: u32, limit: usize) -> Result<Table> {
    let relation = def.name.sql();
    let stats = def
        .columns
        .iter()
        .map(|c| c.stats(seed))
        .collect::<Vec<_>>()
        .join(",");
    let row = tx
        .query_one(&format!("SELECT count(*),{stats} FROM {relation}"), &[])
        .await
        .map_err(sql_error)?;
    let source_rows: i64 = row.get(0);
    let mut statistics = BTreeMap::new();
    let mut expressions = Vec::new();
    for (i, col) in def.columns.iter().enumerate() {
        let summary: Value = serde_json::from_str(row.get(i + 1))?;
        statistics.insert(col.name.clone(), summary);
        expressions.push(col.observation());
    }
    for fk in &def.foreign_keys {
        let tuple = format!("ROW({})", names(&fk.columns));
        expressions.push(format!(
            "CASE WHEN {tuple} IS NOT NULL THEN hashtextextended({tuple}::text,$1) END"
        ));
    }
    // A common row sample preserves joint null patterns, skew and inter-column dependence.
    let expressions = expressions
        .into_iter()
        .map(|x| format!("to_json({x})"))
        .collect::<Vec<_>>()
        .join(",");
    let sql = format!(
        "SELECT array_to_json(ARRAY[{expressions}])::text FROM {relation}
         ORDER BY hashtextextended(tableoid::text || ':' || ctid::text,$1),tableoid,ctid LIMIT {limit}"
    );
    let mut sample = Vec::new();
    for row in tx
        .query(&sql, &[&i64::from(seed)])
        .await
        .map_err(sql_error)?
    {
        sample.push(serde_json::from_str(row.get(0))?);
    }
    Ok(Table {
        def,
        source_rows,
        statistics,
        sample,
        words: BTreeMap::new(),
        generated_rows: 0,
        quality: Value::Null,
        protected: Default::default(),
        rows: Vec::new(),
    })
}

pub(super) async fn profile(
    client: &mut Client,
    root: Name,
    request: &Request,
) -> Result<Vec<Table>> {
    let tx = client
        .build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await
        .map_err(sql_error)?;
    tx.batch_execute("SET LOCAL search_path=pg_catalog; SET LOCAL statement_timeout='60s'; SET LOCAL TIME ZONE 'UTC'").await.map_err(sql_error)?;
    let mut queue = vec![root];
    let mut tables = Vec::new();
    let mut cells = 0;
    let mut defs = Vec::new();
    while defs.len() < queue.len() {
        let def = definition(&tx, queue[defs.len()].clone()).await?;
        extend_graph(&mut queue, &mut cells, &def)?;
        defs.push(def);
    }
    let limit = request.sample_rows.min(PROFILE_CELLS / cells.max(1));
    for def in defs {
        tables.push(inspect(&tx, def, request.seed, limit).await?);
    }
    tx.commit().await.map_err(sql_error)?;
    Ok(tables)
}

pub(super) async fn prepare<'a>(
    client: &'a mut Client,
    schema: &str,
    tables: &[Table],
) -> Result<Transaction<'a>> {
    let tx = client.transaction().await.map_err(sql_error)?;
    let dest = |name: &Name| format!("{}.{}", quote(schema), quote(&name.table));
    tx.batch_execute(&format!(
        "SET LOCAL search_path=pg_catalog; SET LOCAL lock_timeout='5s';
         SET LOCAL statement_timeout='60s'; CREATE SCHEMA {}",
        quote(schema)
    ))
    .await
    .map_err(sql_error)?;
    for table in tables {
        let source = table.def.name.sql();
        let target = dest(&table.def.name);
        tx.batch_execute(&format!("LOCK TABLE {source} IN ACCESS SHARE MODE"))
            .await
            .map_err(sql_error)?;
        if definition(&tx, table.def.name.clone()).await? != table.def {
            return Err(invalid("Source metadata changed. Run generation again."));
        }
        // Deliberately omit defaults and identities so no source sequence is shared.
        tx.batch_execute(&format!(
            "CREATE TABLE {target} (LIKE {source} INCLUDING CONSTRAINTS INCLUDING INDEXES)"
        ))
        .await
        .map_err(sql_error)?;
    }
    Ok(tx)
}

pub(super) async fn insert(
    tx: &Transaction<'_>,
    schema: &str,
    name: &Name,
    rows: &str,
) -> Result<()> {
    let target = format!("{}.{}", quote(schema), quote(&name.table));
    let sql = format!(
        "INSERT INTO {target} SELECT * FROM json_populate_recordset(NULL::{target}, $1::text::json)"
    );
    tx.execute(&sql, &[&rows]).await.map_err(sql_error)?;
    Ok(())
}

pub(super) async fn finish(tx: Transaction<'_>, schema: &str, tables: &[Table]) -> Result<()> {
    let dest = |name: &Name| format!("{}.{}", quote(schema), quote(&name.table));
    // Validate the entire graph, including self references, before it becomes visible.
    for table in tables {
        for fk in &table.def.foreign_keys {
            let sql = format!(
                "ALTER TABLE {} ADD FOREIGN KEY ({}) REFERENCES {} ({}) MATCH {}",
                dest(&table.def.name),
                names(&fk.columns),
                dest(&fk.parent),
                names(&fk.references),
                if fk.match_full { "FULL" } else { "SIMPLE" }
            );
            tx.batch_execute(&sql).await.map_err(sql_error)?;
        }
    }
    tx.commit().await.map_err(sql_error)
}
