//! Oracle metadata and sampling. No LogMiner session or CDC permissions needed.
use super::*;
use crate::oracle::source::query_all;
use oracle_rs::{Connection, Row as DbRow, Value as Bind};
use serde_json::json;
use std::hash::{DefaultHasher, Hash, Hasher};

fn failure(stage: &str, err: &oracle_rs::Error) -> ReplicatorError {
    let code = match err {
        oracle_rs::Error::OracleError { code, .. } if *code != 0 => format!(" (ORA-{code:05})"),
        _ => " (driver or connection error)".into(),
    };
    invalid(format!(
        "Oracle {stage} failed{code}. Check permissions, types and constraints."
    ))
}

async fn query(conn: &Connection, stage: &str, sql: &str, binds: &[Bind]) -> Result<Vec<DbRow>> {
    query_all(conn, sql, binds)
        .await
        .map(|r| r.rows)
        .map_err(|e| {
            e.source
                .as_deref()
                .and_then(|s| s.downcast_ref::<oracle_rs::Error>())
                .map_or_else(
                    || invalid(format!("Oracle {stage} failed.")),
                    |e| failure(stage, e),
                )
        })
}

async fn execute(conn: &Connection, stage: &str, sql: &str) -> Result<()> {
    conn.execute(sql, &[])
        .await
        .map_err(|e| failure(stage, &e))?;
    Ok(())
}

async fn pages(conn: &Connection, stage: &str, sql: &str, binds: &[Bind]) -> Result<Vec<DbRow>> {
    crate::catalog::oracle_pages(conn, sql, binds)
        .await
        .map_err(|_| invalid(format!("Oracle {stage} failed. Check catalog permissions.")))
}

fn field(r: &DbRow, i: usize) -> Result<&str> {
    r.get_string(i).ok_or_else(|| {
        invalid("Incomplete Oracle metadata. Check access to all referenced tables.")
    })
}

fn column(r: &DbRow) -> Result<Column> {
    let name = field(r, 0)?.to_owned();
    let data_type = field(r, 1)?.to_owned();
    let width = r.get_string(3).and_then(|s| s.trim().parse::<usize>().ok());
    let scale = r.get_string(4).and_then(|s| s.trim().parse::<i32>().ok());
    let kind = match data_type.as_str() {
        "VARCHAR2" | "NVARCHAR2" | "CLOB" | "NCLOB" => "varchar",
        "BLOB" => "blob",
        "CHAR" | "NCHAR" => "bpchar",
        "NUMBER" if scale == Some(0) => "int8",
        "NUMBER" => "numeric",
        "FLOAT" | "BINARY_FLOAT" | "BINARY_DOUBLE" => "float8",
        "RAW" if field(r, 6)? == "16" => "uuid",
        // Oracle DATE also stores the time of day.
        "DATE" => "timestamp",
        v if v.starts_with("TIMESTAMP") && v.contains("TIME ZONE") => "timestamptz",
        v if v.starts_with("TIMESTAMP") => "timestamp",
        _ => {
            return Err(invalid(format!(
                "Unsupported Oracle type {data_type} on {}.",
                quote(&name)
            )))
        }
    };
    if field(r, 5)? != "NO" {
        return Err(invalid(format!(
            "Unsupported Oracle virtual column {}.",
            quote(&name)
        )));
    }
    Ok(Column {
        name,
        data_type,
        nullable: field(r, 2)? == "Y",
        kind: kind.into(),
        width: width.filter(|w| *w > 0),
        scale: scale.unwrap_or(6),
    })
}

fn add_keys(def: &mut Definition, keys: &[DbRow]) -> Result<()> {
    let mut previous = None;
    for r in keys {
        let id = field(r, 0)?;
        let new = previous != Some(id);
        let col = field(r, 2)?.to_owned();
        if !def.columns.iter().any(|c| c.name == col) {
            return Err(invalid("An Oracle key uses an unavailable column."));
        }
        match field(r, 1)? {
            "P" => def.primary_key.push(col),
            "U" => {
                if new {
                    def.unique.push(Vec::new());
                }
                def.unique.last_mut().unwrap().push(col);
            }
            "R" => {
                if new {
                    def.foreign_keys.push(ForeignKey {
                        parent: Name {
                            schema: field(r, 3)?.into(),
                            table: field(r, 4)?.into(),
                        },
                        match_full: false,
                        columns: Vec::new(),
                        references: Vec::new(),
                    });
                }
                let fk = def.foreign_keys.last_mut().unwrap();
                fk.columns.push(col);
                fk.references.push(field(r, 5)?.into());
            }
            _ => return Err(invalid("Unexpected Oracle key metadata.")),
        }
        previous = Some(id);
    }
    Ok(())
}

// Only replay row-local expressions over known columns. Reject qualified
// calls, comments, subqueries and truncated dictionary values before DDL.
fn validate_expression(expr: &str, def: &Definition) -> Result<()> {
    let reject = || invalid("Unsupported Oracle CHECK or virtual expression.");
    if expr.is_empty() || expr.len() >= 4000 || expr.contains("--") || expr.contains("/*") {
        return Err(reject());
    }
    let mut chars = expr.chars().peekable();
    let mut depth = 0;
    let known = |name: &str| {
        def.columns.iter().any(|c| c.name == name) || def.virtual_columns.contains_key(name)
    };
    while let Some(c) = chars.next() {
        match c {
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth < 0 {
                    return Err(reject());
                }
            }
            '"' | '\'' => {
                let mut token = String::new();
                loop {
                    let v = chars.next().ok_or_else(reject)?;
                    if v == c {
                        if chars.peek() == Some(&c) {
                            chars.next();
                        } else {
                            break;
                        }
                    }
                    token.push(v);
                }
                if c == '"'
                    && (!known(&token) || chars.clone().find(|v| !v.is_whitespace()) == Some('('))
                {
                    return Err(reject());
                }
            }
            v if v.is_ascii_alphabetic() || v == '_' => {
                let mut word = v.to_string();
                while chars
                    .peek()
                    .is_some_and(|v| v.is_ascii_alphanumeric() || *v == '_')
                {
                    word.push(chars.next().unwrap());
                }
                let upper = word.to_ascii_uppercase();
                if !matches!(
                    upper.as_str(),
                    "AND"
                        | "OR"
                        | "NOT"
                        | "IS"
                        | "NULL"
                        | "IN"
                        | "LIKE"
                        | "BETWEEN"
                        | "CASE"
                        | "WHEN"
                        | "THEN"
                        | "ELSE"
                        | "END"
                        | "ABS"
                        | "LENGTH"
                        | "ROUND"
                        | "LOWER"
                        | "UPPER"
                        | "TRIM"
                        | "SUBSTR"
                        | "NVL"
                        | "COALESCE"
                        | "MOD"
                        | "TRUNC"
                ) && (!known(&upper) || chars.clone().find(|v| !v.is_whitespace()) == Some('('))
                {
                    return Err(reject());
                }
            }
            '.' if chars.peek().is_some_and(char::is_ascii_digit) => {}
            v if v.is_whitespace() || v.is_ascii_digit() || "<>!=+-*/|,".contains(v) => {}
            _ => return Err(reject()),
        }
    }
    if depth != 0 {
        return Err(reject());
    }
    Ok(())
}

async fn definition(conn: &Connection, name: Name) -> Result<Definition> {
    let args = [
        Bind::String(name.schema.clone()),
        Bind::String(name.table.clone()),
    ];
    let rows = pages(
        conn,
        "column discovery",
        "SELECT c.column_name,c.data_type,c.nullable,TO_CHAR(c.char_length),TO_CHAR(c.data_scale),
                c.virtual_column,TO_CHAR(c.data_length)
         FROM all_tab_cols c JOIN all_tables t ON t.owner=c.owner AND t.table_name=c.table_name
         WHERE c.owner=:1 AND c.table_name=:2 AND c.hidden_column='NO'
         ORDER BY c.column_id",
        &args,
    )
    .await?;
    if rows.is_empty() || rows.len() > 128 {
        return Err(invalid(format!(
            "Oracle table {} unavailable or over 128 columns. Use the exact owner and table names.",
            name.sql()
        )));
    }
    let mut def = Definition {
        name,
        virtual_columns: Default::default(),
        checks: vec![],
        columns: rows
            .iter()
            .filter(|r| r.get_string(5) != Some("YES"))
            .map(column)
            .collect::<Result<_>>()?,
        primary_key: Vec::new(),
        unique: Vec::new(),
        foreign_keys: Vec::new(),
    };
    if def.columns.is_empty() {
        return Err(invalid("No writable Oracle columns."));
    }
    if def.columns.len() != rows.len() {
        for r in pages(conn,"virtual column expressions",
            "SELECT column_name,data_default_vc FROM all_tab_cols WHERE owner=:1 AND table_name=:2 AND hidden_column='NO' AND virtual_column='YES' ORDER BY column_id",&args).await?{
            let expr=field(&r,1)?.trim();
            validate_expression(expr,&def)?;
            def.virtual_columns.insert(field(&r,0)?.into(),expr.into());
        }
        if def.columns.len() + def.virtual_columns.len() != rows.len() {
            return Err(invalid("Incomplete virtual column metadata."));
        }
    }
    for r in pages(conn,"check constraints",
        "SELECT search_condition_vc FROM all_constraints WHERE owner=:1 AND table_name=:2 AND constraint_type='C' AND status='ENABLED' ORDER BY constraint_name",&args).await?{
        let expr=field(&r,0)?.trim();
        validate_expression(expr,&def)?;
        def.checks.push(expr.into());
    }
    let keys=pages(conn,"key discovery",
        "SELECT c.constraint_name,c.constraint_type,k.column_name,c.r_owner,p.table_name,p.column_name parent_column
         FROM all_constraints c
         JOIN all_cons_columns k ON k.owner=c.owner AND k.constraint_name=c.constraint_name
         LEFT JOIN all_cons_columns p ON p.owner=c.r_owner AND p.constraint_name=c.r_constraint_name
                                   AND p.position=k.position
         WHERE c.owner=:1 AND c.table_name=:2 AND c.constraint_type IN ('P','U','R')
         ORDER BY c.constraint_name,k.position",&args).await?;
    add_keys(&mut def, &keys)?;
    Ok(def)
}

fn lob(c: &Column) -> bool {
    matches!(c.data_type.as_str(), "CLOB" | "NCLOB" | "BLOB")
}
fn fingerprint(c: &str, col: &Column) -> String {
    if lob(col) {
        format!("DBMS_LOB.SUBSTR({c},256,1)")
    } else {
        c.to_owned()
    }
}
fn measure(col: &Column) -> String {
    if lob(col) {
        return format!("DBMS_LOB.GETLENGTH(t.{})", quote(&col.name));
    }
    let c = format!("t.{}", quote(&col.name));
    match col.kind.as_str() {
        "varchar" | "bpchar" => format!("LENGTH({c})"),
        "timestamp" | "timestamptz" => {
            let ts = if col.kind == "timestamptz" {
                format!("SYS_EXTRACT_UTC({c})")
            } else {
                format!("CAST({c} AS TIMESTAMP)")
            };
            format!(
                "((CAST({ts} AS DATE)-DATE '1970-01-01')*86400 + MOD(EXTRACT(SECOND FROM {ts}),1))"
            )
        }
        _ => c,
    }
}

fn number(r: &DbRow, i: usize) -> Result<Value> {
    if r.is_null(i) {
        return Ok(Value::Null);
    }
    let s = field(r, i)?.trim();
    if let Ok(n) = s.parse::<i64>() {
        return Ok(json!(n));
    }
    s.parse::<f64>()
        .ok()
        .filter(|v| v.is_finite())
        .map(Value::from)
        .ok_or_else(|| invalid("Non-finite or invalid Oracle number."))
}

async fn stats(
    conn: &Connection,
    def: &Definition,
    seed: u32,
) -> Result<(i64, BTreeMap<String, Value>)> {
    let mut stats = BTreeMap::new();
    let mut total = 0;
    // Keep the aggregate projection below Oracle's column and driver packet limits.
    for columns in def.columns.chunks(4) {
        let mut fields = vec!["COUNT(*)".to_string()];
        for col in columns {
            let c = format!("t.{}", quote(&col.name));
            let fp = fingerprint(&c, col);
            fields.push(format!("COUNT(CASE WHEN {c} IS NULL THEN 1 END)"));
            if lob(col) {
                fields.push(format!("COUNT(DISTINCT {fp})+COALESCE(MAX(CASE WHEN DBMS_LOB.GETLENGTH({c})=0 THEN 1 ELSE 0 END),0)"));
            } else {
                fields.push(format!("COUNT(DISTINCT {fp})"));
            }
            if matches!(col.kind.as_str(), "varchar" | "bpchar") {
                fields.push(format!(
                    "COUNT(CASE WHEN REGEXP_LIKE({c},'{}') THEN 1 END)",
                    protection::PATTERN
                ));
                fields.push(format!(
                    "COUNT(CASE WHEN {c} LIKE '{}%' THEN 1 END)",
                    protection::marker(seed)
                ));
            }
            if matches!(col.kind.as_str(), "uuid" | "blob") {
                fields.push(format!(
                    "COUNT(CASE WHEN SUBSTR(RAWTOHEX({fp}),1,8)='{seed:08X}' THEN 1 END)"
                ));
            }
            if col.kind != "uuid" {
                let x = measure(col);
                for op in ["MIN", "MAX", "AVG", "STDDEV_POP"] {
                    fields.push(format!("{op}({x})"));
                }
                for q in ["0.25", "0.5", "0.75"] {
                    fields.push(format!("PERCENTILE_CONT({q}) WITHIN GROUP(ORDER BY {x})"));
                }
            }
        }
        let projection = fields
            .iter()
            .enumerate()
            .map(|(i, s)| format!("TO_CHAR({s},'TM9','NLS_NUMERIC_CHARACTERS=''.,''') AS m{i}"))
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!("SELECT {projection} FROM {} t", def.name.sql());
        let rows = query(conn, "statistics", &sql, &[]).await?;
        let r = rows
            .first()
            .ok_or_else(|| invalid("Oracle statistics unavailable."))?;
        total = number(r, 0)?
            .as_i64()
            .ok_or_else(|| invalid("Invalid Oracle row count."))?;
        let mut i = 1;
        for col in columns {
            let mut s = json!({"nulls":number(r,i)?,"distinct":number(r,i+1)?});
            i += 2;
            if lob(col) {
                s["distinct_prefix_bytes_or_chars"] = json!(256);
            }
            if matches!(col.kind.as_str(), "varchar" | "bpchar") {
                s["pii"] = json!(number(r, i)? != 0);
                s["reserved"] = json!(number(r, i + 1)? != 0);
                i += 2;
            }
            if matches!(col.kind.as_str(), "uuid" | "blob") {
                s["reserved"] = json!(number(r, i)? != 0);
                i += 1;
            }
            if col.kind != "uuid" {
                for field in ["min", "max", "mean", "stddev"] {
                    s[field] = number(r, i)?;
                    i += 1;
                }
                s["quartiles"] = json!([number(r, i)?, number(r, i + 1)?, number(r, i + 2)?]);
                i += 3;
            }
            stats.insert(col.name.clone(), s);
        }
    }
    Ok((total, stats))
}

async fn sample(
    conn: &Connection,
    def: &Definition,
    seed: u32,
    limit: usize,
) -> Result<Vec<Vec<Value>>> {
    let mut fields = Vec::new();
    for col in &def.columns {
        let c = format!("t.{}", quote(&col.name));
        if col.kind != "uuid" {
            fields.push(format!(
                "TO_CHAR({},'TM9','NLS_NUMERIC_CHARACTERS=''.,''')",
                measure(col)
            ));
        }
        if matches!(col.kind.as_str(), "varchar" | "bpchar" | "uuid") {
            fields.push(format!(
                "TO_CHAR(ORA_HASH({},4294967295,{seed}))",
                fingerprint(&c, col)
            ));
        }
    }
    let indexes = def
        .foreign_keys
        .iter()
        .map(|fk| {
            fk.columns
                .iter()
                .map(|c| def.columns.iter().position(|col| &col.name == c).unwrap())
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    // Bound each ROWID response to 320 * 19 bytes, then fetch the actual
    // measurements by ROWID in groups smaller than the driver's prefetch.
    let table = def.name.sql();
    let mut groups = Vec::new();
    for start in (0..limit).step_by(320) {
        let end = (start + 320).min(limit);
        let sql = format!(
            "SELECT LISTAGG(rid, ',') WITHIN GROUP (ORDER BY rn)
             FROM (SELECT rid, ROWNUM rn FROM (
                 SELECT ROWIDTOCHAR(t.ROWID) rid FROM {table} t
                 ORDER BY ORA_HASH(ROWIDTOCHAR(t.ROWID),4294967295,{seed}),t.ROWID
             ) WHERE ROWNUM <= {end}) WHERE rn > {start}
             GROUP BY TRUNC((rn-1)/80) ORDER BY MIN(rn)"
        );
        let page = query(conn, "sample row IDs", &sql, &[]).await?;
        let done = page.len() < 4;
        groups.extend(page);
        if done {
            break;
        }
    }
    let mut rows = Vec::new();
    for group in groups {
        let ids = field(&group, 0)?
            .split(',')
            .map(|s| Bind::String(s.into()))
            .collect::<Vec<_>>();
        let placeholders = (1..=ids.len())
            .map(|n| format!("CHARTOROWID(:{n})"))
            .collect::<Vec<_>>()
            .join(",");
        let mut page = vec![Vec::new(); ids.len()];
        for chunk in fields.chunks(16) {
            let projection = chunk.join(",");
            let sql = format!(
                "SELECT {projection} FROM {table} t WHERE t.ROWID IN ({placeholders})
                 ORDER BY ORA_HASH(ROWIDTOCHAR(t.ROWID),4294967295,{seed}),t.ROWID"
            );
            let result = query(conn, "sample", &sql, &ids).await?;
            if result.len() != ids.len() {
                return Err(invalid("Incomplete Oracle measurement page."));
            }
            for (values, row) in page.iter_mut().zip(&result) {
                for i in 0..chunk.len() {
                    values.push(number(row, i)?);
                }
            }
        }
        rows.extend(page);
    }
    let mut sample = Vec::new();
    for r in rows {
        let mut sample_row = Vec::new();
        let mut i = 0;
        for col in &def.columns {
            let mut v = r[i].clone();
            i += 1;
            if matches!(col.kind.as_str(), "varchar" | "bpchar") {
                if !v.is_null() {
                    v = json!([v, r[i]]);
                }
                i += 1;
            }
            sample_row.push(v);
        }
        for key in &indexes {
            let group = if key.iter().any(|&k| sample_row[k].is_null()) {
                Value::Null
            } else {
                let mut hash = DefaultHasher::new();
                for &k in key {
                    sample_row[k].hash(&mut hash);
                }
                json!(hash.finish() as i64)
            };
            sample_row.push(group);
        }
        sample.push(sample_row);
    }
    Ok(sample)
}

pub(super) async fn profile(
    conn: &Connection,
    root: Name,
    request: &Request,
) -> Result<Vec<Table>> {
    execute(conn, "read-only transaction", "SET TRANSACTION READ ONLY").await?;
    let mut queue = vec![root];
    let mut tables = Vec::new();
    let mut cells = 0;
    let mut defs = Vec::new();
    while defs.len() < queue.len() {
        let def = definition(conn, queue[defs.len()].clone()).await?;
        extend_graph(&mut queue, &mut cells, &def)?;
        defs.push(def);
    }
    let mut budget = PROFILE_CELLS;
    let mut cursor_rows = 12000;
    let count = defs.len();
    for (i, def) in defs.into_iter().enumerate() {
        let (source_rows, statistics) = stats(conn, &def, request.seed).await?;
        let width = def.columns.len() + def.foreign_keys.len();
        let projections = def
            .columns
            .iter()
            .map(|c| {
                if matches!(c.kind.as_str(), "varchar" | "bpchar") {
                    2usize
                } else {
                    1
                }
            })
            .sum::<usize>()
            .div_ceil(16);
        let limit = request
            .sample_rows
            .min(budget / cells)
            .min(cursor_rows / (count - i) / projections)
            .min(source_rows as usize);
        budget -= limit * width;
        cells -= width;
        cursor_rows -= limit * projections;
        let sample = sample(conn, &def, request.seed, limit).await?;
        if sample.len() != limit {
            return Err(invalid(format!(
                "Incomplete Oracle sample on {} ({} rows of {}).",
                def.name.sql(),
                sample.len(),
                limit
            )));
        }
        tables.push(Table {
            def,
            source_rows,
            statistics,
            sample,
            words: BTreeMap::new(),
            rows: Vec::new(),
            generated_rows: 0,
            quality: Value::Null,
            protected: Default::default(),
        });
    }
    conn.rollback()
        .await
        .map_err(|e| failure("close snapshot", &e))?;
    Ok(tables)
}

fn target(schema: &str, name: &Name) -> String {
    format!("{}.{}", quote(schema), quote(&name.table))
}

fn names<'a>(columns: impl IntoIterator<Item = &'a String>) -> String {
    columns
        .into_iter()
        .map(|c| quote(c))
        .collect::<Vec<_>>()
        .join(",")
}

async fn prepare(conn: &Connection, schema: &str, tables: &[Table]) -> Result<()> {
    // Oracle DDL implicitly commits. Check the entire destination before the
    // first CREATE and never alter, drop or populate an existing table.
    let owner = [Bind::String(schema.into())];
    if query(
        conn,
        "target owner",
        "SELECT username FROM all_users WHERE username=:1",
        &owner,
    )
    .await?
    .is_empty()
    {
        return Err(invalid(
            "Select an existing Oracle output schema. Use its exact owner name.",
        ));
    }
    let mut seen = std::collections::HashSet::new();
    for t in tables {
        if t.def.name.schema == schema || !seen.insert(&t.def.name.table) {
            return Err(invalid(
                "Oracle output requires a separate schema and distinct table names.",
            ));
        }
        let args = [owner[0].clone(), Bind::String(t.def.name.table.clone())];
        if !query(
            conn,
            "target discovery",
            "SELECT object_name FROM all_objects WHERE owner=:1 AND object_name=:2 AND ROWNUM=1",
            &args,
        )
        .await?
        .is_empty()
        {
            return Err(invalid(format!(
                "Oracle destination {} already exists.",
                target(schema, &t.def.name)
            )));
        }
        if definition(conn, t.def.name.clone()).await? != t.def {
            return Err(invalid("Oracle metadata changed. Run generation again."));
        }
    }
    for t in tables {
        let d = &t.def;
        let dest = target(schema, &d.name);
        let cols = names(d.columns.iter().map(|c| &c.name));
        let sql = format!(
            "CREATE TABLE {dest} AS SELECT {cols} FROM {} WHERE 1=0",
            d.name.sql()
        );
        execute(conn, "create empty table", &sql).await?;
        for (name, expr) in &d.virtual_columns {
            execute(
                conn,
                "virtual column",
                &format!(
                    "ALTER TABLE {dest} ADD ({} GENERATED ALWAYS AS ({expr}) VIRTUAL)",
                    quote(name)
                ),
            )
            .await?;
        }
        for expr in &d.checks {
            execute(
                conn,
                "check constraint",
                &format!("ALTER TABLE {dest} ADD CHECK ({expr})"),
            )
            .await?;
        }
        if !d.primary_key.is_empty() {
            execute(
                conn,
                "primary key",
                &format!(
                    "ALTER TABLE {dest} ADD PRIMARY KEY ({})",
                    names(&d.primary_key)
                ),
            )
            .await?;
        }
        for cols in &d.unique {
            execute(
                conn,
                "unique key",
                &format!("ALTER TABLE {dest} ADD UNIQUE ({})", names(cols)),
            )
            .await?;
        }
    }
    // All DDL precedes all DML. Deferred checks allow cycles and shared keys.
    for t in tables {
        for fk in &t.def.foreign_keys {
            let sql=format!("ALTER TABLE {} ADD FOREIGN KEY ({}) REFERENCES {} ({}) DEFERRABLE INITIALLY DEFERRED",
                target(schema,&t.def.name),names(&fk.columns),target(schema,&fk.parent),names(&fk.references));
            execute(conn, "foreign key", &sql).await?;
        }
    }
    Ok(())
}

fn expression(col: &Column, i: usize) -> String {
    let ts = format!("TO_TIMESTAMP(:{i},'YYYY-MM-DD HH24:MI:SS.FF6')");
    match col.kind.as_str() {
        "timestamp" => ts,
        "timestamptz" => format!("FROM_TZ({ts},'UTC')"),
        "uuid" => format!("HEXTORAW(:{i})"),
        "varchar" | "bpchar" | "blob" => format!(":{i}"),
        _ => format!("TO_NUMBER(REPLACE(:{i},'.',SUBSTR(TO_CHAR(1.1,'FM9D9'),2,1)))"),
    }
}

fn bind(col: &Column, value: &Value) -> Result<Bind> {
    // Use a single bind type per position including NULL (empty VARCHAR2 in Oracle).
    let s = match value {
        Value::Null => String::new(),
        Value::String(s) if col.kind == "uuid" => s.replace('-', ""),
        Value::String(s) if matches!(col.kind.as_str(), "timestamp" | "timestamptz") => {
            chrono::DateTime::parse_from_rfc3339(s)
                .map_err(|_| invalid("Invalid synthetic Oracle timestamp."))?
                .naive_utc()
                .format("%Y-%m-%d %H:%M:%S%.6f")
                .to_string()
        }
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        _ => return Err(invalid("Invalid Oracle synthetic value.")),
    };
    Ok(Bind::String(s))
}

// The driver's short string encoding is reliable up to 252 bytes. Split long
// text at UTF-8 boundaries and concatenate the bound pieces on the server.
fn text_parts(mut text: &str) -> impl Iterator<Item = &str> {
    std::iter::from_fn(move || {
        if text.is_empty() {
            return None;
        }
        let mut end = text.len().min(252);
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        let (chunk, rest) = text.split_at(end);
        text = rest;
        Some(chunk)
    })
}

fn ordinal(def: &Definition) -> String {
    let mut name = "DX_ROW_INDEX".to_owned();
    while def.columns.iter().any(|c| c.name == name) {
        name.push('_');
    }
    quote(&name)
}

// oracle-rs 0.1.7 keeps server cursors until disconnect. Keep the destination
// transaction open, but spill additional batches through short-lived connections
// once the cursor budget is reached. Only the final transaction writes FK tables.
pub(super) struct Writer {
    fragments: BTreeMap<String, Vec<String>>,
    db: DatabaseDefinition,
    conn: Connection,
    batches: usize,
    spill: Option<Connection>,
    stages: BTreeMap<String, String>,
}

impl Writer {
    pub(super) fn new(db: &DatabaseDefinition, conn: Connection) -> Self {
        Self {
            db: db.clone(),
            conn,
            batches: 0,
            spill: None,
            stages: BTreeMap::new(),
            fragments: BTreeMap::new(),
        }
    }

    async fn connect(&self) -> Result<Connection> {
        crate::catalog::oracle_client(&self.db)
            .await
            .map_err(|_| invalid("Cannot open Oracle load session."))
    }

    pub(super) async fn prepare(&mut self, schema: &str, tables: &[Table]) -> Result<()> {
        self.conn = self.connect().await?;
        prepare(&self.conn, schema, tables).await?;
        self.conn = self.connect().await?;
        Ok(())
    }

    async fn batch(
        &mut self,
        schema: &str,
        dest: &str,
        suffix: &str,
        fragment: bool,
        rows: Vec<Vec<Bind>>,
    ) -> Result<()> {
        if self.batches == 128 {
            if let Some(conn) = &self.spill {
                conn.commit()
                    .await
                    .map_err(|e| failure("stage commit", &e))?;
            }
            self.spill = Some(self.connect().await?);
            self.batches = 0;
        }
        let (conn, table) = if fragment {
            (
                self.spill
                    .as_ref()
                    .ok_or_else(|| invalid("Missing load session."))?,
                dest,
            )
        } else if let Some(conn) = &self.spill {
            if !self.stages.contains_key(dest) {
                let stage = format!(
                    "{}.\"DX_STG_{:016X}\"",
                    quote(schema),
                    rand::random::<u64>()
                );
                execute(
                    conn,
                    "create load table",
                    &format!("CREATE TABLE {stage} AS SELECT * FROM {dest} WHERE 1=0"),
                )
                .await?;
                self.stages.insert(dest.to_owned(), stage);
            }
            (conn, self.stages[dest].as_str())
        } else {
            (&self.conn, dest)
        };
        let sql = format!("INSERT INTO {table} {suffix}");
        let batch = oracle_rs::BatchBuilder::new(sql).add_rows(rows).build();
        let result = conn
            .execute_batch(&batch)
            .await
            .map_err(|e| failure("insert", &e))?;
        if result.failure_count != 0 || !result.errors.is_empty() {
            return Err(invalid("Oracle rejected a synthetic batch."));
        }
        self.batches += 1;
        Ok(())
    }

    pub(super) async fn insert(
        &mut self,
        schema: &str,
        def: &Definition,
        rows: &[Row],
        offset: usize,
    ) -> Result<()> {
        let dest = target(schema, &def.name);
        // Bound each bind packet even for 4-byte UTF-8 text. Wide rows are
        // partitioned vertically and joined by a synthetic row ordinal.
        let mut groups = Vec::new();
        let mut start = 0;
        let mut bytes = 0;
        for (i, c) in def.columns.iter().enumerate() {
            let cost = c.name.len()
                + match c.kind.as_str() {
                    "varchar" | "bpchar" => c.width.unwrap_or(256).min(256) * 4 + 220,
                    "blob" => 700,
                    _ => 180,
                };
            if bytes + cost > 6200 {
                groups.push(&def.columns[start..i]);
                start = i;
                bytes = 0;
            }
            bytes += cost;
        }
        groups.push(&def.columns[start..]);
        if groups.len() == 1 {
            return self
                .write_columns(schema, &dest, groups[0], rows, None)
                .await;
        }
        if self.spill.is_none() {
            self.spill = Some(self.connect().await?);
            self.batches = 0;
        }
        let ordinal = ordinal(def);
        for (index, cols) in groups.iter().enumerate() {
            let stage = if let Some(stage) = self.fragments.get(&dest).and_then(|v| v.get(index)) {
                stage.clone()
            } else {
                let stage = format!(
                    "{}.\"DX_STG_{:016X}\"",
                    quote(schema),
                    rand::random::<u64>()
                );
                let subset = names(cols.iter().map(|c| &c.name));
                let sql=format!("CREATE TABLE {stage} AS SELECT {subset},CAST(NULL AS NUMBER) AS {ordinal} FROM {dest} WHERE 1=0");
                execute(self.spill.as_ref().unwrap(), "create wide load table", &sql).await?;
                self.fragments
                    .entry(dest.clone())
                    .or_default()
                    .push(stage.clone());
                stage
            };
            self.write_columns(schema, &stage, cols, rows, Some((&ordinal, offset)))
                .await?;
        }
        Ok(())
    }

    async fn write_columns(
        &mut self,
        schema: &str,
        dest: &str,
        columns: &[Column],
        rows: &[Row],
        ordinal: Option<(&str, usize)>,
    ) -> Result<()> {
        let mut cols = names(columns.iter().map(|c| &c.name));
        let mut widths = Vec::new();
        let mut args = Vec::new();
        let mut pos = 1;
        for c in columns {
            let mut width = 1;
            if matches!(c.kind.as_str(), "varchar" | "bpchar" | "blob") {
                for text in rows.iter().filter_map(|row| row[&c.name].as_str()) {
                    width = width.max(text_parts(text).count());
                }
            }
            let empty = lob(c) && rows.iter().any(|r| r[&c.name].as_str() == Some(""));
            let flag = pos;
            pos += usize::from(empty);
            let expr = (pos..pos + width)
                .map(|i| expression(c, i))
                .collect::<Vec<_>>()
                .join("||");
            let expr = match c.data_type.as_str() {
                "BLOB" => format!("TO_BLOB(HEXTORAW({expr}))"),
                "CLOB" => format!("TO_CLOB({expr})"),
                "NCLOB" => format!("TO_NCLOB({expr})"),
                _ => expr,
            };
            args.push(if empty {
                let constructor = match c.data_type.as_str() {
                    "BLOB" => "EMPTY_BLOB()",
                    "NCLOB" => "TO_NCLOB(EMPTY_CLOB())",
                    _ => "EMPTY_CLOB()",
                };
                format!("CASE WHEN :{flag}='E' THEN {constructor} ELSE {expr} END")
            } else {
                expr
            });
            widths.push((width, empty));
            pos += width;
        }
        if let Some((name, _)) = ordinal {
            cols.push(',');
            cols.push_str(name);
            args.push(format!("TO_NUMBER(:{pos})"));
            pos += 1;
        }
        let args = args.join(",");
        let suffix = format!("({cols}) VALUES ({args})");
        let mut pending = Vec::new();
        let overhead = 512 + dest.len() + suffix.len() + (pos - 1) * 24;
        let mut size = overhead;
        for (j, row) in rows.iter().enumerate() {
            let mut values = Vec::with_capacity(pos - 1);
            for (c, &(width, empty)) in columns.iter().zip(&widths) {
                let value = &row[&c.name];
                if empty {
                    values.push(Bind::String(
                        if value.as_str() == Some("") { "E" } else { "V" }.into(),
                    ));
                }
                if width == 1 {
                    values.push(bind(c, value)?);
                } else {
                    let mut parts = text_parts(value.as_str().unwrap_or_default());
                    for _ in 0..width {
                        values.push(Bind::String(parts.next().unwrap_or_default().into()));
                    }
                }
            }
            if let Some((_, offset)) = ordinal {
                values.push(Bind::String((offset + j).to_string()));
            }
            let bytes: usize = values
                .iter()
                .map(|v| v.as_str().map_or(0, str::len) + 1)
                .sum();
            if (size + bytes > 7800 || pending.len() == 80) && !pending.is_empty() {
                self.batch(
                    schema,
                    dest,
                    &suffix,
                    ordinal.is_some(),
                    std::mem::take(&mut pending),
                )
                .await?;
                size = overhead;
            }
            if size + bytes > 7800 {
                return Err(invalid("Oracle bind row exceeds the driver packet size."));
            }
            size += bytes + 1;
            pending.push(values);
        }
        if !pending.is_empty() {
            self.batch(schema, dest, &suffix, ordinal.is_some(), pending)
                .await?;
        }
        Ok(())
    }

    pub(super) async fn finish(&mut self, schema: &str, tables: &[Table]) -> Result<()> {
        if let Some(conn) = &self.spill {
            conn.commit()
                .await
                .map_err(|e| failure("stage commit", &e))?;
            for t in tables {
                let dest = target(schema, &t.def.name);
                let stage = if let Some(parts) = self.fragments.get(&dest) {
                    let key = ordinal(&t.def);
                    let mut joined = parts[0].clone();
                    for part in &parts[1..] {
                        joined.push_str(&format!(" JOIN {part} USING ({key})"));
                    }
                    joined
                } else if let Some(stage) = self.stages.get(&dest) {
                    stage.clone()
                } else {
                    continue;
                };
                let cols = names(t.def.columns.iter().map(|c| &c.name));
                execute(
                    &self.conn,
                    "load staged rows",
                    &format!("INSERT INTO {dest} ({cols}) SELECT {cols} FROM {stage}"),
                )
                .await?;
            }
        }
        finish(&self.conn, schema, tables).await
    }

    pub(super) async fn cleanup(&mut self, failed: bool) {
        if failed {
            let _ = self.conn.rollback().await;
        }
        if let Some(mut conn) = self.spill.take() {
            if failed {
                // A failed array bind can disconnect the load session. Use a
                // clean session for DDL so it cannot commit unfinished work.
                let _ = conn.rollback().await;
                drop(conn);
                let Ok(fresh) = self.connect().await else {
                    tracing::warn!(tables=?self.stages.values(),"Cannot reconnect for Oracle staging cleanup");
                    return;
                };
                conn = fresh;
            }
            for stage in self
                .stages
                .values()
                .chain(self.fragments.values().flatten())
            {
                // Exclusively random tables whose CREATE succeeded in this run.
                if execute(
                    &conn,
                    "remove load table",
                    &format!("DROP TABLE {stage} PURGE"),
                )
                .await
                .is_err()
                {
                    tracing::warn!(%stage,"Oracle staging table cleanup failed");
                }
            }
        }
    }
}

async fn finish(conn: &Connection, schema: &str, tables: &[Table]) -> Result<()> {
    execute(
        conn,
        "validate relationships",
        "SET CONSTRAINTS ALL IMMEDIATE",
    )
    .await?;
    for t in tables {
        let sql = format!(
            "SELECT TO_CHAR(COUNT(*)) FROM {}",
            target(schema, &t.def.name)
        );
        let rows = query(conn, "validate row count", &sql, &[]).await?;
        if rows.first().and_then(|r| r.get_string(0)) != Some(&t.generated_rows.to_string()) {
            return Err(invalid(
                "Oracle row count mismatch. Rolling back all inserts.",
            ));
        }
    }
    conn.commit().await.map_err(|e| failure("commit", &e))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oracle_text_parts_preserve_utf8() {
        let s = format!("{}İğüş🍎", "a".repeat(251));
        let parts = text_parts(&s).collect::<Vec<_>>();
        assert!(parts.iter().all(|p| p.len() <= 252));
        assert_eq!(parts.concat(), s);
    }

    fn metadata(fields: &[&str]) -> DbRow {
        DbRow::new(fields.iter().map(|s| Bind::String((*s).into())).collect())
    }

    #[test]
    fn oracle_dates_keep_time_and_raw16_uses_hex() {
        let date = column(&metadata(&["D", "DATE", "N", "0", "", "NO", "7"])).unwrap();
        assert_eq!(date.kind, "timestamp");
        assert_eq!(
            bind(&date, &json!("2026-02-04T09:34:56.123456+03:00"))
                .unwrap()
                .as_str(),
            Some("2026-02-04 06:34:56.123456")
        );
        let raw = column(&metadata(&["V", "RAW", "Y", "0", "", "NO", "16"])).unwrap();
        assert_eq!(
            bind(&raw, &json!("11223344-5566-7788-9900-aabbccddeeff"))
                .unwrap()
                .as_str(),
            Some("11223344556677889900aabbccddeeff")
        );
        assert!(column(&metadata(&["V", "RAW", "Y", "0", "", "NO", "12"])).is_err());
        assert!(column(&metadata(&["D", "DATE", "N", "0", "", "YES", "7"])).is_err());
    }

    #[test]
    fn oracle_composite_key_preserves_positions_and_requires_visible_parent() {
        let mut def = Definition {
            name: Name {
                schema: "A".into(),
                table: "ORDERS".into(),
            },
            columns: ["REGION", "BUYER"]
                .into_iter()
                .map(|name| {
                    column(&metadata(&[name, "NUMBER", "Y", "0", "0", "NO", "22"])).unwrap()
                })
                .collect(),
            primary_key: vec![],
            unique: vec![],
            foreign_keys: vec![],
            virtual_columns: Default::default(),
            checks: vec![],
        };
        let keys = [
            metadata(&["FK", "R", "REGION", "B", "CUSTOMERS", "REGION"]),
            metadata(&["FK", "R", "BUYER", "B", "CUSTOMERS", "ID"]),
        ];
        add_keys(&mut def, &keys).unwrap();
        assert_eq!(def.foreign_keys.len(), 1);
        let fk = &def.foreign_keys[0];
        assert_eq!(fk.parent.schema, "B");
        assert_eq!(fk.columns, ["REGION", "BUYER"]);
        assert_eq!(fk.references, ["REGION", "ID"]);
        assert!(add_keys(&mut def, &[metadata(&["FK2", "R", "BUYER", "B"])]).is_err());
    }
}
