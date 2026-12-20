//! Keep one bounded batch in memory. Unnamed files hold each table's JSON rows
//! until the entire graph has passed validation and the transaction has committed.
use super::*;
use rand::{rngs::StdRng, SeedableRng};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
enum Target<'a> {
    Postgres(tokio_postgres::Transaction<'a>, &'a str),
    Oracle(&'a mut oracle::Writer, &'a str),
}

pub(super) async fn generate(
    client: &mut Database,
    mut tables: Vec<Table>,
    request: Request,
    provider: Option<&Provider>,
    rules: Vec<rules::Rule>,
    progress: Progress,
) -> Result<Dataset> {
    progress.checkpoint("preparing", 0).await?;
    let mut reports = tables
        .iter()
        .map(|_| quality::Report::default())
        .collect::<Vec<_>>();
    let rules = std::sync::Arc::new(rules);
    let width: usize = tables
        .iter()
        .map(|t| t.def.columns.len() + t.def.foreign_keys.len())
        .sum();
    let capacity = (BATCH_CELLS / width.max(1)).clamp(1, BATCH_ROWS);
    let mut files = Vec::new();
    let mut retained = vec![];
    if !request.summary_only {
        for _ in &tables {
            let f = if progress.retained() {
                let tmp = tempfile::NamedTempFile::new()?;
                let handle = tmp.reopen()?;
                retained.push(tmp);
                handle
            } else {
                tempfile::tempfile()?
            };
            files.push(tokio::fs::File::from_std(f));
        }
    }
    let mut preview = vec![Vec::new(); tables.len()];
    let mut rng = StdRng::seed_from_u64(request.seed.into());
    let mut transaction = if let Some(schema) = request.output_schema.as_deref() {
        Some(match client {
            Database::Postgres(pg) => {
                Target::Postgres(postgres::prepare(pg, schema, &tables).await?, schema)
            }
            Database::Oracle(writer) => {
                writer.prepare(schema, &tables).await?;
                Target::Oracle(writer, schema)
            }
        })
    } else {
        None
    };
    let mut remaining = request.rows;
    let mut bool_keys = std::collections::HashSet::new();
    while remaining > 0 {
        progress
            .checkpoint("generating", request.rows - remaining)
            .await?;
        let batch_rules = rules.clone();
        let count = remaining.min(capacity);
        let seed = request.seed;
        // Move ownership across the worker boundary. Dropping a request stops
        // generation after at most the current batch and rolls back the transaction.
        (tables, rng, bool_keys, reports) = tokio::task::spawn_blocking(move || {
            generate::populate(&mut tables, count, seed, &mut rng, &mut bool_keys)?;
            rules::apply(&mut tables[0], &batch_rules)?;
            for (report, t) in reports.iter_mut().zip(&tables) {
                report.record(t);
            }
            Ok::<_, ReplicatorError>((tables, rng, bool_keys, reports))
        })
        .await
        .map_err(|_| invalid("Synthetic batch failed."))??;
        for (i, t) in tables.iter_mut().enumerate() {
            let n = t.rows.len();
            if n == 0 {
                continue;
            }
            for chunk in t.rows.chunks(250) {
                progress
                    .checkpoint("writing", request.rows - remaining)
                    .await?;
                if let Some(Target::Oracle(writer, schema)) = &mut transaction {
                    writer
                        .insert(schema, &t.def, chunk, t.generated_rows)
                        .await?;
                }
                let json = if !files.is_empty() || matches!(transaction, Some(Target::Postgres(..)))
                {
                    serde_json::to_string(chunk)?
                } else {
                    String::new()
                };
                if let Some(Target::Postgres(tx, schema)) = &transaction {
                    postgres::insert(tx, schema, &t.def.name, &json).await?;
                }
                if let Some(file) = files.get_mut(i) {
                    if t.generated_rows > 0 {
                        file.write_all(b",").await?;
                    }
                    file.write_all(&json.as_bytes()[1..json.len() - 1]).await?;
                }
                t.generated_rows += chunk.len();
            }
            let take = 5 - preview[i].len();
            preview[i].extend(t.rows.drain(..).take(take));
        }
        remaining -= count;
    }
    for ((t, rows), report) in tables.iter_mut().zip(preview).zip(reports) {
        report.finish(t);
        t.rows = rows;
        t.sample.clear();
        t.words.clear();
    }
    for file in &mut files {
        file.flush().await?;
        file.rewind().await?;
    }
    progress.checkpoint("committing", request.rows).await?;
    match transaction {
        Some(Target::Postgres(tx, schema)) => postgres::finish(tx, schema, &tables).await?,
        Some(Target::Oracle(writer, schema)) => writer.finish(schema, &tables).await?,
        None => {}
    }
    Ok(Dataset {
        summary_only: request.summary_only,
        seed: request.seed,
        model: request
            .model
            .or_else(|| provider.and_then(|p| p.model.clone())),
        llm: request.llm,
        output_schema: request.output_schema.clone(),
        tables,
        files,
        retained,
    })
}

pub type JsonReader = Box<dyn AsyncRead + Unpin + Send>;

impl Dataset {
    /// Reopen independent readers for simultaneous or repeated job downloads.
    pub fn download(&self) -> Result<Self> {
        if self.retained.len() != self.files.len() {
            return Err(invalid("This result is not retained."));
        }
        let files = self
            .retained
            .iter()
            .map(|f| f.reopen().map(tokio::fs::File::from_std))
            .collect::<std::io::Result<Vec<_>>>()?;
        Ok(Self {
            summary_only: self.summary_only,
            seed: self.seed,
            model: self.model.clone(),
            llm: self.llm.clone(),
            output_schema: self.output_schema.clone(),
            tables: self.tables.clone(),
            files,
            retained: vec![],
        })
    }
    /// Serialize only metadata and five example rows for the console.
    pub fn preview(&self) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }

    /// Preserve the regular JSON layout on stdout and in downloaded files.
    pub fn into_json(mut self) -> Result<JsonReader> {
        if self.files.is_empty() {
            return Ok(Box::new(std::io::Cursor::new(self.preview()?)));
        }
        let tables = std::mem::take(&mut self.tables);
        let mut header = serde_json::to_value(&self)?;
        header.as_object_mut().unwrap().remove("tables");
        let mut start = serde_json::to_vec(&header)?;
        start.pop(); // Replace the closing brace with the streamed array.
        start.extend_from_slice(b",\"tables\":[");
        let mut reader: JsonReader = Box::new(std::io::Cursor::new(start));
        for (i, (t, file)) in tables.into_iter().zip(self.files).enumerate() {
            let mut meta = serde_json::to_value(t)?;
            meta.as_object_mut().unwrap().remove("rows");
            let mut prefix = if i == 0 { vec![] } else { vec![b','] };
            serde_json::to_writer(&mut prefix, &meta)?;
            prefix.pop();
            prefix.extend_from_slice(b",\"rows\":[");
            reader = Box::new(
                reader
                    .chain(std::io::Cursor::new(prefix))
                    .chain(file)
                    .chain(&b"]}"[..]),
            );
        }
        Ok(Box::new(reader.chain(&b"]}\n"[..])))
    }
}
