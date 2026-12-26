# Synthetic PostgreSQL and Oracle datasets

## Preview rows in the console

1. Open **Connections → Synthetic data** and choose a saved PostgreSQL or Oracle **Database connection**. Pick **Schema** and **Source table**. For a small test use **Rows to generate** `100` and **Seed** `42`.
2. Open **Sampling, privacy and business rules** to mark any additional sensitive columns. Leave **External LLM connection** on **Statistics only** and **Destination** blank for a read-only run.
3. Choose **Generate**. Check for **Read-only preview** and inspect up to five rows per table. Expand **Quality** and check [protected columns](#quality-sensitive-fields-and-business-rules) before choosing **Download JSON**. The download includes the full generated dataset.

![Synthetic data form for a saved connection, source table and generation options](ui-synthetic.png)

The generator follows outgoing foreign keys recursively, including across schemas. Selecting orders can generate both customers and their regions. Tables that only reference orders are outside this selection. To generate text labels with a model you already serve, [add an external LLM connection](#external-llm-connections-and-privacy).

## Choose an output

| Goal | Console destination | CLI options | Result |
| --- | --- | --- | --- |
| Preview and export | Leave blank | Omit `--output-schema` | Read-only generation and a full JSON file |
| Save PostgreSQL tables | New schema name | `--output-schema demo_orders` | New schema and tables in the selected database, plus JSON |
| Save Oracle tables | Separate existing owner | `--output-schema SYNTH` | New tables in that owner, plus JSON. See [Oracle setup](#oracle-setup-and-limits) |
| Save a large dataset with a small report | Choose a destination and check **Save to the database without a full JSON download** | Add `--summary-only` to either save command | All rows in the database and a JSON report with statistics, counts and up to five example rows per table |

The console allows generation for administrators and LDAP groups with the corresponding generation permissions. The audit log records synchronous requests as `synthetic.generate` and background requests as `synthetic.start` and `synthetic.control`. The CLI uses the same saved credentials. Replace the example connection IDs and column names with names from your workspace.

```sh
defnex synthetic --workspace defnex.toml --secrets secrets.env --database orders-db --schema public --table orders --rows 500 --seed 42 > orders.json
defnex synthetic --database orders-db --table orders --rows 50000 --llm inference --output-schema demo_orders --summary-only > summary.json
defnex synthetic --database orders-db --table orders --rows 50000 --sample-rows 20000 --sensitive buyer_phone --rule "amount >= 0" --rule "ordered < delivered" > checked.json
defnex synthetic --database oracle-sandbox --schema SALES --table ORDERS --rows 50000 --output-schema SYNTH --summary-only > oracle-summary.json
```

## Generation and integrity

- A read-only snapshot profiles all visible rows. Each unprotected column reports NULL and distinct counts. Where applicable the profile includes range, mean, population standard deviation and quartiles. Text measurements use character counts, booleans use 0 or 1, and dates and timestamps use Unix seconds in UTC. Profiling runs full scans and sorts. PostgreSQL applies a 60-second timeout per statement.
- A seeded joint sample models NULL patterns, repeated categories and relationships. Use **Sampling, privacy and business rules** or `--sample-rows` to change the default of 8,192 rows per table. The graph shares a one-million-cell budget. Oracle also budgets 12,000 sampled rows across tables, counting each group of 16 measurement expressions separately to limit open cursors. The report shows actual sample sizes. The JSON profile reports the ten largest text category counts without the labels and the strongest Pearson correlation per non-key numeric or temporal column with at least eight paired observations. Strong correlations reduce the noise used to smooth high-cardinality observations within the measured range. Within each batch, the generator restores the joint ranks of numeric and temporal observations after smoothing. This helps preserve nonlinear relationships and leaves NULL positions untouched. Reproducibility depends on unchanged physical rows, the generator version and model responses.
- Each non-null foreign key tuple points to a single generated parent row. Repeated references share a parent within each batch and sample pass. Keys propagate through chains and self-references. Each batch validates references and ordinary unique keys. Generated key sequences advance across batches.
- PostgreSQL saves require permission to create a schema. One transaction creates new tables with source types, checks and indexes, inserts the rows and validates foreign keys against the new tables. A constraint failure rolls back the entire schema. Foreign keys preserve SIMPLE or FULL matching and use the default NO ACTION behavior. Both engines leave existing tables, sequences and CDC checkpoints untouched. Preview does not execute database checks. The new tables omit triggers, defaults and identity generators. Related tables must have distinct table names when saved to one schema.
- Choose any positive row count that fits the destination types, key space and available resources. Generation processes up to 2,048 root rows per batch, shrinking the batch for wide graphs. Full JSON exports use temporary disk space proportional to the dataset and stream to the client after validation. For large database loads select **Save to the database without a full JSON download** or use `--output-schema NAME --summary-only`. This skips the temporary export files and returns statistics, row counts and up to five rows per table.
- Supported columns include PostgreSQL integer, floating point, numeric, boolean, text, varchar, char, UUID, date and timestamp types. Unsupported PostgreSQL types, computed PostgreSQL columns and empty required samples fail explicitly. Profiling supports 32 tables and 128 columns per table within a joint sample budget of 1,000,000 cells including links. Generated text values have a maximum length of 256 characters.

## Quality, sensitive fields and business rules

The `quality` object for each table compares every generated row before database type conversion with the source profile. The 0–100 score averages comparable columns, excluding primary, unique, foreign and protected fields. Each column averages applicable similarities for the NULL fraction, mean error relative to the full source range, quartile-bin frequencies (one minus total variation against the joint sample) and strongest Pearson correlation (one minus half the absolute difference). Text uses character length and binary data uses byte length. A missing score indicates no comparable fields. The score measures selected statistics and cannot certify privacy or business correctness.

Automatic detection uses column names and database-side text patterns for potential personal identifiers, phone numbers, email addresses and financial identifiers. Add exact column names separated by commas in the drawer or repeat `--sensitive`. Each name applies to all selected tables. Protection follows both ends of a foreign key. Protected source statistics are redacted from reports and protected fields are omitted from LLM prompts. Synthetic text, UUID and binary placeholders use a prefix checked against the source column. Choose another seed if the prefix is already present. Sensitive numbers and dates use values above the visible maximum. A small type, incompatible constraint, boolean or exhausted key space can prevent generation. Names, aggregate values and unmarked fields can still reveal information. Review the classification before sharing an export.

Root table rules compare numbers, dates or timestamps. Use spaces around `<`, `<=`, `>`, `>=` or `=`. Compare compatible columns or a numeric column with a numeric constant. Enter comma-separated comparisons or repeat `--rule`. Rules adjust the left field, skip NULL comparisons and reject changes to keys and protected fields. The generator checks all rules together before saving each batch. SQL expressions are unsupported.

## Background generation

Choose **Run in background** to keep working after closing the drawer. Reopen **Synthetic data** to see progress, pause, resume, cancel or view a result. Actions take effect between phases and batches. A paused job retains its session and any open transaction. Resume uses the same server process and requires the database connection to remain available. Cancellation before the commit phase rolls back destination inserts. Results stay available to users with `synthetic.read` for one hour or until removed. Full exports use temporary files. The server supports four active jobs and retains up to 32 jobs including completed results. Server restarts discard job state.

Authorized users can submit the following JSON to `POST /api/synthetic/jobs` for a background export or `POST /api/synthetic` for a synchronous response. Both endpoints require `database_id`, `schema`, `table`, `rows` and `seed`. Omitting `output_schema` keeps the database read-only.

```json
{
  "database_id": "orders-db",
  "schema": "public",
  "table": "orders",
  "rows": 50000,
  "seed": 42,
  "sample_rows": 8192,
  "rules": ["amount >= 0"]
}
```

The background endpoint returns HTTP 202 and a job `id`. Use that ID on the same server instance.

| Request | Purpose |
| --- | --- |
| `GET /api/synthetic/jobs` | Inspect each job's phase, completed root rows, requested total and any error |
| `POST /api/synthetic/jobs/{id}/pause` | Pause at the next processing boundary |
| `POST /api/synthetic/jobs/{id}/resume` | Continue a paused job |
| `POST /api/synthetic/jobs/{id}/cancel` | Cancel an active job before commit |
| `GET /api/synthetic/jobs/{id}` | Download a result once the phase is `ready` |
| `POST /api/synthetic/jobs/{id}/remove` | Discard the retained result or clear a failed or cancelled job. Saved database tables remain in place |

## Oracle setup and limits

Use exact Oracle owner and table names, usually uppercase. The CLI defaults to the uppercase login owner. For the example above, connect as `SYNTH` with tablespace quota, `CREATE TABLE`, and read access to `SALES.ORDERS` and all referenced tables. All relevant constraint metadata must be visible. DefneX does not create Oracle users or require LogMiner. Preview only needs read access.

DefneX checks for name collisions, creates empty tables and adds primary, unique and deferred foreign key constraints. It also recreates enabled CHECK constraints and virtual columns for supported row-local expressions. Standalone indexes are omitted. Virtual columns are computed in Oracle and excluded from generated JSON rows. Virtual expressions require dictionary access to `DATA_DEFAULT_VC`. Unsupported functions, expressions, virtual keys and incomplete metadata fail before writing. Oracle commits DDL implicitly, so a failed load can leave empty tables. All destination inserts share one transaction. The generator checks foreign keys and row counts before committing. Large loads use extra sessions and temporary staging space in the destination owner. If the process or database stops during a load, check for leftover `DX_STG_*` tables.

The Oracle adapter supports ordinary ROWID tables with `NUMBER`, `FLOAT`, `BINARY_FLOAT`, `BINARY_DOUBLE`, `CHAR`, `NCHAR`, `VARCHAR2`, `NVARCHAR2`, `DATE`, `TIMESTAMP` variants, `RAW(16)`, `CLOB`, `NCLOB` and `BLOB`. Oracle dates retain time of day. Numeric distributions use floating-point calculations. LOB length statistics cover the full value. Distinct counts use the first 256 characters or bytes. Generated LOBs contain up to 256 characters or bytes, with BLOBs represented as hexadecimal in JSON. The adapter splits UTF-8 strings for binding and wide rows into column groups, then joins them by row number before validating the transaction. Very large SQL expressions and dependency graphs can still encounter driver or session limits.

## External LLM connections and privacy

**Statistics only** makes no LLM requests. DefneX is an HTTP client. It never installs models, launches inference services or manages their lifecycle. The built-in profiles `vllm` and `ollama` point to existing services on the DefneX host at `http://127.0.0.1:8000/v1` and `http://127.0.0.1:11434`. In a container use an address reachable from that container.

With `synthetic.provider.add`, open the Synthetic data drawer and choose **Add external LLM connection**, enter a new profile name, protocol, base URL, served model and optional token, then choose **Test model** or **Save connection**. The test sends only a fictional prompt. **Test selected model** checks a saved profile. The server stores a generated credential reference in `llms.toml` and the token in the configured secrets file. Existing names cannot be overwritten in the drawer. Use trusted endpoints and protect the admin console and secrets file.

For file-based configuration, copy [llms.example.toml](../llms.example.toml) to `llms.toml` beside the workspace TOML on the server. Each section names a selectable connection. The file is read on each drawer opening and generation request. Using a built-in name overrides its address. Restrict file write access to trusted operators.

```toml
[inference]
protocol = "vllm"
base_url = "https://inference.example.com/v1"
model = "my-served-model"
api_key_env = "INFERENCE_TOKEN"
```

Choose **inference** in the drawer or pass `--llm inference`. Override the served name with `--model`. For compatibility, `--model` alone uses the Ollama profile. The optional `api_key_env` names a Bearer token in the secrets file or process environment. Omit it for unauthenticated services. Use HTTPS for remote credentials. Only the profile name, protocol and default model appear in the console.

Protocols `vllm` and `openai` use Chat Completions. Specify an API base such as `https://host/v1` or `https://host/prefix/v1`. A bare host uses `/v1/chat/completions`. For `ollama`, specify the server root or its `/api` base. The client posts to `/api/generate`. Redirects and proxies are disabled. Generation sends table and column names, types and aggregate text statistics for eligible fields only. The model supplies short labels for eligible text fields once per run. If every text field is protected or ineligible, use **Statistics only**. Rust generates the rows, email placeholders and relationships. Model connection errors or invalid labels fail the run before schema creation.

Treat profiles and output as sensitive. Small groups, low-cardinality numbers, dates and aggregate extremes can reveal source values. This feature provides no formal privacy guarantee.

## Synthetic data integration tests

Run `cargo test --locked -p replicator-connectors synthetic` for the local tests. The following live tests are opt-in and use separate fixtures.

To test an existing vLLM service with fictional brand data, set `DEFNEX_SYNTHETIC_VLLM_URL` and `DEFNEX_SYNTHETIC_VLLM_MODEL`, plus `DEFNEX_SYNTHETIC_VLLM_TOKEN` if required. Run `cargo test -p replicator-connectors live_vllm_synthetic -- --ignored`. This test never starts the model server.

To run the database integration test, set `DEFNEX_SYNTHETIC_TEST_PG` to a connection string for an **empty disposable PostgreSQL database**. The test creates fixture tables and schemas. Run `cargo test -p replicator-connectors live_postgres_synthetic -- --ignored`.

After the PostgreSQL test, build `replicator-cli` in debug mode and run `node scripts/synthetic-smoke.cjs` with the same disposable fixture. It exercises provider creation, a simulated vLLM endpoint, rules, sensitive fields, pause, resume, concurrent downloads and cancellation.

For Oracle Free (tested on 23.9), run [the SQL*Plus fixture](../scripts/oracle-synthetic-test.sql) as an administrator in an **empty disposable FREEPDB1**. Set `DEFNEX_SYNTHETIC_ORACLE_PORT` to the local listener port and `DEFNEX_SYNTHETIC_ORACLE_PASSWORD` to the fixture password. Run `cargo test -p replicator-connectors live_oracle_synthetic -- --ignored`. It writes 10,001 orders to `SYN_DST`, checks composite references, LOBs, virtual columns, CHECK constraints and wide rows, and tests rollback on numeric overflow. Use a fresh fixture for each run.
