# Build, test and contribute

See the [contribution guide](../CONTRIBUTING.md) for checklists and review expectations. Start with a disposable fixture when testing connectors.

## Documentation

Use Node.js 22 or newer to build the static documentation from the repository root.

```sh
npm ci --prefix website --ignore-scripts
npm test --prefix website
python3 -m http.server 8000 --bind 127.0.0.1 --directory target/docs-preview
```

Visit [the local documentation](http://127.0.0.1:8000/DefneX/). See [site maintenance](../website/README.md) for navigation, browser checks and GitHub Pages configuration.

## Workspace Structure

```text
├── crates/
│   ├── replicator-core/        # Canonical CDC models, SchemaMapper, Config, Secrets, WorkspaceConfig
│   ├── replicator-engine/      # BatchAccumulator, FileCheckpointStore, PipelineRunner, Prometheus Metrics
│   ├── replicator-connectors/  # Oracle, Postgres, MSSQL, MongoDB, Couchbase, S3, Iceberg/Polaris, Kafka
│   ├── replicator-cli/         # `defnex` binary, CLI subcommands, Axum Web Control UI
│   └── replicator-tests/       # Protocol decoders, 25-pair matrix, checkpoint/resume, benchmarks
├── charts/defnex/              # Helm chart (Control Plane UI + per-job independent worker Pods)
└── Dockerfile                  # Multi-stage production container image
```

## Testing & Benchmarks

```bash
# Clippy check
cargo clippy --workspace --all-targets -- -D warnings

# Run all unit & integration tests
cargo test --workspace

# Optional console smoke test with Node.js 22 and a local Chrome installation
cargo build --locked --bin defnex
npm install --prefix target/ui-check --no-save --ignore-scripts playwright-core@1.66.0
NODE_PATH="$PWD/target/ui-check/node_modules" node scripts/ui-smoke.cjs

# Optional live S3 restart test. Use a fresh, disposable Compose project.
docker compose -p defnex-test -f docker-compose.test.yml up -d --wait s3
curl -fsS -X PUT http://127.0.0.1:19000/defnex-lake
REPLICATOR_LIVE_S3_ENDPOINT=http://127.0.0.1:19000 REPLICATOR_LIVE_S3_BUCKET=defnex-lake \
  cargo test --locked -p replicator-tests --test live_containers live_s3_parquet_roundtrip_when_configured -- --exact --nocapture
docker compose -p defnex-test -f docker-compose.test.yml down -v

# Run mini-batch pipeline benchmarks
cargo bench -p replicator-tests --bench pipeline_bench
```
