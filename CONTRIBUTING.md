# Contributing to DefneX

For a new connector, a checkpoint format change or a large refactor, [open a proposal](https://github.com/mrtozkl/DefneX/issues/new/choose) first. Describe the source and destination, the expected event sequence and the smallest useful change. Small fixes and documentation edits can go straight to a pull request.

## Work on a focused change

1. Branch from the latest `main` in your fork. Keep unrelated cleanup in a separate PR.
2. Add a regression test for a bug. For a connector, cover malformed input and a restart partway through a batch. Compare the resulting keys, order and checkpoint with an uninterrupted run.
3. Update operator instructions for configuration, metrics or deployment changes. For UI changes include a screenshot with synthetic data.
4. Open a draft early for design feedback. Link relevant issues with `Fixes #123` or `Refs #123`. Use a short title describing the outcome, such as `Resume S3 reads at the saved row`.

## Check your work

Use stable Rust with Clippy and rustfmt. On Ubuntu install the build toolchain, pkg-config and OpenSSL development headers. Run these commands from the repository root.

```sh
rustup component add clippy rustfmt
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --locked
```

CI checks whitespace and runs rustfmt on each added or modified Rust file. Some untouched files still use older formatting. Check a file with `rustfmt --edition 2021 --config skip_children=true --check crates/replicator-cli/src/main.rs`. Omit `--check` to format it.

For deployment changes run `helm lint --strict charts/defnex` and `docker compose -f docker-compose.test.yml config --quiet`. For S3 changes run the [live restart test](docs/development.md#testing--benchmarks) against a disposable bucket. Look for `mode=LIVE` in its output. The standard test run uses a harness when the endpoint is unset.

## Documentation changes

Edit the source under [docs](docs/index.md). Register a new guide in the index and run the [site checks](website/README.md) before review. Include the expected output of a new tutorial and test its commands with disposable data.

## Request review

Fill in all three headings in the [PR template](.github/pull_request_template.md). Describe why the change matters, list checks and their results, and write a release note from the operator's perspective. Use `None` when there is no user impact. For compatibility changes explain how to upgrade, resume and roll back.

Keep credentials, raw production events, private endpoints and sensitive logs out of public discussions. Review the code and its behavior respectfully. Address feedback in focused commits, explain tradeoffs and request another review when ready. Changes to the diff invalidate earlier approvals.
