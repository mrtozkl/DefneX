# Maintaining Defnex

## Review and merge

Triage bugs by reproducibility and risk of lost or duplicated events. Ask for a synthetic example before requesting more logs. For proposals agree on scope and acceptance tests before splitting the work into issues. Apply `bug` or `enhancement` as appropriate. The labeler maintains `area/*` from changed paths after its workflow lands on the default branch.

Review the diff, tests and operator documentation. Check that a restart preserves source positions, a batch is durable before acknowledgement, and monitoring distinguishes applied events from failed ones. For a dependency update, read the upstream changes and inspect the lockfile.

The [main ruleset](../.github/rulesets/main.json) defines the following requirements.

- A pull request up to date with `main`, one approval from a reviewer with write access other than the author and all review conversations resolved. New reviewable changes dismiss stale approvals.
- **CI gate** combines Rust quality, Linux and Windows tests, the live S3 check on Linux and deployment checks. Failed, cancelled or skipped prerequisites block the gate.
- **PR description** checks the title and three sections on every edit. Dependabot uses its generated description. Merge groups run the validator tests and the full CI suite.

The repository owner is the default reviewer in [CODEOWNERS](../.github/CODEOWNERS). A second maintainer with write access must review the owner's changes. Ask for a specialist when a connector or protocol changes. Reviewers should verify the claims in the PR description even when the automated checks pass.

## Configure a repository

GitHub does not apply ruleset files automatically. After both check names appear on a PR, open **Settings → Rules → Rulesets**. Import the JSON from this repository if the rule is absent. Compare any existing rule first to avoid duplicates. Confirm the two GitHub Actions checks, the approval count and the target branch before saving. The file also blocks deletion and force pushes to `main`. Keep the live rule and JSON in sync when changing job names.

Only the labeler runs on `pull_request_target`. Keep it isolated from PR code and use the base branch configuration. The other workflows need read access only. Test description changes with `python3 -B -m unittest discover -s .github/scripts`.

## Prepare a release

1. Review merged PRs since the last tag. Add `breaking-change` to incompatible changes and `skip-changelog` only for internal changes that can be omitted. Create these labels on first use.
2. Update the workspace version, lockfile, Helm chart version, app version and image tag together in a reviewed PR.
3. Verify CI on the release commit and build with `cargo build --release --locked --bin defnex`. Smoke-test the container and render the chart with the intended image tag.
4. Draft a GitHub release for the reviewed commit. Use **Generate release notes** with the [category configuration](../.github/release.yml). Edit the result using the PR release notes, especially checkpoint compatibility, migration steps and known limitations. Check that every user-facing change appears before publishing.
