# Release security

## What CI checks

The [CI workflow](../.github/workflows/ci.yml) runs [scan-release.sh](../scripts/scan-release.sh) on pull requests, merges, pushes to main, version tags and manual runs. It verifies the pinned scanner download, scans the [Rust lockfile](https://trivy.dev/docs/latest/coverage/language/rust/), builds the application with `cargo build --locked`, exports the runtime image and scans the exported image. The two [CycloneDX inventories](https://trivy.dev/docs/latest/supply-chain/sbom/) cover Cargo packages and the runtime filesystem separately. This includes the dependency tree even when the binary does not expose library metadata. The optional backup and PITR images are outside this release package.

Download the **security-reports** workflow artifact to inspect all findings, including issues with no available fix. The CI gate fails on scanner errors, empty inventories or a HIGH or CRITICAL finding with a known fix. Review open findings separately before promoting a build. Never use an empty report from a failed scan as evidence of a clean build. Review the pinned runtime digest and scanner versions regularly.

To reproduce on Linux, install Docker, Bash, jq and the Trivy version specified in CI, then run `bash scripts/scan-release.sh`. Internet access is needed to fetch tool databases, container layers and Rust packages on a cold machine. The script disables scanner telemetry. It writes reports and the exact image archive under `target/security`. The default application image runs as UID and GID 10001 without a shell. Use the binary entry point directly and give mounted data directories the appropriate write permissions.

## Signed artifacts

Each [published release](https://github.com/mrtozkl/DefneX/releases) provides the Linux AMD64 executable archive, Docker image archive, Cargo and image inventories, `SHA256SUMS` and `SHA256SUMS.sigstore.json`. Download all six files from the same tag into an empty directory. The binary archive includes the [MIT](../LICENSE-MIT) and [Apache-2.0](../LICENSE-APACHE) license texts.

Protect version tag creation and changes to the workflow. An authorized push of a release tag such as `v1.2.3` runs all checks and packages the scanned Docker archive, the Linux AMD64 executable from that same image and the two inventories. A separate job with GitHub OIDC access verifies the transferred checksums, [signs the checksum file with Cosign](https://docs.sigstore.dev/cosign/signing/signing_with_blobs/) and checks the signature against the workflow identity before uploading the versioned artifact. The signing job does not execute repository code. Its keyless signature uses public Sigstore services, so consider repository and workflow identity disclosure before using release tags in private installations.

Only the **defnex-vX.Y.Z-linux-amd64** artifact contains the signed release. It is stored with the Actions run. Preserve it in the approved release repository according to local retention rules. Creating a tag does not publish an image to a registry or create a public GitHub Release.

Extract the artifact to a clean directory. Set the expected tag and repository from a trusted release announcement. Use Cosign 3 and GNU coreutils to verify the bundle and all four payloads before extracting the executable or loading the image.

```bash
set -euo pipefail
repo=OWNER/REPOSITORY
tag=v1.2.3
cosign verify-blob \
  --certificate-identity "https://github.com/$repo/.github/workflows/ci.yml@refs/tags/$tag" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  --bundle SHA256SUMS.sigstore.json SHA256SUMS
sha256sum defnex-linux-amd64.tar.gz image.tar.gz cargo.cdx.json image.cdx.json | cmp - SHA256SUMS
```

If either verification fails, quarantine the downloaded package. Pull requests and branch builds do not receive signing permissions. A local test key can test file signing and verification, but only an authorized tagged run can validate the workflow's OIDC identity.
