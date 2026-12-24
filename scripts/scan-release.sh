#!/usr/bin/env bash
# Run from the repository root. Build once and scan exactly the image that will ship.
set -euo pipefail
image="defnex:${GITHUB_SHA:-local-enterprise-check}"
out=target/security
mkdir -p "$out"
export TRIVY_DISABLE_TELEMETRY=true TRIVY_SKIP_VERSION_CHECK=true
opts=(--no-progress --offline-scan --scanners vuln)
trivy fs "${opts[@]}" --format cyclonedx --output "$out/cargo.cdx.json" Cargo.lock
docker build --target runtime -t "$image" .
docker run --rm --network none "$image" --help >/dev/null
docker save -o "$out/image.tar" "$image"
opts+=(--skip-db-update)
trivy image "${opts[@]}" --format cyclonedx --output "$out/image.cdx.json" --input "$out/image.tar"
for report in "$out/cargo.cdx.json" "$out/image.cdx.json"; do
  jq -e '.bomFormat == "CycloneDX" and (.components | length > 0)' "$report" >/dev/null
done
jq -e 'any(.components[]; (.purl // "") | startswith("pkg:cargo/"))' "$out/cargo.cdx.json" >/dev/null

# Retain all findings above, block high and critical findings that have fixes.
gate=(--severity HIGH,CRITICAL --ignore-unfixed --exit-code 1)
status=0
trivy fs "${opts[@]}" "${gate[@]}" Cargo.lock || status=1
trivy image "${opts[@]}" "${gate[@]}" --input "$out/image.tar" || status=1
exit "$status"
