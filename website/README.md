# DefneX documentation site

The [documentation index](../docs/index.md) is the table of contents for GitHub and the static site. Each second-level heading becomes a navigation group. Add one bullet per guide with a short label, a local Markdown link, an em dash and a unique one-sentence description. The description also appears in search engine and social metadata. Keep each guide's title unique and link to other guides using relative GitHub Markdown links.

## Preview and check

Use Node.js 22 or newer and run from the repository root.

```sh
npm ci --prefix website --ignore-scripts
npm test --prefix website
node website/smoke.cjs
python3 -m http.server 8000 --bind 127.0.0.1 --directory target/docs-preview
```

Open [the local site](http://127.0.0.1:8000/DefneX/). The build checks the index, linked files and guide fragments, then writes static HTML, a sitemap, a local search index and assets to `target/docs-preview/DefneX/`. Chrome is required only for the browser test. The test starts its own loopback server and writes preview screenshots outside the publication directory.

The app binary and the documentation build are independent. No Node.js service is needed after the site is built. The build uses the current Git commit for repository links. Set `DOCS_REF` to a published commit when building from a source archive. Use `DOCS_URL` to override the canonical HTTPS URL for another host. For a fork, update the repository address, smoke test prefix and artifact path as well.

## GitHub Pages

The [Documentation workflow](../.github/workflows/docs.yml) checks documentation pull requests with read-only repository access. Once publishing is enabled, every push to `main` rebuilds the site so that source links point to the merged revision. Only a successful build on `main` can deploy.

1. Under **Settings → Pages**, choose **GitHub Actions** as the source. Limit the `github-pages` deployment environment to the intended branch.
2. Set the repository Actions variable `DOCS_PUBLISH` to `true` when ready to publish.
3. Run **Actions → Documentation → Run workflow** against `main` or merge a documentation change. The deployment job receives Pages and OIDC permissions. The build job has read access only.
4. Verify the canonical root, `console-quickstart/`, `quickstart/`, `sitemap.xml`, `404.html`, keyboard search and the GitHub source links. Open a screenshot at full size from a phone. Update the repository website only after the live root is reachable.

For a one-time branch-based preview, publish **only the contents** of the generated `DefneX/` directory from a dedicated Pages branch, with `.nojekyll` included. Never publish the preview parent, working tree or credentials. Switch to the Actions source before enabling automatic deployment.

## Repository discovery review

The project name, summary, supported sources and quickstart should be visible before the detailed operator material. Use the same spelling, **DefneX**, in repository metadata and prose. Keep the executable lowercase.

| Field | Recommended value |
| --- | --- |
| About | Rust change data capture (CDC) and database replication engine for PostgreSQL, Oracle, SQL Server, MongoDB, Couchbase, Kafka, S3 and Apache Iceberg. Includes a web console and Helm deployment. |
| Website | `https://mrtozkl.github.io/DefneX/` once published |
| Topics | `change-data-capture`, `cdc`, `database-replication`, `data-integration`, `rust`, `postgresql`, `oracle-database`, `sql-server`, `mongodb`, `couchbase`, `apache-kafka`, `amazon-s3`, `minio`, `apache-iceberg`, `data-masking`, `kubernetes`, `helm`, `prometheus` |
| Social preview | [1280 × 640 preview](social-preview.png). Run `node website/smoke.cjs --social` and review `target/docs-preview/preview-social.png` before replacing it. |

The workspace declares `MIT OR Apache-2.0`. Keep [LICENSE-MIT](../LICENSE-MIT) and [LICENSE-APACHE](../LICENSE-APACHE) in the repository root and release packages. Keep unreleased development documentation separate from tagged releases. No search placement or indexing time is guaranteed.

References include [GitHub repository topics](https://docs.github.com/en/repositories/managing-your-repositorys-settings-and-features/customizing-your-repository/classifying-your-repository-with-topics), [social previews](https://docs.github.com/en/repositories/managing-your-repositorys-settings-and-features/customizing-your-repository/customizing-your-repositorys-social-media-preview) and [Pages workflows](https://docs.github.com/en/pages/getting-started-with-github-pages/using-custom-workflows-with-github-pages).
