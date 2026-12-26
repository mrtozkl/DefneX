// Generate a static site from the same Markdown that readers see on GitHub.
import {
  readFileSync,
  writeFileSync,
  mkdirSync,
  readdirSync,
  existsSync,
  statSync,
  copyFileSync,
} from 'node:fs'
import { fileURLToPath } from 'node:url'
import { posix as path } from 'node:path'
import { execFileSync } from 'node:child_process'
import assert from 'node:assert/strict'
import MarkdownIt from 'markdown-it'
import GithubSlugger from 'github-slugger'
import hljs from 'highlight.js'
import { renderPage, renderMissing } from './layout.mjs'

process.chdir(fileURLToPath(new URL('../', import.meta.url)))
const repo = 'https://github.com/mrtozkl/DefneX'
const preview = !process.env.DOCS_REF && !process.env.GITHUB_SHA
const ref =
  process.env.DOCS_REF ||
  process.env.GITHUB_SHA ||
  execFileSync(
    'git',
    ['-c', 'safe.directory=' + process.cwd().replaceAll('\\', '/'), 'rev-parse', 'HEAD'],
    { encoding: 'utf8' },
  ).trim()
assert.match(ref, /^[a-zA-Z0-9_./-]+$/)
const base = new URL(process.env.DOCS_URL || 'https://mrtozkl.github.io/DefneX/')
assert(base.protocol === 'https:' && /^\/[\w/-]*\/$|^\/$/.test(base.pathname))
const root = base.pathname
const output = 'target/docs-preview' + root
const read = (file) => readFileSync(file, 'utf8').replaceAll('\r\n', '\n')
const write = (file, data) => {
  mkdirSync(output + path.dirname(file), { recursive: true })
  writeFileSync(output + file, data)
}
const manifest = read('docs/index.md')
const pages = [
  {
    slug: 'index',
    label: 'Overview',
    group: 'Documentation',
    href: root,
    description:
      'Learn DefneX, a Rust change data capture and database replication engine. Run a PostgreSQL tutorial, compare connectors and operate reliable CDC pipelines.',
  },
]
let group
for (const line of manifest.split('\n')) {
  if (line.startsWith('## ')) group = line.slice(3)
  if (!line.startsWith('- ')) continue
  const fields = line.match(/^- \[([^\]]+)\]\(([\w-]+)\.md\) — (.+)$/)
  assert(fields && group, 'Invalid navigation entry: ' + line)
  const [, label, slug, description] = fields
  pages.push({ label, slug, group, description, href: root + slug + '/' })
}
for (const page of pages) page.file = 'docs/' + page.slug + '.md'
const byPath = new Map(pages.map((page) => [page.file, page]))
assert.deepEqual(
  pages.map((p) => p.slug + '.md').sort(),
  readdirSync('docs')
    .filter((p) => p.endsWith('.md'))
    .sort(),
  'Register each Markdown file exactly once in docs/index.md',
)

const md = new MarkdownIt({
  html: false,
  highlight(code, lang) {
    if (lang && hljs.getLanguage(lang))
      return hljs.highlight(code, { language: lang, ignoreIllegals: true }).value
    return ''
  },
})
const esc = md.utils.escapeHtml
md.renderer.rules.table_open = () => '<div class="table-scroll" tabindex="0"><table>'
md.renderer.rules.table_close = () => '</table></div>'
const renderImage = md.renderer.rules.image
md.renderer.rules.image = (tokens, i, options, env, renderer) => {
  const img = renderImage(tokens, i, options, env, renderer)
  const src = tokens[i].attrGet('src')
  // Only link standalone screenshots. Preserve links authored in Markdown.
  if (tokens.length !== 1 || !src.startsWith(root + 'assets/ui-')) return img
  return `<a class="screenshot" href="${esc(src)}" title="Open full-size screenshot">${img}</a>`
}
const plain = (token) =>
  token.children
    .filter((t) => ['text', 'code_inline', 'softbreak', 'image'].includes(t.type))
    .map((t) => t.content)
    .join('')
const search = []
const checks = []
const assetPaths = new Set()

function rewrite(file, token) {
  const key = token.type === 'image' ? 'src' : 'href'
  const raw = token.attrGet(key)
  if (/^(https?:|mailto:)/.test(raw)) return
  const [name, hash] = raw.split('#')
  const target = name ? path.normalize(path.join(path.dirname(file), decodeURIComponent(name))) : file
  assert(!target.startsWith('../') && existsSync(target), file + ' has a missing destination: ' + raw)
  const linked = byPath.get(target)
  if (linked) {
    if (hash) checks.push({ file, linked, hash: decodeURIComponent(hash) })
    token.attrSet(key, linked.href + (hash ? '#' + hash : ''))
  } else if (preview && target === 'website/README.md') {
    token.attrSet(key, root + 'source/website.txt')
  } else if (/^docs\/ui-[a-z-]+\.png$/.test(target)) {
    assetPaths.add(target)
    token.attrSet(key, root + 'assets/' + path.basename(target))
    if (key === 'src') {
      // Reserve the PNG's aspect ratio before lazy loading, including on fragment navigation.
      const png = readFileSync(target)
      assert.equal(png.toString('ascii', 12, 16), 'IHDR', target)
      token.attrSet('width', String(png.readUInt32BE(16)))
      token.attrSet('height', String(png.readUInt32BE(20)))
      token.attrSet('loading', 'lazy')
    }
  } else {
    const type = statSync(target).isDirectory() ? 'tree' : 'blob'
    token.attrSet(key, `${repo}/${type}/${ref}/${target}${hash ? '#' + hash : ''}`)
  }
}

function parse(page) {
  const tokens = md.parse(read(page.file), {})
  const slugger = new GithubSlugger()
  page.headings = []
  let section
  for (const [i, token] of tokens.entries()) {
    if (token.type === 'heading_open') {
      const title = plain(tokens[i + 1])
      const id = slugger.slug(title)
      token.attrSet('id', id)
      if (token.tag === 'h1') {
        assert(!page.title, page.file + ' must have a single title')
        page.title = title
      }
      page.headings.push({ tag: token.tag, title, id })
      section = {
        page: page.label,
        title,
        url: page.href + (token.tag === 'h1' ? '' : '#' + id),
        text: '',
      }
      search.push(section)
    }
    if (token.type !== 'inline') continue
    for (const child of token.children) {
      if (child.type === 'link_open' || child.type === 'image') rewrite(page.file, child)
    }
    if (section && tokens[i - 1]?.type !== 'heading_open') section.text += plain(token) + ' '
  }
  assert(page.title, 'No title in ' + page.file)
  page.body = md.renderer.render(tokens, md.options, {})
}

for (const page of pages) parse(page)
for (const file of ['README.md', 'CONTRIBUTING.md', 'ENTERPRISE-TODO.md']) {
  for (const token of md.parse(read(file), {})) {
    for (const t of token.children ?? [])
      if (t.type === 'link_open' || t.type === 'image') rewrite(file, t)
  }
}
for (const { file, linked, hash } of checks) {
  assert(
    linked.headings.some((h) => h.id === hash),
    `${file} points to a missing heading: ${linked.file}#${hash}`,
  )
}
const context = { pages, base, root, ref, repo, esc }
if (preview) write('source/website.txt', read('website/README.md'))
for (const page of pages) {
  page.source = preview ? root + 'source/' + page.slug + '.txt' : repo + '/blob/' + ref + '/' + page.file
  if (preview) write('source/' + page.slug + '.txt', read(page.file))
  write(page.href.slice(root.length) + 'index.html', renderPage(page, context))
}
write('404.html', renderMissing(context))
write('.nojekyll', '')
write('search.json', JSON.stringify(search))
write(
  'sitemap.xml',
  `<?xml version="1.0" encoding="UTF-8"?>
<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
${pages.map((p) => '  <url><loc>' + esc(new URL(p.href, base).href) + '</loc></url>').join('\n')}
</urlset>
`,
)
mkdirSync(output + 'assets', { recursive: true })
for (const file of [
  ...assetPaths,
  'website/site.css',
  'website/site.js',
  'website/mark.svg',
  'website/flow.svg',
  'website/social-preview.png',
]) {
  copyFileSync(file, output + 'assets/' + path.basename(file))
}
console.log(
  `${pages.length} pages, ${checks.length} section links, ${search.length} searchable sections. Output: ${output}`,
)
