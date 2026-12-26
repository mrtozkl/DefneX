const icons = {
  menu: 'M3 6h18M3 12h18M3 18h18',
  search: 'M17 10a7 7 0 1 1-14 0 7 7 0 0 1 14 0ZM15 15l6 6',
  moon: 'M21 13A9 9 0 1 1 11 3a7 7 0 0 0 10 10Z',
  sun: 'M17 12a5 5 0 1 1-10 0 5 5 0 0 1 10 0ZM12 2v2M12 20v2M2 12h2m16 0h2M5 5l1.5 1.5m11 11L19 19M5 19l1.5-1.5m11-11L19 5',
  arrow: 'M4 12h16m-6-6 6 6-6 6',
  external: 'M7 17 17 7M7 7h10v10',
  terminal: 'M3 4h18v16H3zM7 9l3 3-3 3m6 0h4',
  graph: 'M9 3h6v5H9zM3 16h6v5H3zm12 0h6v5h-6zm-3-8v4m-6 4v-4h12v4',
  screen: 'M3 4h18v13H3zM3 8h18m-9 9v4m-4 0h8',
  close: 'M6 6l12 12M18 6 6 18',
}
const icon = (name) =>
  `<svg aria-hidden="true" width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="${icons[name]}"/></svg>`

function navigation(current, { pages, esc }) {
  return pages
    .map((p, i) => {
      const heading = i > 0 && p.group !== pages[i - 1].group ? '<h2>' + esc(p.group) + '</h2>' : ''
      return `${heading}<a href="${p.href}"${p === current ? ' aria-current="page"' : ''}>${esc(p.label)}</a>`
    })
    .join('\n')
}

function header({ root, repo, ref }) {
  return `<a class="skip" href="#main">Skip to content</a>
  <header><div class="bar">
    <button id="menu" aria-label="Open navigation" aria-controls="nav" aria-expanded="false">${icon('menu')}</button>
    <a class="brand" href="${root}"><img src="${root}assets/mark.svg" width="34" height="34" alt="">DefneX</a>
    <span class="docs">Docs</span>
    <a class="edition" href="${repo}/tree/${ref}" title="View the documented revision on GitHub">Development ${icon('external')}</a>
    <button id="search" aria-label="Search documentation">${icon('search')}<span>Search documentation</span><kbd>Ctrl K</kbd></button>
    <button id="theme" aria-label="Switch color theme" title="Switch color theme">${icon('moon')}${icon('sun')}</button>
    <a class="repo" href="${repo}">GitHub ${icon('external')}</a>
  </div></header>
  <dialog aria-label="Search documentation">
    <div class="query">${icon('search')}<input type="search" aria-label="Search pages" placeholder="Search pages and sections" autocomplete="off"><button aria-label="Close search">${icon('close')}</button></div>
    <p id="status" role="status"></p><div id="results"></div>
  </dialog>`
}

function home(page, { root, esc }) {
  const sections = page.body
    .slice(page.body.indexOf('<h2'))
    .replaceAll('</a> — ', '</a> ')
    .replace(/<li><a href="([^"]+)">/g, (tag, url) => {
      const symbol = { 'console-quickstart': 'screen', quickstart: 'terminal', architecture: 'graph' }[
        url.split('/').at(-2)
      ]
      return symbol ? tag + icon(symbol) : tag
    })
  return `<div class="hero">
    <div><div class="eyebrow">Change data capture</div>
    <h1>${esc(page.title)}</h1>
    ${page.body.match(/<p>.*?<\/p>/s)[0]}
    <div class="actions"><a href="${root}console-quickstart/">Start in the web console ${icon('arrow')}</a>
    <a href="${root}quickstart/">Use the CLI</a></div></div>
    <img width="320" height="208" src="${root}assets/flow.svg" alt="Changes from multiple sources flow through one replication worker to separate targets.">
  </div><div class="catalog">${sections}</div>`
}

function article(page, { pages, repo, ref, root, esc }) {
  const index = pages.indexOf(page)
  const jump = (p, text) => (p ? `<a href="${p.href}"><small>${text}</small>${esc(p.label)}</a>` : '')
  return `<div class="crumb"><a href="${root}">Docs</a><span>/</span>${esc(page.group)}</div>
    <article>${page.body}</article>
    <div class="revision"><a href="${page.source}">View source ${icon('external')}</a>
    <a href="${repo}/issues/new/choose">Report an issue ${icon('external')}</a></div>
    <nav class="pages" aria-label="Adjacent pages">${jump(pages[index - 1], '← Previous')}${jump(pages[index + 1], 'Next →')}</nav>`
}

export function renderPage(page, ctx) {
  const { root, base, esc, repo } = ctx
  const first = page.slug === 'index'
  const title = first
    ? 'DefneX documentation | Change data capture and replication in Rust'
    : page.title + ' | DefneX documentation'
  const url = new URL(page.href, base).href
  const schema = {
    '@context': 'https://schema.org',
    '@type': first ? 'WebSite' : 'TechArticle',
    name: page.title,
    description: page.description,
    url,
    inLanguage: 'en',
    about: {
      '@type': 'SoftwareSourceCode',
      name: 'DefneX',
      codeRepository: repo,
      programmingLanguage: 'Rust',
    },
  }
  const toc = page.headings
    .filter((h) => h.tag === 'h2' || h.tag === 'h3')
    .map((h) => `<a class="${h.tag}" href="#${esc(h.id)}">${esc(h.title)}</a>`)
    .join('\n')
  return `<!doctype html>
<html lang="en" data-root="${root}">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>${esc(title)}</title>
<meta name="description" content="${esc(page.description)}">
<link rel="canonical" href="${url}">
<link rel="icon" href="${root}assets/mark.svg" type="image/svg+xml">
<meta property="og:type" content="${first ? 'website' : 'article'}">
<meta property="og:site_name" content="DefneX">
<meta property="og:title" content="${esc(title)}">
<meta property="og:description" content="${esc(page.description)}">
<meta property="og:url" content="${url}">
<meta property="og:image" content="${base}assets/social-preview.png">
<meta property="og:image:width" content="1280">
<meta property="og:image:height" content="640">
<meta property="og:image:alt" content="DefneX captures changes across databases, streams and data lakes with Rust.">
<meta name="twitter:card" content="summary_large_image">
<script type="application/ld+json">${JSON.stringify(schema).replaceAll('<', '\\u003c')}</script>
<script>try{document.documentElement.dataset.theme=localStorage.getItem('defnex-theme')||(matchMedia('(prefers-color-scheme: dark)').matches?'dark':'light')}catch{}</script>
<link rel="stylesheet" href="${root}assets/site.css">
<script defer src="${root}assets/site.js"></script>
</head>
<body>${header(ctx)}
<div class="shell${first ? ' home' : ''}">
<nav aria-label="Documentation" id="nav">${navigation(page, ctx)}</nav>
<main id="main">${first ? home(page, ctx) : article(page, ctx)}
<footer>DefneX documentation · Development build · <a href="${repo}/blob/${ctx.ref}/CONTRIBUTING.md">Contribute</a></footer>
</main>
${first ? '' : `<aside><strong>On this page</strong>${toc}</aside>`}
</div></body></html>`
}

export function renderMissing({ root }) {
  return `<!doctype html><html lang="en"><head><meta charset="utf-8">
  <meta name="viewport" content="width=device-width,initial-scale=1">
  <meta name="robots" content="noindex"><title>Page not found | DefneX</title>
  <link rel="stylesheet" href="${root}assets/site.css"></head>
  <body><main class="missing"><div class="eyebrow">DefneX · 404</div><h1>Page not found</h1>
  <p><a href="${root}">Browse the documentation</a> or <a href="${root}troubleshooting/">open troubleshooting</a>.</p></main></body></html>`
}
