const $ = (selector) => document.querySelector(selector)
const html = document.documentElement
const nav = $('#nav')
const menu = $('#menu')
const dialog = $('dialog')
const input = $('dialog input')
const results = $('#results')
const statusText = $('#status')
const active = $('#nav [aria-current]')
if (active.offsetTop > nav.clientHeight - 80) nav.scrollTop = active.offsetTop - 100

function setMenu(open) {
  menu.setAttribute('aria-expanded', String(open))
  nav.classList.toggle('open', open)
}
menu.onclick = () => setMenu(!nav.classList.contains('open'))
document.addEventListener('click', (event) => {
  if (!nav.contains(event.target) && !menu.contains(event.target)) setMenu(false)
})
$('#theme').onclick = () => {
  const theme = html.dataset.theme === 'dark' ? 'light' : 'dark'
  html.dataset.theme = theme
  try {
    localStorage.setItem('defnex-theme', theme)
  } catch {}
}
for (const heading of document.querySelectorAll('main h2, main h3')) {
  const link = document.createElement('a')
  link.href = '#' + heading.id
  link.className = 'anchor'
  link.setAttribute('aria-label', 'Link to ' + heading.textContent)
  link.textContent = '#'
  heading.append(link)
}
for (const pre of document.querySelectorAll('pre')) {
  const code = pre.querySelector('code')
  const wrap = document.createElement('div')
  wrap.className = 'sample'
  const button = document.createElement('button')
  button.textContent = 'Copy'
  button.setAttribute('aria-label', 'Copy code')
  button.onclick = async () => {
    try {
      await navigator.clipboard.writeText(code.textContent)
      button.textContent = 'Copied'
    } catch {
      const selection = window.getSelection()
      selection.selectAllChildren(code)
      button.textContent = 'Selected'
    }
    setTimeout(() => {
      button.textContent = 'Copy'
    }, 1800)
  }
  pre.before(wrap)
  wrap.append(pre, button)
}
const anchors = [...document.querySelectorAll('aside a')]
const locations = anchors.map((link) => document.getElementById(decodeURIComponent(link.hash.slice(1))))
function scrollSpy() {
  const index = locations.findLastIndex((heading) => heading.getBoundingClientRect().top <= 120)
  anchors.forEach((link, i) => link.classList.toggle('here', i === index))
}
if (anchors.length) {
  scrollSpy()
  addEventListener('scroll', scrollSpy, { passive: true })
}

let index
async function openSearch() {
  setMenu(false)
  dialog.showModal()
  input.focus()
  input.select()
  if (!index) {
    statusText.textContent = 'Loading search…'
    try {
      const response = await fetch(html.dataset.root + 'search.json')
      if (!response.ok) throw Error('Search unavailable')
      index = await response.json()
    } catch {
      statusText.textContent = 'Search is unavailable. Use the documentation menu or try again.'
      return
    }
  }
  filter()
}
function filter() {
  if (!index) return
  const words = input.value.trim().toLowerCase().split(/\s+/).filter(Boolean)
  const matching = []
  for (const entry of index) {
    const title = entry.title.toLowerCase()
    const page = entry.page.toLowerCase()
    const content = entry.text.toLowerCase()
    let rank = 0
    for (const word of words) {
      const score =
        title === word
          ? 10
          : title.includes(word)
            ? 6
            : page.includes(word)
              ? 3
              : content.includes(word)
                ? 1
                : 0
      if (!score) {
        rank = -1
        break
      }
      rank += score
    }
    if (!words.length && entry.url.includes('#')) continue
    if (rank >= 0) matching.push({ entry, rank })
  }
  results.replaceChildren()
  for (const { entry } of matching.sort((a, b) => b.rank - a.rank).slice(0, 25)) {
    const link = document.createElement('a')
    link.href = entry.url
    const title = document.createElement('strong')
    const detail = document.createElement('span')
    title.textContent = entry.title
    const pos = entry.text.toLowerCase().indexOf(words[0])
    const start = pos > 60 ? pos - 42 : 0
    const excerpt = entry.text.slice(start, start + 132).trim()
    detail.textContent =
      (entry.url.includes('#') ? entry.page + ' · ' : '') +
      (start ? '…' : '') +
      excerpt +
      (entry.text.length > start + 132 ? '…' : '')
    link.append(title, detail)
    results.append(link)
  }
  statusText.textContent = !words.length
    ? 'Browse pages'
    : matching.length > 25
      ? 'Top 25 of ' + matching.length + ' results'
      : matching.length
        ? matching.length + ' matching sections'
        : 'No matching sections. Try a connector or command name.'
  results.scrollTop = 0
}
$('#search').onclick = openSearch
if (/Mac/.test(navigator.platform)) $('kbd').textContent = '⌘ K'
$('dialog button').onclick = () => dialog.close()
dialog.addEventListener('click', (e) => {
  if (e.target === dialog || e.target.closest('a')) dialog.close()
})
input.addEventListener('input', filter)
document.addEventListener('keydown', (event) => {
  const key = event.key
  if ((key.toLowerCase() === 'k' && (event.metaKey || event.ctrlKey)) || (key === '/' && !dialog.open)) {
    event.preventDefault()
    openSearch()
  } else if (key === 'Escape') {
    event.preventDefault()
    if (dialog.open) dialog.close()
    setMenu(false)
  } else if (dialog.open) {
    const items = [input, ...results.querySelectorAll('a')]
    if (key === 'ArrowDown' || key === 'ArrowUp') {
      event.preventDefault()
      items[
        (items.indexOf(document.activeElement) + (key === 'ArrowDown' ? 1 : -1) + items.length) %
          items.length
      ].focus()
    } else if (key === 'Enter' && document.activeElement === input) {
      items[1]?.click()
    }
  }
})
