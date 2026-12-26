// Optional local browser check. Run with Playwright Core and Chrome after building.
const assert = require('node:assert/strict')
const { createServer } = require('node:http')
const { once } = require('node:events')
const { readFile } = require('node:fs/promises')
const { join, extname } = require('node:path')
const { chromium } = require('playwright-core')

const root = join(__dirname, '../target/docs-preview')
const types = {
  '.html': 'text/html',
  '.js': 'text/javascript',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.css': 'text/css',
  '.json': 'application/json',
}
const server = createServer(async (req, res) => {
  const { pathname } = new URL(req.url, 'http://localhost')
  if (!/^\/DefneX\/[a-z0-9./-]*$/i.test(pathname)) return res.writeHead(404).end()
  const path = join(root, pathname, pathname.endsWith('/') ? 'index.html' : '')
  try {
    const data = await readFile(path)
    res.writeHead(200, { 'Content-Type': types[extname(path)] ?? 'application/octet-stream' }).end(data)
  } catch {
    res.writeHead(404).end()
  }
})

async function run() {
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  const origin = 'http://127.0.0.1:' + server.address().port
  const home = origin + '/DefneX/'
  const browser = await chromium.launch({ channel: 'chrome', headless: true })
  try {
    const page = await browser.newPage({ viewport: { width: 1440, height: 920 }, colorScheme: 'light' })
    page.setDefaultTimeout(4500)
    const errors = []
    page.on('pageerror', (error) => errors.push(error.message))
    page.on('response', (r) => {
      if (!r.ok()) errors.push(r.url())
    })
    // Keep the test independent of the user's clipboard.
    await page.addInitScript(() =>
      Object.defineProperty(navigator, 'clipboard', {
        value: {
          writeText: async (text) => {
            window.copied = text
          },
        },
      }),
    )
    await page.goto(home)
    const snap = (name) => page.screenshot({ path: join(root, 'preview-' + name + '.png') })
    await snap('home')
    if (process.argv.includes('--social')) {
      await page.setViewportSize({ width: 1280, height: 640 })
      await page.addStyleTag({
        content: `
        header,#nav,footer,.actions,.catalog,.edition{display:none}
        .shell.home,.home main{display:block;margin:0;max-width:none;padding:0}
        .hero{height:640px;border:0;border-radius:0;padding:78px;background:linear-gradient(115deg,#f4fbf9,#dcf6ef)}
        .hero h1{font-size:98px;letter-spacing:-.06em;margin:24px 0}
        .hero p{font-size:34px;line-height:1.35;font-weight:550;color:#203f50;max-width:640px}
        .hero img{width:44%}.hero .eyebrow{font-size:20px;letter-spacing:.12em}
      `,
      })
      await page.locator('.hero h1').evaluate((el) => {
        el.textContent = 'DefneX'
      })
      await page.locator('.hero .eyebrow').evaluate((el) => {
        el.textContent = 'Change data capture'
      })
      await page.locator('.hero p').evaluate((el) => {
        el.textContent = 'Replicate changes across databases, streams and data lakes with Rust.'
      })
      await snap('social')
      await page.goto(home)
    }
    const paths = await page.locator('#nav a').evaluateAll((links) => links.map((link) => link.href))
    assert.equal(new Set(paths).size, paths.length)
    await page.getByRole('link', { name: 'Start in the web console' }).click()
    await page.waitForURL(home + 'console-quickstart/')
    await page.getByRole('link', { name: '3. Map the tables', exact: true }).click()
    await page.waitForURL(home + 'console-quickstart/#3-map-the-tables')
    const mapping = page.locator('img[src$="ui-orders-mapping.png"]')
    await mapping.evaluate((img) => img.decode())
    await snap('console-mapping')
    await page.goto(home)
    await page.getByRole('link', { name: 'Use the CLI', exact: true }).click()
    await page.waitForURL(home + 'quickstart/')
    for (const width of [1440, 390]) {
      await page.setViewportSize({ width, height: 860 })
      for (const url of paths) {
        await page.goto(url)
        // Exercise even the lazy screenshots below the fold.
        const validImages = await page.locator('article img').evaluateAll(async (images) => {
          for (const img of images) img.loading = 'eager'
          await Promise.all(images.map((img) => img.decode()))
          return images.every(
            (img) =>
              img.alt &&
              img.naturalWidth === Number(img.getAttribute('width')) &&
              img.naturalHeight === Number(img.getAttribute('height')),
          )
        })
        assert.ok(validImages, url)
        const check = await page.evaluate(() => ({
          title: document.querySelectorAll('h1').length,
          width: document.documentElement.scrollWidth,
          canonical: new URL(document.querySelector('link[rel=canonical]').href).pathname,
          anchors: [...document.querySelectorAll('aside a')].filter(
            (a) => !document.getElementById(decodeURIComponent(a.hash.slice(1))),
          ).length,
          json: JSON.parse(document.querySelector('script[type="application/ld+json"]').textContent)
            .name,
        }))
        assert.equal(check.width, width, url)
        assert.equal(check.canonical, new URL(url).pathname)
        assert.equal(check.title, 1, url)
        assert.equal(check.anchors, 0, url)
        assert(check.json)
      }
    }
    await page.goto(home)
    await snap('mobile')
    await page.getByRole('link', { name: 'Start in the web console' }).click()
    await page.waitForURL(home + 'console-quickstart/')
    await mapping.scrollIntoViewIfNeeded()
    await mapping.evaluate((img) => img.decode())
    await snap('mobile-mapping')
    await mapping.click()
    await page.waitForURL(home + 'assets/ui-orders-mapping.png')
    await page.goBack()
    await page.waitForURL(home + 'console-quickstart/')
    await page.click('#menu')
    await page.click('#nav a[href$="/quickstart/"]')
    await page.waitForURL(home + 'quickstart/')
    await page.locator('.sample button').first().click()
    assert.match(await page.evaluate(() => window.copied), /cargo build/)
    await page.click('#theme')
    await page.setViewportSize({ width: 1360, height: 870 })
    await page.reload()
    assert.equal(await page.locator('html').getAttribute('data-theme'), 'dark')
    await snap('article')
    await page.keyboard.press('Control+k')
    await page.locator('dialog input').fill('kafka transport')
    await page.locator('#results a').first().waitFor()
    await page.keyboard.press('ArrowDown')
    await page.keyboard.press('Enter')
    await page.waitForURL(home + 'connectors/#kafka-transport')
    await page.keyboard.press('/')
    await page.locator('dialog input').fill('unknown-query-123')
    await page.getByText(/No matching sections/).waitFor()
    await page.keyboard.press('Escape')
    assert.equal(await page.locator('dialog').isVisible(), false)
    assert.deepEqual(errors, [])
    console.log(
      paths.length +
        ' pages verified at 1440px and 390px. Menu, clipboard, dark mode and keyboard search passed.',
    )
  } finally {
    await browser.close()
  }
}
run()
  .catch((e) => {
    console.error(e)
    process.exitCode = 1
  })
  .finally(() => server.close())
