const { chromium } = require('playwright-core');
const { spawn } = require('node:child_process');
const fs = require('node:fs'),
  assert = require('node:assert/strict');
// Exercise a disposable UI server, then render the review screenshots with synthetic data.
const { createServer } = require('node:net');
const { once } = require('node:events');
const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const out = 'target/ui-check';
fs.mkdirSync(out, { recursive: true });
async function server(role) {
  const probe = createServer();
  probe.listen(0, '127.0.0.1');
  await once(probe, 'listening');
  const address = '127.0.0.1:' + probe.address().port;
  await new Promise((resolve) => probe.close(resolve));
  const work = fs.mkdtempSync(out + '/fixture-');
  const bin = 'target/debug/defnex' + (process.platform === 'win32' ? '.exe' : '');
  const app = spawn(
    bin,
    ['ui', '--bind', address, '--config', work + '/cfg.toml', '--secrets', work + '/test.env'],
    {
      windowsHide: true,
      stdio: 'inherit',
      env: {
        ...process.env,
        DEFNEX_AUTH_ENABLED: role ? 'true' : 'false',
        DEFNEX_UI_USER: 'tester',
        DEFNEX_UI_PASSWORD: 'fixture-only',
        DEFNEX_UI_ROLES: role ? JSON.stringify({ 'local:tester': role }) : '',
        DEFNEX_AUDIT_PATH: work + '/audit.jsonl',
      },
    },
  );
  await once(app, 'spawn');
  return { app, root: 'http://' + address, work };
}
async function testAccess(browser, role) {
  const { app, root, work } = await server(role);
  const page = await browser.newPage({ viewport: { width: 1440, height: 940 } });
  try {
    for (let n = 0; n < 60; n++) {
      if ((await fetch(root + '/healthz').catch(() => null))?.ok) break;
      await delay(100);
    }
    const api = page.request;
    assert.equal((await api.get(root + '/api/status')).status(), 401);
    const res = await api.post(root + '/api/auth/login', {
      data: { username: 'tester', provider: 'local', password: 'fixture-only' },
    });
    assert.equal(res.status(), 200);
    const session = await (await api.get(root + '/api/auth/session')).json();
    assert.equal(session.role, role);
    const data = await (await api.get(root + '/api/workspace')).json();
    assert.equal('secret_keys' in data, role === 'admin');
    const id = data.workspace.jobs[0].job_id;
    await page.goto(root);
    await page.locator('#rows tbody tr').first().waitFor();
    assert.equal(await page.locator('#save').isVisible(), role === 'admin');
    assert.equal(await page.locator('[data-page=deploy]').count(), role === 'admin' ? 1 : 0);
    assert.equal(await page.locator('[data-action=start]').first().isVisible(), role !== 'viewer');
    if (role === 'operator') await page.screenshot({ path: out + '/operator.png' });
    assert.equal((await api.get(root + '/api/synthetic/jobs')).status(), role === 'admin' ? 200 : 403);
    assert.equal((await api.get(root + '/api/jobs/' + id + '/checkpoint')).status(), 200);
    const catalog = await api.post(root + '/api/catalog', { data: { database_id: 'not-saved' } });
    assert.equal(catalog.status(), role === 'admin' ? 404 : 403);
    const stop = await api.post(root + '/api/jobs/' + id + '/stop');
    assert.equal(stop.status(), role === 'viewer' ? 403 : 409);
    const exportResult = await api.get(root + '/api/export/k8s');
    assert.equal(exportResult.status(), role === 'admin' ? 200 : 403);
    const save = await api.put(root + '/api/workspace', { data: { jobs: 'test-data-not-for-audit' } });
    assert.equal(save.status(), role === 'admin' ? 422 : 403);
    if (role !== 'admin')
      assert.equal((await api.post(root + '/api/jobs/' + id + '/checkpoint/reset')).status(), 403);
    const synthetic = await api.post(root + '/api/synthetic', {
      data: { database_id: 'not-saved', schema: 'public', table: 'orders', rows: 1, seed: 42 },
    });
    assert.equal(synthetic.status(), role === 'admin' ? 404 : 403);
    assert.equal((await api.get(root + '/api/synthetic/providers')).status(), role === 'admin' ? 200 : 403);
    const lines = fs.readFileSync(work + '/audit.jsonl', 'utf8');
    assert(!lines.includes('fixture-only') && !lines.includes('test-data-not-for-audit'));
    const events = lines.trim().split('\n').map(JSON.parse);
    assert.equal(events[0].action, 'job.stop');
    assert.equal(events[0].job_id, id);
    assert.equal(events[0].actor, 'tester');
    assert.equal(events[0].outcome, role === 'viewer' ? 'denied' : 'failed');
    assert.equal(events[1].outcome, role === 'admin' ? 'success' : 'denied');
    assert.equal(events[2].action, 'workspace.save');
    if (role !== 'admin') assert.equal(events[3].action, 'checkpoint.reset');
    assert.equal(events.at(-1).action, 'synthetic.generate');
    if (role !== 'admin') {
      for (const path of ['providers','providers/test','jobs','jobs/1/pause']) {
        assert.equal((await api.post(root + '/api/synthetic/' + path,{data:{}})).status(),403);
      }
    }
  } finally {
    await page.close();
    app.kill();
  }
}
async function testWideMapping(page, n) {
  const click = (selector) => page.locator(selector).first().click();
  const search = page.locator('.map-search input');
  const filter = page.locator('.column-filter');
  const end = 'field_' + n;
  const names = Array.from({ length: n }, (_, i) =>
    i === 0 ? 'id' : i === 1 ? 'region' : i >= 2 && i < 102 ? 'email_' + (i + 1) : 'field_' + (i + 1),
  );
  const handler = (route) => {
    const { database_id, schema, table } = route.request().postDataJSON();
    const src = database_id === 'billing-erp';
    const items = table
      ? names.map((name, i) => ({
          name: src ? name.toUpperCase() : i === n - 2 ? 'legacy_name' : name,
          data_type: i === 0 ? 'integer' : i === n - 3 && !src ? 'date' : 'varchar',
          key_position: i < 2 ? 2 - i : null,
        }))
      : [{ name: schema ? 'orders' : src ? 'BILLING' : 'public' }];
    return route.fulfill({ json: { items } });
  };
  await page.route('**/api/catalog', handler);
  await page.reload();
  await page.locator('.state.running').first().waitFor();
  const start = Date.now();
  await click('[data-action=edit]:enabled');
  await page.waitForFunction(
    (n) =>
      document.querySelector('.column-count')?.textContent === String(n) &&
      document.querySelector('.column-filter option[value=warning]')?.textContent.includes('(1)'),
    n,
  );
  const duration = Date.now() - start;
  await click('.expand-map');
  await page.waitForSelector('.expanded');
  assert((await page.locator('.column-row').count()) < 30);
  await click('.map-stats [data-filter=unmatched]');
  assert.equal(await page.locator('.column-row').count(), 1);
  await filter.selectOption('warning');
  assert.equal(await page.locator('.type-warning').count(), 1);
  await filter.selectOption('all');
  await search.fill('email_');
  await click('.bulk-mode');
  await click('.select-results');
  await page.selectOption('.bulk-tools select', 'email');
  await click('.apply-mask');
  await search.fill('');
  await filter.selectOption('masked');
  assert.equal(await page.locator('.column-count').textContent(), '100 / ' + n);
  await filter.selectOption('key');
  assert.equal(await page.locator('.column-row').count(), 2);
  await filter.selectOption('edited');
  assert.equal(await page.locator('.column-count').textContent(), '100 / ' + n);
  await filter.selectOption('all');
  await page.locator('.column-rows').evaluate((el) => (el.scrollTop = el.scrollHeight));
  await page.waitForFunction(
    (end) => Array.from(document.querySelectorAll('[name=target_column]')).some((i) => i.value === end),
    end,
  );
  const last = page.locator('[name=target_column]').last();
  await last.click();
  assert((await page.locator('#catalog-choices [role=option]').count()) < 25);
  await last.press('ArrowUp');
  await last.press('Enter');
  assert.equal(await last.inputValue(), end);
  await last.fill('id');
  await search.fill('region');
  await click('#buttons .primary');
  await page.locator('[aria-invalid=true]').waitFor();
  await page.locator('[aria-invalid=true]').fill('legacy_reference');
  assert.equal(await page.locator('#formError').textContent(), '');
  await click('.auto-map');
  await search.fill('legacy_reference');
  assert.equal(await page.locator('[name=target_column]').inputValue(), 'legacy_reference');
  await search.fill('');
  if (n === 2000) {
    await search.blur();
    await page.screenshot({ path: out + '/wide-mapping.png' });
    await page.setViewportSize({ width: 390, height: 844 });
    await search.fill('email_');
    assert(
      await page.evaluate(
        () => document.querySelector('#fields').scrollWidth <= document.querySelector('#fields').clientWidth,
      ),
    );
    assert(
      await page.evaluate(
        () =>
          document.querySelector('.auto-map').offsetTop === document.querySelector('.expand-map').offsetTop,
      ),
    );
    await page.screenshot({ path: out + '/wide-mobile.png' });
    await page.setViewportSize({ width: 1440, height: 1100 });
  }
  await search.fill('');
  await page.keyboard.press('Escape');
  await page.locator('.expanded').waitFor({ state: 'hidden' });
  await click('#buttons .primary');
  const sent = page.waitForRequest((r) => r.method() === 'PUT');
  await click('#save');
  const mapping = (await sent).postDataJSON().jobs.find((j) => j.job_id === 'payments-sync').mappings[0];
  assert.equal(mapping.mapped_columns.length, n);
  assert.equal(mapping.column_renames[end.toUpperCase()], 'legacy_reference');
  assert.deepEqual(mapping.key_columns, ['region', 'id']);
  assert.equal(mapping.masking_rules.length, 100);
  assert(
    mapping.masking_rules.every((rule) => rule.strategy === 'email' && rule.column.startsWith('email_')),
  );
  console.log('Wide mapping', n, 'columns, open including browser automation (ms)', duration);
  await page.unroute('**/api/catalog', handler);
}

const engines = {
  'orders-prod': 'postgres',
  'customer-hub': 'mongodb',
  'billing-erp': 'oracle',
  'events-bus': 'kafka',
  'analytics-db': 'postgres',
  'archive-lake': 's3',
  'finance-db': 'mssql',
  'catalog-bucket': 'couchbase',
};
const databases = Object.fromEntries(Object.entries(engines).map(([id, engine]) => [id, { engine }]));
const pipelines = [
  ['orders-stream', 'orders-prod', 'events-bus', 726104, 1476, 'running'],
  ['customer-sync', 'customer-hub', 'analytics-db', 308256, 662, 'running'],
  ['invoice-archive', 'billing-erp', 'archive-lake', 186820, 424, 'running'],
  ['payments-sync', 'billing-erp', 'analytics-db', 24123, 72, 'stopped'],
  ['order-history', 'orders-prod', 'archive-lake', 5000, 10, 'error'],
];
const jobs = pipelines.map(([job_id, source_db_id, target_db_id]) => ({
  job_id,
  source_db_id,
  target_db_id,
  mappings: [{ source_name: 'orders', target_name: 'orders', key_columns: ['id'] }],
  engine: { batch_size: 500 },
}));
const statuses = pipelines.map(([job_id, , , events_applied, batches_committed, state]) => ({
  job_id,
  events_applied,
  batches_committed,
  state,
  last_batch_ms: 13.2,
  last_error: state === 'error' ? 'Example read timeout' : null,
}));
(async () => {
  let browser;
  const { app, root, work } = await server();
  try {
    for (let i = 0; i < 50; i++) {
      if (app.exitCode !== null) throw Error('UI server exited during startup');
      const response = await fetch(root + '/api/workspace').catch(() => null);
      if (response?.ok) {
        assert.equal((await response.json()).config_path, work + '/cfg.toml');
        break;
      }
      if (i === 49) throw Error('Timed out waiting for UI');
      await delay(100);
    }
    browser = await chromium.launch({ channel: 'chrome', headless: true });
    const page = await browser.newPage({ viewport: { width: 1440, height: 1100 }, reducedMotion: 'reduce' });
    page.setDefaultTimeout(20000);
    const errors = [];
    page.on('pageerror', (e) => {
      errors.push(e.message);
      console.error(e.message);
    });
    page.on('console', (m) => {
      if (m.type() === 'error') console.error(m.text());
    });
    await page.goto(root);
    await page.locator('#app').waitFor();
    const click = async (s) => page.locator(s).first().click();
    const shot = async (n) => page.screenshot({ path: 'target/ui-check/' + n + '.png', fullPage: true });
    await shot('default');
    await click('#actions button');
    await page.locator('[name=identifier]').fill('test-stream');
    await page.locator('[name=source_name]').fill('orders');
    await page.locator('[name=target_name]').fill('orders');
    await click('.add-column');
    await page.fill('[name=source_column]', 'id');
    await page.check('[name=key]');
    await page.locator('[name=size]').fill('627');
    await shot('editor');
    await page.waitForResponse((r) => r.url().endsWith('/api/status'));
    assert.equal(await page.locator('[name=size]').inputValue(), '627');
    await click('#buttons .primary');
    await page.locator('#drawer').waitFor({ state: 'hidden' });
    await click('[data-page=dbs]');
    await click('#actions button');
    await page.locator('[name=identifier]').fill('test-bus');
    await page.selectOption('[name=engine]', 'kafka');
    await page.locator('[name=hosts]').fill('k1:9092, k2:9092');
    await page.locator('[name=kafka_topic]').fill('events');
    await click('#buttons .primary');
    await click('[data-page=jobs]');
    await click('#actions button');
    await page.locator('[name=identifier]').fill('events-copy');
    await page.selectOption('[name=source]', 'test-bus');
    await page.locator('[name=source_name]').fill('events');
    await page.locator('[name=target_name]').fill('events');
    await click('.add-column');
    await page.fill('[name=source_column]', 'id');
    await page.check('[name=key]');
    await page.selectOption('[name=mode]', 'initial_and_cdc');
    await page.fill('[name=opt_partitions]', '0, 0');
    await click('#buttons .primary');
    await page.getByText('Enter each partition only once.').waitFor();
    await page.fill('[name=opt_partitions]', '0, 1, 3');
    await click('#buttons .primary');
    let submitted = page.waitForResponse((r) => r.url().endsWith('/api/validate'));
    await click('#validate');
    const v = await submitted;
    assert.equal(v.status(), 200, await v.text());
    assert.deepEqual(v.request().postDataJSON().databases['test-bus'].hosts, ['k1:9092', 'k2:9092']);
    const kafka = v
      .request()
      .postDataJSON()
      .jobs.find((job) => job.job_id === 'events-copy');
    assert.deepEqual(kafka.source_options.partitions, [0, 1, 3]);
    const save = page.waitForResponse((r) => r.request().method() === 'PUT');
    await click('#save');
    const r = await save;
    assert.equal(r.status(), 200, await r.text());
    await page.reload();
    await page.locator('#app').waitFor();
    await click('[data-page=jobs]');
    await page.fill('#search', 'events-copy');
    await click('[data-action=edit]');
    assert.equal(await page.locator('[name=opt_partitions]').inputValue(), '0, 1, 3');
    await shot('partitions');
    await click('#close');
    await page.fill('#search', 'test-stream');
    assert.equal(await page.locator('#rows tbody tr').count(), 1);
    await click('[data-action=edit]');
    await page
      .getByText(/Manual entry is available/)
      .first()
      .waitFor();
    assert(await page.locator('[name=key]').first().isChecked());
    assert.equal(await page.locator('[name=size]').inputValue(), '627');
    await click('#close');
    await click('[data-action=details]');
    await page.getByText(/No checkpoint yet/).waitFor();
    await click('#close');
    await click('[data-page=metrics]');
    await page.locator('#chart svg').waitFor({ timeout: 12000 });
    await click('[data-page=deploy]');
    await click('#generate');
    await page.waitForFunction(() => document.querySelector('#raw').textContent.includes('Deployment'));
    let login = false;
    await page.route('**/api/**', (route) => {
      const path = new URL(route.request().url()).pathname;
      if (path === '/api/catalog') {
        const { database_id, schema, table } = route.request().postDataJSON();
        const source = database_id === 'billing-erp';
        const names = !schema
          ? [source ? 'BILLING' : 'public']
          : !table
            ? [source ? 'ORDERS' : 'orders']
            : source
              ? ['ID', 'EMAIL', 'ACCOUNT_NO', 'AMOUNT', 'ORDER_DATE']
              : ['id', 'contact', 'account_no', 'amount', 'order_date'];
        const items = names.map((name, i) => ({
          name,
          data_type: table ? ['integer', 'varchar', 'varchar', 'numeric', 'date'][i] : null,
          key_position: table && i === 0 ? 1 : null,
        }));
        return route.fulfill({ json: { items } });
      }
      const json = {
        '/api/auth/session': {
          auth_enabled: true,
          authenticated: !login,
          username: 'Alex Morgan',
          role: 'admin',
          provider: 'local',
        },
        '/api/workspace': { workspace: { databases, jobs }, saved: true },
        '/api/status': { jobs: statuses },
      }[path];
      return json ? route.fulfill({ json }) : route.continue();
    });
    await page.reload();
    await page.locator('.state.running').first().waitFor();
    await shot('overview');
    await page.route('**/api/synthetic/providers', (route) => route.fulfill({
      json: { inference: { protocol: 'vllm', model: 'catalog-model' } },
    }));
    await click('[data-page=dbs]');
    await click('[data-action=synthetic]');
    await page.locator('#addProvider summary').click();
    await page.fill('#profileName','local-test');
    await page.fill('#profileUrl','http://127.0.0.1:8000/v1');
    await page.fill('#profileModel','mock-model');
    await page.route('**/api/synthetic/providers/test',route=>{
      const input=route.request().postDataJSON();
      assert.equal(input.protocol,'vllm');
      assert.equal(input.model,'mock-model');
      return route.fulfill({json:{ok:true}});
    });
    await click('#testNew');
    await page.getByText('Model returned a valid response.').waitFor();
    await page.locator('#addProvider summary').click();
    await page.selectOption('[name=database_id]', 'billing-erp');
    await page.waitForFunction(() => document.querySelector('[name=table]').value === 'ORDERS');
    assert(await page.isVisible('#oracleNote'));
    await page.fill('[name=output_schema]', 'DEMO');
    await page.check('[name=summary_only]');
    await click('#buttons .primary:enabled');
    await page.getByText('Create tables in DEMO?').waitFor();
    await click('#no');
    await page.selectOption('[name=database_id]', 'orders-prod');
    await page.waitForFunction(() => document.querySelector('[name=table]').value === 'orders');
    assert.equal(await page.inputValue('[name=output_schema]'), '');
    assert(!(await page.isVisible('#oracleNote')));
    await page.route('**/api/synthetic', (route) => {
      const input = route.request().postDataJSON();
      assert.equal(input.output_schema, null);
      assert.equal(input.table, 'orders');
      assert.equal(input.llm, 'inference');
      assert.equal(input.model, 'catalog-model');
      assert.equal(input.sample_rows,8192);
      assert.deepEqual(input.rules,['amount >= 0']);
      assert.equal(input.token,undefined);
      assert.equal(input.background,undefined);
      assert.equal(route.request().headers().accept, 'application/x-ndjson');
      const sample = (name, rows, foreign_keys = []) => ({
        name: { schema: 'public', table: name }, source_rows: 1200, generated_rows: rows.length, rows, foreign_keys,
        columns: Object.keys(rows[0]).map((name) => ({ name, data_type: 'integer' })),
        statistics: Object.fromEntries(Object.keys(rows[0]).map((k) => [k, { nulls: 0, distinct: 5 }])),
      });
      const customers = sample('customers', [{ id: 1, region: 4 }, { id: 2, region: 6 }]);
      const orders = sample('orders', [
        { id: 1, buyer: 1, amount: 38 },
        { id: 2, buyer: 2, amount: 85 },
        { id: 3, buyer: 1, amount: 55 },
      ], [{ columns: ['buyer'], parent: customers.name, references: ['id'] }]);
      orders.quality = { score: 94.2, sample_rows: 1200, protected_columns: [], columns: {
        amount: { score: 94.2, null_rate: 0, mean: 59.33, stddev: 19.44, distribution_similarity: 0.92 },
      }};
      const body = JSON.stringify({ tables: [orders, customers] }) + '\n';
      return route.fulfill({ body: body + body, headers: { 'x-preview-bytes': String(Buffer.byteLength(body)) } });
    });
    await page.selectOption('[name=llm]', 'inference');
    await page.locator('.syntheticOptions summary').first().click();
    await page.fill('[name=rules]','amount >= 0');
    await page.locator('.syntheticOptions summary').first().click();
    assert.equal(await page.inputValue('[name=model]'), 'catalog-model');
    await page.fill('[name=rows]', '50001');
    assert(await page.locator('[name=rows]').evaluate((el) => el.checkValidity()));
    await page.fill('[name=rows]', '3');
    await click('#buttons .primary:enabled');
    await page.getByText('buyer → public.customers (id)').waitFor();
    await page.getByText('Quality · 94.2 / 100 · 1,200 sampled').click();
    await page.getByText('Distribution', {exact:true}).waitFor();
    await shot('synthetic');
    const download = page.waitForEvent('download');
    await click('#syntheticResult button');
    const json = JSON.parse(fs.readFileSync(await (await download).path(), 'utf8'));
    assert.equal(json.tables[0].rows.length, 3);
    await page.locator('#syntheticResult summary').filter({hasText:'Source statistics'}).first().click();
    await page.getByText('Distinct').first().waitFor();
    let phase = 'generating';
    await page.route('**/api/synthetic/jobs',route=>route.fulfill({json:route.request().method()==='POST'?{id:1}:
      [{id:1,phase,title:'orders-prod · public.orders',completed:2000,total:4000}]}));
    await page.route('**/api/synthetic/jobs/1/*',route=>{
      phase = route.request().url().endsWith('/pause') ? 'paused' : 'generating';
      return route.fulfill({json:{ok:true}});
    });
    await page.check('[name=background]');
    await click('#buttons .primary:enabled');
    await click('[data-gen=pause]');
    await page.getByText(/paused · 50%/).waitFor();
    await click('[data-gen=resume]');
    await page.getByText(/generating · 50%/).waitFor();
    await click('#close');
    await click('[data-page=home]');
    await click('[data-action=edit]:enabled');
    await page.waitForFunction(() => document.querySelectorAll('.column-row').length === 5);
    assert.equal(await page.locator('[name=key]:checked').count(), 1);
    assert.equal(await page.locator('[name=mode]').inputValue(), 'cdc_only');
    for (const source of ['finance-db', 'catalog-bucket', 'billing-erp']) {
      await page.selectOption('[name=source]', source);
      for (const mode of ['initial_only', 'initial_and_cdc']) {
        assert(await page.locator('[name=mode] option[value=' + mode + ']').isEnabled());
        await page.selectOption('[name=mode]', mode);
      }
    }
    await page.fill('[name=source_namespace]', 'BILLING');
    await page.locator('[name=source_namespace]').blur();
    await page.waitForFunction(() => document.querySelector('datalist[id$="-source-tables"]').items?.length);
    await page.fill('[name=source_name]', 'ord');
    await page.locator('[name=source_name]').press('ArrowDown');
    await page.locator('[name=source_name]').press('Enter');
    assert.equal(await page.locator('[name=source_name]').inputValue(), 'ORDERS');
    await page.fill('[name=target_namespace]', 'public');
    await page.locator('[name=target_namespace]').blur();
    await page.fill('[name=target_name]', 'orders');
    await page.locator('[name=target_name]').blur();
    await page.waitForFunction(
      () =>
        document.querySelectorAll('.column-row').length === 5 &&
        document.querySelector('[name=target_column]').value === 'id',
    );
    assert(await page.locator('[name=key]').first().isChecked());
    await page.locator('[name=target_column]').nth(1).click();
    await click('#catalog-choices [data-value="contact"]');
    await page.locator('[name=mask]').nth(1).selectOption('email');
    await page.locator('[name=mask]').nth(2).selectOption('partial');
    await click('.auto-map');
    assert.equal(await page.locator('[name=target_column]').nth(1).inputValue(), 'contact');
    await page.evaluate(() => (document.querySelector('#fields').scrollTop = 0));
    await shot('initial-copy');
    await page.evaluate(() => (document.querySelector('#fields').scrollTop = 10000));
    await shot('mapping');
    await page.setViewportSize({ width: 390, height: 844 });
    await page.evaluate(() => document.querySelector('.column-row').scrollIntoView({ block: 'center' }));
    assert(
      await page.evaluate(
        () => document.querySelector('#fields').scrollWidth <= document.querySelector('#fields').clientWidth,
      ),
    );
    await page.screenshot({ path: 'target/ui-check/mapping-mobile.png' });
    await page.setViewportSize({ width: 1440, height: 1100 });
    await click('#buttons .primary');
    await page.locator('#drawer').waitFor({ state: 'hidden' });
    await click('[data-action=edit]:enabled');
    await page.waitForFunction(() => document.querySelectorAll('.column-row').length === 5);
    const email = page
      .locator('.column-row')
      .filter({ has: page.locator('[name=source_column][value=EMAIL]') });
    assert.equal(await email.locator('[name=target_column]').inputValue(), 'contact');
    assert.equal(await email.locator('[name=mask]').inputValue(), 'email');
    await click('#close');
    await page.reload();
    await page.locator('.state.running').first().waitFor();
    await page.selectOption('#route', 'customer-sync');
    assert.equal(await page.locator('.node').count(), 2);
    await page.selectOption('#filter', 'error');
    assert.equal(await page.locator('#rows tbody tr').count(), 1);
    await page.selectOption('#route', '');
    await page.selectOption('#filter', '');
    await click('#theme');
    const contrast = await page.locator('.node').evaluateAll((cards) => {
      const luminance = (rgb) =>
        rgb
          .match(/\d+/g)
          .slice(0, 3)
          .map((v) => v / 255)
          .map((v) => (v <= 0.04045 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4))
          .reduce((sum, v, i) => sum + v * [0.2126, 0.7152, 0.0722][i], 0);
      return cards.flatMap((card) =>
        ['strong', 'small'].map((tag) => {
          const bg = luminance(getComputedStyle(card).backgroundColor),
            fg = luminance(getComputedStyle(card.querySelector(tag)).color);
          return (Math.max(bg, fg) + 0.05) / (Math.min(bg, fg) + 0.05);
        }),
      );
    });
    assert(contrast.length && Math.min(...contrast) >= 4.5, 'Map label contrast ' + contrast);
    await shot('dark');
    jobs.find((job) => job.job_id === 'payments-sync').mappings[0].key_columns = ['region', 'id'];
    for (const n of [1000, 2000]) await testWideMapping(page, n);
    await page.reload();
    await page.locator('.state.running').first().waitFor();
    await page.setViewportSize({ width: 390, height: 844 });
    await shot('mobile');
    await click('#menu');
    await click('[data-page=dbs]');
    assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
    await click('#theme');
    await page.setViewportSize({ width: 1270, height: 760 });
    login = true;
    await page.reload();
    await page.locator('#login').waitFor();
    await shot('login');
    for (const role of ['viewer', 'operator', 'admin']) await testAccess(browser, role);
    assert.deepEqual(errors, []);
    console.log('UI checks passed');
  } finally {
    if (browser) await browser.close();
    app.kill();
  }
})().catch((e) => {
  console.error(e);
  process.exitCode = 1;
});
