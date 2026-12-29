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
async function server(role, env = {}) {
  const probe = createServer();
  probe.listen(0, '127.0.0.1');
  await once(probe, 'listening');
  const address = '127.0.0.1:' + probe.address().port;
  await new Promise((resolve) => probe.close(resolve));
  const work = fs.mkdtempSync(out + '/fixture-');
  if (env.DEFNEX_LDAP_GROUP_PERMISSIONS)
    fs.copyFileSync('crates/replicator-cli/tests/fixtures/workspace-c60018a.toml', work + '/cfg.toml');
  if (env.DEFNEX_UI_SCOPES) {
    const raw = fs.readFileSync('crates/replicator-cli/tests/fixtures/workspace-c60018a.toml','utf8');
    const second = raw.slice(raw.indexOf('[[jobs]]')).replaceAll('orders','payroll').replace('source_db_id = "a"', 'source_db_id = "private"');
    fs.writeFileSync(work + '/cfg.toml',raw+'\n[databases.private]\nengine="postgres"\ndatabase="private"\n'+second);
  }
  const bin = process.env.DEFNEX_TEST_BINARY || 'target/debug/defnex' + (process.platform === 'win32' ? '.exe' : '');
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
        ...env,
      },
    },
  );
  await once(app, 'spawn');
  return { app, root: 'http://' + address, work };
}
async function testScope(browser) {
  const { app,root } = await server('admin',{
    DEFNEX_UI_SCOPES:JSON.stringify({pipelines:{orders:{organization:'acme',project:'ops'},payroll:{organization:'acme',project:'hr'}},
      subjects:{'local:tester':[{organization:'acme',project:'ops'}]}}),
    DEFNEX_UI_ALLOWED_NETWORKS:'127.0.0.1/32',
    DEFNEX_LOGIN_LIMIT_USER:'2',
    DEFNEX_LOGIN_LIMIT_IP:'3'
  });
  const context = await browser.newContext();
  try {
    for(let i=0;i<60;i++) {
      if ((await fetch(root+'/healthz').catch(()=>null))?.ok) break;
      await delay(100);
    }
    const api=context.request;
    const login=(username,password)=>api.post(root+'/api/auth/login',{data:{username,password},headers:{'X-Forwarded-For':'192.0.2.1'}});
    assert.equal((await login('tester','bad')).status(),401);
    assert.equal((await login('tester','fixture-only')).status(),200);
    const ws=await (await api.get(root+'/api/workspace')).json();
    assert.deepEqual(ws.workspace.jobs.map(j=>j.job_id),['orders']);
    assert.deepEqual(Object.keys(ws.workspace.databases),['a','b']);
    assert.equal(ws.secret_keys,undefined);
    assert.deepEqual((await (await api.get(root+'/api/status')).json()).jobs.map(j=>j.job_id),['orders']);
    for (const path of ['/metrics','/api/jobs/payroll/checkpoint','/api/jobs/payroll/history','/api/audit','/api/auth/sessions','/api/export/k8s'])
      assert.equal((await api.get(root+path)).status(),403,path);
    for (const op of ['start','stop','checkpoint/reset'])
      assert.equal((await api.post(root+'/api/jobs/payroll/'+op)).status(),403);
    assert.equal((await api.get(root+'/api/jobs/orders/checkpoint')).status(),200);
    const limited=await login('TESTER','bad');
    assert.equal(limited.status(),429);
    assert.equal(limited.headers()['retry-after'],'60');
    assert.equal((await login('different','bad')).status(),429);
  } finally { await context.close(); app.kill(); }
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
    assert.equal(await page.locator('#manageSessions').isVisible(),role==='admin');
    if (role==='admin') {
      const copy = await browser.newContext();
      try {
        await copy.request.post(root+'/api/auth/login',{data:{username:'tester',password:'fixture-only'}});
        await page.locator('#manageSessions').click();
        await page.locator('#sessionList li').nth(1).waitFor();
        await page.locator('#sessionList li').filter({hasNotText:'This session'}).getByText('Revoke',{exact:true}).click();
        await page.locator('#yes').click();
        await page.locator('#sessionList li').nth(1).waitFor({state:'detached'});
        assert.equal((await copy.request.get(root+'/api/status')).status(),401);
        await page.locator('#sessionClose').click();
      } finally { await copy.close(); }
    } else {
      assert.equal((await api.get(root+'/api/auth/sessions')).status(),403);
      assert.equal((await api.post(root+'/api/auth/sessions/revoke',{data:{provider:'local',username:'tester'}})).status(),403);
    }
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
    if (role === 'admin') {
      const edited = { databases: { demo: { engine: 'postgres', password: 'private-db-password' } }, jobs: [] };
      assert.equal((await api.put(root + '/api/workspace', { data: edited })).status(), 200);
      edited.databases.demo.password = 'new-private-db-password';
      assert.equal((await api.put(root + '/api/workspace', { data: edited })).status(), 200);
      const profile = { name: 'text-model', protocol: 'vllm', model: 'private-model',
        base_url: 'https://private-llm.example/v1', token: 'private-llm-token' };
      assert.equal((await api.post(root + '/api/synthetic/providers', { data: profile })).status(), 200);
    }
    const log = await api.get(root + '/api/audit');
    assert.equal(log.status(), role === 'admin' ? 200 : 403);
    assert.equal(await page.locator('[data-page=audit]').count(), role === 'admin' ? 1 : 0);
    if (role === 'admin') {
      assert.equal(log.headers()['cache-control'], 'no-store');
      const results = await log.json();
      assert(results.some(e => e.action === 'synthetic.provider.add' && e.target.profile === 'text-model'));
      assert(results.some(e => e.action === 'workspace.save' && e.changes[0]?.fields.includes('password')));
      assert(!JSON.stringify(results).includes('private-'));
      await page.locator('[data-page=audit]').click();
      await page.locator('.audit-table').waitFor();
      await page.screenshot({ path: out + '/audit.png' });
      await page.fill('#search', 'tester');
      await page.selectOption('#auditAction', 'workspace.save');
      await page.selectOption('#filter', 'success');
      assert.equal(await page.locator('.audit-table tbody tr').count(), 2);
      await page.locator('[data-action=auditDetails]').first().click();
      assert((await page.locator('.audit-details').innerText()).includes('password'));
      await page.locator('#close').click();
      await page.setViewportSize({ width: 390, height: 844 });
      assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
    }
    if (role !== 'admin') {
      for (const path of ['providers','providers/test','jobs','jobs/1/pause']) {
        assert.equal((await api.post(root + '/api/synthetic/' + path,{data:{}})).status(),403);
      }
    }
    await api.post(root + '/api/auth/logout');
    assert.equal((await api.get(root+'/api/status',{headers:{Authorization:'Bearer '+(await res.json()).token}})).status(),401);
    const lines = fs.readFileSync(work + '/audit.jsonl', 'utf8');
    for (const secret of ['fixture-only', 'test-data-not-for-audit', 'private-', (await res.json()).token])
      assert(!lines.includes(secret));
    const events = lines.trim().split('\n').map(JSON.parse);
    const find = (action) => events.find(e => e.action === action);
    assert.equal(find('status.read').status, 401);
    assert.equal(find('status.read').actor, null);
    assert.equal(find('auth.login').actor, 'tester');
    assert.equal(find('auth.logout').actor, 'tester');
    assert.equal(find('job.stop').job_id, id);
    assert.equal(find('job.stop').actor, 'tester');
    assert.equal(find('job.stop').outcome, role === 'viewer' ? 'denied' : 'failed');
    assert.equal(find('deployment.export').outcome, role === 'admin' ? 'success' : 'denied');
    assert.equal(find('workspace.save').outcome, role === 'admin' ? 'failed' : 'denied');
    assert.deepEqual(find('workspace.save').changes, []);
    assert.equal(find('workspace.read').permission, 'console.read');
    assert(find('workspace.read').resources.pipelines.includes(id));
    assert.equal(find('checkpoint.read').job_id, id);
    assert.equal(find('audit.read').outcome, role === 'admin' ? 'success' : 'denied');
    if (role !== 'admin') assert.equal(find('checkpoint.reset').outcome, 'denied');
    assert.equal(find('synthetic.generate').role, role);
    if (role === 'admin') {
      assert.equal(find('catalog.read').target.database_id, 'not-saved');
      assert.equal(find('synthetic.generate').target.table, 'orders');
    }
    if (role !== 'admin') assert.equal(find('synthetic.control').target.operation, 'pause');
  } finally {
    await page.close();
    app.kill();
  }
}
// Short-form BER messages for this fixture's bind and base-object search.
async function testLdapGroups(browser) {
  const tlv = (tag, ...parts) => {
    const body = Buffer.concat(parts.map((p) => Buffer.from(p)));
    assert(body.length < 128);
    return Buffer.concat([Buffer.from([tag, body.length]), body]);
  };
  const result = (id, type, code) => tlv(48, [2, 1, id], tlv(type, [10, 1, code, 4, 0, 4, 0]));
  const directory = createServer((socket) => {
    let pending = Buffer.alloc(0), user;
    socket.on('data', (chunk) => {
      pending = Buffer.concat([pending, chunk]);
      while (pending.length >= 2 && pending.length >= pending[1] + 2) {
        const message = pending.subarray(0, pending[1] + 2);
        pending = pending.subarray(message.length);
        const id = message[4];
        if (message[5] === 0x60) {
          user = message.toString().match(/uid=(\w+),dc=test/)[1];
          socket.write(result(id, 0x61, message.includes('fixture-password') ? 0 : 49));
        } else if (message[5] === 0x63) {
          const dn = 'uid=' + user + ',dc=test';
          assert(message.includes(tlv(4, dn)) && message.includes('memberOf'));
          const groups = user === 'ada' ? ['cn=Ops,dc=test', 'cn=QA,dc=test'] :
            user === 'reviewer' ? ['cn=Audit,dc=test'] : ['cn=ops,dc=other'];
          const attr = tlv(48, tlv(4, 'MEMBEROF'), tlv(49, ...groups.map((g) => tlv(4, g))));
          const entry = tlv(48, [2, 1, id], tlv(0x64, tlv(4, dn), tlv(48, attr)));
          socket.write(entry.subarray(0, 5));
          socket.end(Buffer.concat([entry.subarray(5), result(id, 0x65, user === 'error' ? 50 : 0)]));
        }
      }
    });
  });
  directory.listen(0, '127.0.0.1');
  await once(directory, 'listening');
  const { app, root, work } = await server('viewer', {
    DEFNEX_LDAP_URL: 'ldap://127.0.0.1:' + directory.address().port,
    DEFNEX_LDAP_BIND_DN_TEMPLATE: 'uid={username},dc=test',
    DEFNEX_UI_ROLES: JSON.stringify({ 'ldap:ada': 'admin', 'ldap:other': 'operator' }),
    DEFNEX_LDAP_GROUP_PERMISSIONS: JSON.stringify({
      'CN=Audit,DC=test': ['audit.read'],
      'CN=Ops,DC=test': ['job.start'],
      'cn=qa,dc=test': ['synthetic.generate', 'synthetic.start'],
    }),
  });
  const page = await browser.newPage();
  try {
    for (let n = 0; n < 60; n++) {
      if ((await fetch(root + '/healthz').catch(() => null))?.ok) break;
      await delay(100);
    }
    const api = page.request;
    const login = (username, password = 'fixture-password') => api.post(root + '/api/auth/login', {
      data: { username, password, provider: 'ldap', groups: ['cn=Ops,dc=test'], permissions: ['admin'] },
    });
    assert.equal((await login('ada', 'bad')).status(), 401);
    assert.equal((await login('other')).status(), 403);
    assert.equal((await login('error')).status(), 502);
    const res = await login('ada');
    assert.equal(res.status(), 200);
    assert(!JSON.stringify(await res.json()).includes('dc=test'));
    const session = await (await api.get(root + '/api/auth/session')).json();
    assert.equal(session.role, 'custom');
    assert.deepEqual(session.permissions.sort(), ['console.read', 'job.start', 'synthetic.generate', 'synthetic.start']);
    const ws = await (await api.get(root + '/api/workspace')).json();
    assert(!('secret_keys' in ws) && !('username' in Object.values(ws.workspace.databases)[0]));
    assert.equal((await api.post(root + '/api/jobs/unknown/start')).status(), 400);
    assert.equal((await api.post(root + '/api/jobs/unknown/stop')).status(), 403);
    assert.equal((await api.get(root + '/api/jobs/unknown/checkpoint')).status(), 403);
    assert.equal((await api.head(root + '/api/export/k8s')).status(), 403);
    assert.equal((await api.put(root + '/api/workspace', { data: {} })).status(), 403);
    const data = { database_id: 'missing', schema: 'public', table: 'demo', rows: 1, seed: 42 };
    for (const path of ['/api/synthetic', '/api/synthetic/jobs']) {
      assert.equal((await api.post(root + path, { data })).status(), 404);
      for (const extra of [{ output_schema: 'new' }, { model: 'example' }])
        assert.equal((await api.post(root + path, { data: { ...data, ...extra } })).status(), 403);
    }
    const events = fs.readFileSync(work + '/audit.jsonl', 'utf8').trim().split('\n').map(JSON.parse);
    const loginFailure = events.find(e => e.action === 'auth.login' && e.status === 401);
    assert.equal(loginFailure.actor, null);
    assert.equal(loginFailure.target.attempted_user, 'ada');
    assert(!JSON.stringify(events).includes('fixture-password'));
    assert.deepEqual(events.find(e => e.action === 'job.start').authorization[0].groups, ['cn=ops,dc=test']);
    assert.deepEqual(events.find(e => e.action === 'job.stop').authorization[0].groups, []);
    const write = events.find(e => e.target.output_schema === 'new');
    assert.deepEqual(write.authorization[1], { permission: 'synthetic.write', granted: false, groups: [] });
    assert.deepEqual(write.authorization[0].groups, ['cn=qa,dc=test']);
    assert(events.some((e) => e.role === 'custom' && e.action === 'job.stop' && e.outcome === 'denied'));
    await page.goto(root);
    await page.locator('[data-action=start]').first().waitFor();
    assert(!await page.isVisible('#save') && !await page.isVisible('#validate'));
    assert.equal(await page.locator('[data-action=edit],[data-page=deploy]').count(), 0);
    await page.locator('[data-page=dbs]').click();
    await page.locator('[data-action=synthetic]').click();
    await page.locator('input[name=table]').waitFor();
    assert(!await page.isVisible('[name=output_schema]') && !await page.isVisible('#addProvider'));
    assert.equal((await api.get(root + '/api/audit')).status(), 403);
    await api.post(root + '/api/auth/logout');
    assert.equal((await login('reviewer')).status(), 200);
    assert.equal((await api.put(root + '/api/workspace', { data: {} })).status(), 403);
    assert.equal((await api.get(root + '/api/audit')).status(), 200);
    await page.reload();
    await page.locator('[data-page=audit]').click();
    await page.locator('.audit-table').waitFor();
    await page.selectOption('#auditAction', 'job.start');
    await page.locator('[data-action=auditDetails]').first().click();
    assert((await page.locator('.audit-details').innerText()).includes('cn=ops,dc=test'));
    assert(!(await page.locator('.audit-details').innerText()).includes('cn=qa,dc=test'));
    const latest = await (await api.get(root + '/api/audit')).json();
    const read = latest.find(e => e.action === 'audit.read' && e.actor === 'reviewer');
    assert.deepEqual(read.authorization[0].groups, ['cn=audit,dc=test']);
  } finally {
    await page.close();
    app.kill();
    directory.close();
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
  const { app, root, work } = await server('admin');
  try {
    for (let i = 0; i < 50; i++) {
      if (app.exitCode !== null) throw Error('UI server exited during startup');
      const response = await fetch(root + '/healthz').catch(() => null);
      if (response?.ok) break;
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
      if (m.type() === 'error') console.error(m.text(), m.location().url.split('?')[0]);
    });
    for (const path of ['/api/workspace','/api/auth/session','/metrics','/api/status','/api/export/k8s']) {
      assert.equal((await page.request.get(root + path)).status(), 401, path);
    }
    const shell = await page.request.get(root, {maxRedirects:0});
    assert.equal(shell.status(), 303);
    assert.equal(shell.headers().location, '/login');
    await page.goto(root);
    assert.equal(await page.locator('#app').count(), 0);
    assert(!((await page.content()).includes('/api/workspace')));
    await page.fill('[name=username]', 'tester');
    await page.fill('[name=password]', 'fixture-only');
    await page.locator('#loginForm button').click();
    await page.locator('#app').waitFor();
    assert.match((await page.request.get(root)).headers()['cache-control'], /no-store/);
    assert.equal((await (await page.request.get(root + '/api/workspace')).json()).config_path, work + '/cfg.toml');
    const click = async (s) => page.locator(s).first().click();
    const shot = async (n) => page.screenshot({ path: 'target/ui-check/' + n + '.png', fullPage: true });
    const { permissions } = await (await page.request.get(root + '/api/auth/session')).json();
    assert.equal((await page.request.get(root + '/api/audit')).status(), 200);
    assert(permissions.includes('audit.read'));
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
          permissions,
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
    assert(await page.locator('[name=targetFence]').isEnabled());
    for (const source of ['orders-prod', 'finance-db', 'catalog-bucket', 'billing-erp']) {
      await page.selectOption('[name=source]', source);
      const preserve = page.locator('[name=preserveTx]');
      assert.equal(await preserve.isEnabled(), source !== 'catalog-bucket');
      if (await preserve.isEnabled()) await preserve.check();
      else assert.equal(await preserve.isChecked(), false);
      assert.equal(await page.locator('[name=txReceipts]').isEnabled(), source === 'orders-prod');
      assert.equal(await page.locator('[name=txLimit]').isEnabled(), source === 'orders-prod');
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
    assert.match(await page.locator('[data-filter="unprotected"]').textContent(), /2$/);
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
    assert.match(await page.locator('.lineage').textContent(), /EMAIL → contact \[email\]/);
    assert.match(await page.locator('[data-filter="unprotected"]').textContent(), /0$/);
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
    await page.waitForURL(root + '/login');
    await page.locator('#login').waitFor();
    assert.equal(await page.locator('#app').count(), 0);
    await shot('login');
    for (const role of ['viewer', 'operator', 'admin']) await testAccess(browser, role);
    await testScope(browser);
    await testLdapGroups(browser);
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
