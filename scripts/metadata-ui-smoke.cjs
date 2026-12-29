// Run with Node 22, playwright-core and Chrome. All routes use in-memory fixtures.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const { chromium } = require('playwright-core');
const read = file => fs.readFileSync('crates/replicator-cli/src/' + file, 'utf8');
const html = read('ui.html')
  .replace('/* styles */', () => read('ui.css'))
  .replace('/* console */', () => read('ui.js'))
  .replace('/* mapping */', () => read('mapping.js'))
  .replace('/* synthetic */', () => read('synthetic.js'));

async function test(page) {
  const errors = [], writes = [];
  let schedules = [], baseline = null;
  const timestamp = '2026-04-17T06:38:00+00:00';
  const workspace = {
    databases: { source: { engine: 'postgres', host: 'original' }, target: { engine: 'postgres' } },
    jobs: [{ job_id: 'sales', source_db_id: 'source', target_db_id: 'target', mappings: [] }],
  };
  let version = 0, viewer = false, auditor = false;
  let policy = { version: 1, enabled: false, audit_days: 90, run_days: 90,
    batch_size: 1000, interval_minutes: 60, warn_mib: 1024 };
  const configured = {configured: true, pending_audit: 1000, pending_runs: 12,
    verified_objects: 2, verified_records: 1500, verified_bytes: 1048576,
    last_verified_at: timestamp, last_error: null, next_retry_at: null};
  let external = {...configured}, failExport = false, failRefresh = false;
  let cleanup = {version: 1, enabled: false, days: 90, destination_matches: true,
    last_run_at: null, last_deleted: 0, last_error: null, next_run_at: null, holds: []};
  let archiveAccess = ['retention.hold', 'retention.purge'];
  const cleanupRequests = [];
  const maintenance = [];
  const backupCommands = [];
  const backupFixture = {version:3, online:true, recovery_db:'recovery_test', archiving:true, last_wal:timestamp,
    replicas:2, jobs:[{id:7,operation:'backup',actor:'cli',state:'succeeded',available:true,created_at:timestamp,
      finished_at:timestamp,backup_id:'a'.repeat(64),bytes:1048576}]};
  const worker = { job_id: 'sales', run_id: 9, state: 'stopped', started_at: timestamp, heartbeat_at: timestamp };
  const stops = [];
  page.setDefaultTimeout(6000);
  page.on('pageerror', err => errors.push(err.message));
  await page.route('**/*', route => {
    const req = route.request(), url = new URL(req.url()), path = url.pathname;
    const archive = url.searchParams.get('archive') === 'true';
    const json = data => route.fulfill({ json: data });
    if (path === '/') return route.fulfill({ contentType: 'text/html', body: html });
    if (path === '/api/auth/session') return json({
      authenticated: true, auth_enabled: true, username: 'demo', provider: 'local',
      permissions: viewer ? ['console.read'] : auditor ? ['console.read', 'audit.read', ...archiveAccess] :
        ['console.read', 'workspace.save', 'catalog.read', 'audit.read', 'job.start', 'job.stop', 'retention.manage',
          'backup.read','backup.manage','backup.restore',...archiveAccess],
    });
    if (path === '/api/status') return json({ jobs: [] });
    if (path === '/api/schedules') {
      if (req.method() === 'GET') return json(schedules);
      const s = req.postDataJSON();
      assert.equal(s.workspace_version,version);
      assert.equal(s.revision,schedules.length);
      schedules = [{...s,revision:s.revision + 1,next_run:s.next_ms ? new Date(s.next_ms).toISOString() : null,
                    outcome:s.next_ms ? 'scheduled' : 'paused'}];
      return json({saved:true});
    }
    if (path === '/api/schema/compare') {
      const data = req.postDataJSON();
      const columns = [{name:'id',data_type:baseline ? 'bigint' : 'int', key_position:1},
        {name:baseline ? '<new>' : 'old',data_type:'text'}];
      if (data.revision === 0) baseline = {revision:1,captured_at:timestamp,columns};
      return json({baseline,columns});
    }
    if (path === '/api/backups') return json(backupFixture);
    if (path.startsWith('/api/backups/')) {
      backupCommands.push([path, req.postDataJSON()]);
      return json({job_id:8});
    }
    if (path.startsWith('/api/retention')) {
      if (req.method() === 'GET' && failRefresh) {
        return route.fulfill({status: 503, json: {error: 'Status unavailable.'}});
      }
      if (req.method() !== 'GET') {
        const body = req.postDataJSON();
        if (path.startsWith('/api/retention/cleanup') || path.startsWith('/api/retention/holds')) {
          cleanupRequests.push({method: req.method(), path, body});
          if (body.version !== cleanup.version)
            return route.fulfill({status: 409, json: {error: 'Cleanup settings changed.'}});
          if (path === '/api/retention/cleanup/preview') return json(cleanup.holds.length
            ? {eligible:0, held:1206, records:0, batch_id:null, kind:null}
            : {eligible:1200, held:6, records:800, batch_id:31, kind:'runs'});
          if (path === '/api/retention/cleanup/run') {
            cleanup.last_run_at = timestamp;
            cleanup.last_deleted = body.records;
            return json({deleted: body.records});
          }
          if (path === '/api/retention/cleanup') {
            cleanup.enabled = body.enabled;
            cleanup.days = body.days;
            cleanup.next_run_at = body.enabled ? timestamp : null;
          } else if (path === '/api/retention/holds') {
            cleanup.holds.push({...body, id:12, created_at:timestamp, created_by:'<auditor>'});
          } else if (path === '/api/retention/holds/release') {
            cleanup.holds = cleanup.holds.filter(hold => hold.id !== body.id);
          } else errors.push('Unexpected cleanup path ' + path);
          cleanup.version++;
          return json(cleanup);
        }
        maintenance.push({ method: req.method(), path, body });
        if (body.version !== policy.version)
          return route.fulfill({status: 409, json: {error: 'Policy changed.'}});
        if (path === '/api/retention/preview') return json({audit_events: 3000, runs: 14});
        if (path === '/api/retention/archive') return json({audit_events: 1000, runs: 14});
        if (path === '/api/retention/export') {
          if (failExport) {
            external = {...external, last_error: '<upload failed>', next_retry_at: timestamp};
            return route.fulfill({status: 503, json: {error: 'Destination unavailable.'}});
          }
          external = {...external, pending_audit: 0, pending_runs: 0, verified_objects: 4,
            verified_records: 2512, verified_bytes: 1048576 + 2048, last_error: null, next_retry_at: null};
          return json({objects: 2, records: 1012, bytes: 2048});
        }
        policy = {...body, version: policy.version + 1};
      }
      return json({ policy, external, cleanup, storage: {hot_bytes: 104857600, archive_bytes: 1073741824,
        hot_audit: 3500, hot_runs: 21, archive_audit: 32000, archive_runs: 43},
        warning: true, updated_at: timestamp, updated_by: 'local:demo', last_run_at: timestamp, last_error: '<previous failure>', last_audit: 120,
        last_runs: 10, next_run_at: policy.enabled ? timestamp : null });
    }
    if (path === '/api/audit') return json([{actor: 'tester', timestamp_ms: Date.parse(timestamp),
      timestamp, action: archive ? 'old.action' : 'live.action', changes: [], target: {}, authorization: [],
      outcome: 'success', status: 200, route: '/test', method: 'GET'}]);
    if (path === '/api/workers') return json([worker]);
    if (path === '/api/jobs/sales/start') {
      worker.state = 'running';
      worker.run_id++;
      return json({started: true});
    }
    if (path === '/api/jobs/sales/stop') {
      stops.push(req.postDataJSON());
      if (stops.at(-1)?.run_id !== worker.run_id) return route.fulfill({ status: 409, json: {error: 'Run changed'} });
      worker.stop_requested = true;
      return json({stopping: true});
    }
    if (path === '/api/workspace/versions') return json([version, version - 1].map(v => ({
      version: v, created_at: timestamp, actor: '<admin>', connections: 2, pipelines: 1,
    })));
    if (path === '/api/jobs/sales/history') return json([{
      run_id: archive ? 3 : 10, state: archive ? 'stopped' : 'interrupted', started_at: timestamp, heartbeat_at: timestamp,
      source_engine: 'postgres', target_engine: 'postgres', events_applied: 1201, batch_errors: 1,
    }]);
    if (path === '/api/logs' && archive) return json([
      {level: 'warn', event: 'old_notice', job_id: 'sales', run_id: 3, timestamp},
    ]);
    if (path === '/api/logs') return json([
      { level: 'ERROR', event: '<failed>', job_id: 'sales', run_id: 10, timestamp },
      { level: 'warn', event: 'batch_error', job_id: 'sales', run_id: 10, timestamp },
      { level: 'warn', event: 'takeover', job_id: 'sales', run_id: 10, takeover_of: 9, workspace_version: 3, timestamp },
      { level: 'info', event: 'stop_requested', job_id: 'sales', run_id: 10, timestamp },
      { level: 'info', event: 'started', job_id: 'sales', run_id: 10, timestamp },
    ]);
    if (path === '/api/workspace' || path === '/api/workspace/rollback') {
      if (req.method() !== 'GET') {
        const tag = req.headers()['if-match'];
        writes.push({ path, tag, body: req.postDataJSON() });
        if (version != null && tag !== '"' + version + '"') {
          return route.fulfill({ status: 409, json: { error: 'Workspace changed. Reload the current version before saving.' } });
        }
        if (version != null) version++;
      }
      return json({ workspace, version, saved: version !== 0 });
    }
    errors.push('Unexpected request to ' + path);
    return route.abort();
  });
  const nav = id => page.click('[data-page=' + id + ']');
  const action = id => page.locator('[data-action=' + id + ']:visible').first().click();
  const edit = async host => {
    await action('db');
    await page.fill('[name=host]', host);
    await page.click('#buttons .primary');
  };
  const open = async () => {
    await page.goto('http://defnex.test/');
    await page.waitForSelector('#rows tbody');
  };
  await open();
  await page.click('#save');
  await page.waitForSelector('#notice', { state: 'hidden' });
  assert.deepEqual(writes[0], { path: '/api/workspace', tag: '"0"', body: workspace });
  await nav('schedules');
  await page.fill('#opsEvery','30');
  await page.click('#opsSave');
  await page.click('#yes');
  await page.waitForSelector('#opsRows td:text-is("scheduled")');
  assert.equal(schedules[0].every_minutes,30);
  await page.click('#opsPause');
  await page.waitForSelector('#opsRows td:text-is("paused")');
  await nav('schema');
  await page.fill('#opsSchema','public');
  await page.fill('#opsTable','orders');
  await page.click('#opsForm .primary');
  await page.click('#opsCapture');
  await page.click('#yes');
  await page.waitForSelector('#opsSummary:text("0 changes")');
  await page.click('#opsForm .primary');
  await page.waitForSelector('#opsSummary:text("3 changes")');
  assert.match(await page.textContent('#opsRows'), /<new>/);
  assert.equal(await page.locator('#opsRows new').count(),0);
  await page.fill('#opsTable','other');
  assert.ok(await page.isDisabled('#opsCapture'));
  await nav('jobs');
  await action('edit');
  assert.equal(await page.isVisible('#txNote'), false);
  await page.check('[name=preserveTx]');
  await page.fill('[name=txLimit]', '16777216');
  await page.check('[name=txReceipts]');
  await page.uncheck('[name=preserveTx]');
  assert.equal(await page.isDisabled('[name=txLimit]'), true);
  assert.equal(await page.isDisabled('[name=txReceipts]'), true);
  await page.click('#close');
  await nav('dbs');
  await edit('local-draft');
  await nav('workers');
  await page.waitForSelector('[data-action=workerStart]:disabled');
  await nav('dbs');
  version = 2;
  await page.click('#save');
  await page.waitForSelector('#versionConflict');
  assert.equal(writes[1].tag, '"1"');
  await action('reloadWorkspace');
  await page.click('#no');
  await action('db');
  assert.equal(await page.inputValue('[name=host]'), 'local-draft');
  await page.click('#close');
  await action('reloadWorkspace');
  await page.click('#yes');
  await nav('versions');
  await action('rollback');
  await page.click('#no');
  assert.equal(writes.length, 2);
  await action('rollback');
  await page.click('#yes');
  await page.getByText('Loaded version 3').waitFor();
  assert.deepEqual(writes[2], { path: '/api/workspace/rollback', tag: '"2"', body: {version: 1} });
  await nav('workers');
  await action('workerStart');
  await action('workerStop');
  assert.match(await page.textContent('#question'), /#10/);
  assert.match(await page.textContent('#reason'), /orchestrator/);
  await page.click('#no');
  assert.equal(stops.length, 0);
  await action('workerStop');
  worker.run_id++;
  await page.click('#yes');
  await page.getByText('#11').waitFor();
  assert.deepEqual(stops, [{run_id: 10}]);
  await action('workerStop');
  await page.click('#yes');
  await page.getByText('stopping').waitFor();
  assert.deepEqual(stops, [{run_id: 10}, {run_id: 11}]);
  await action('workerHistory');
  await page.getByText('interrupted').waitFor();
  await nav('jobs');
  await action('details');
  await action('runHistory');
  await page.getByText('interrupted').waitFor();
  assert.match(await page.textContent('#rows'), /1,201/);
  await page.selectOption('#logSource', 'archive');
  await page.locator('#rows').getByText('stopped').waitFor();
  await page.selectOption('#logSource', 'live');
  await page.locator('#rows').getByText('interrupted').waitFor();
  await nav('logs');
  await page.getByText('stop_requested').waitFor();
  await page.getByText('Took over from #9').waitFor();
  assert.match(await page.textContent('#rows'), /#10 · v3/);
  await page.selectOption('#filter', 'error');
  await page.getByText('<failed>').waitFor();
  assert.equal(await page.locator('#rows tbody tr').count(), 1);
  await page.selectOption('#filter', 'warning');
  await page.getByText('batch_error').waitFor();
  assert.equal(await page.locator('#rows tbody tr').count(), 2);
  await page.selectOption('#logSource', 'archive');
  await page.getByText('old_notice').waitFor();
  await nav('audit');
  await page.locator('#rows').getByText('live.action').waitFor();
  await page.selectOption('#logSource', 'archive');
  await page.locator('#rows').getByText('old.action').waitFor();
  await nav('backups');
  await page.getByText('Backup · #7').waitFor();
  assert.match(await page.textContent('#backupSummary'), /recovery_test/);
  await page.click('#backupNow');
  await page.locator('#backupMessage').filter({hasText:'queued'}).waitFor();
  await page.click('[data-operation=verify]');
  await page.locator('#backupMessage').filter({hasText:'queued'}).waitFor();
  await page.click('[data-operation=restore]');
  await page.fill('#restoreName','wrong');
  assert.equal(await page.isDisabled('#queueRestore'),true);
  await page.fill('#restoreName','recovery_test');
  await page.click('#queueRestore');
  await Promise.all([
    page.waitForResponse(response => response.url().endsWith('/api/backups/restore')),
    page.click('#yes')
  ]);
  await page.locator('#backupMessage').filter({hasText:'queued'}).waitFor();
  assert.deepEqual(backupCommands,[['/api/backups/run',{version:3}],
    ['/api/backups/verify',{version:3,backup_id:'a'.repeat(64)}],
    ['/api/backups/restore',{version:3,backup_id:'a'.repeat(64),confirm_database:'recovery_test'}]]);
  await page.setViewportSize({width:390,height:844});
  assert(await page.locator('#backups').evaluate(el=>el.scrollWidth<=el.clientWidth+1));
  await page.setViewportSize({width:1280,height:800});
  backupFixture.online=false;
  await page.click('#reloadBackups');
  await page.getByText('Agent offline').waitFor();
  assert.equal(await page.isDisabled('#backupNow'),true);
  await nav('audit');
  await page.selectOption('#logSource', 'archive');
  await action('reloadAudit');
  await page.locator('#rows').getByText('old.action').waitFor();
  await nav('retention');
  await page.waitForSelector('#retentionData');
  assert.equal(await page.isVisible('#save'), false);
  assert.equal(await page.textContent('#policyState'), 'Manual');
  assert.match(await page.textContent('#policyUpdated'), /local:demo/);
  assert.equal(await page.textContent('#maintenanceError'), '<previous failure>');
  assert.match(await page.textContent('#storageWarning'), /1,024 MiB/);
  assert.match(await page.textContent('#retentionStorage'), /1 GiB/);
  assert.equal(await page.isDisabled('#archiveBatch'), true);
  assert.equal(await page.textContent('#externalState'), 'Manual');
  assert.equal(await page.isDisabled('#cleanupEnabled'), true);
  assert.equal(await page.isDisabled('#cleanupRun'), true);
  assert.equal(await page.textContent('#pendingAudit'), '1,000');
  assert.equal(await page.textContent('#pendingRuns'), '12');
  assert.equal(await page.textContent('#verifiedRecords'), '1,500');
  assert.equal(await page.textContent('#verifiedObjects'), '2');
  assert.equal(await page.textContent('#verifiedBytes'), '1 MiB');
  assert.notEqual(await page.textContent('#lastVerification'), 'Never');
  await page.click('#exportBatch');
  assert.match(await page.textContent('#reason'), /S3 or MinIO/);
  await page.click('#no');
  assert.equal(maintenance.length, 0);
  const preview = async () => {
    await page.click('#retentionForm [type=submit]');
    await page.locator('#policyPreview').filter({hasText: 'Eligible now · 3,000 audit events · 14 runs'}).waitFor();
  };
  await preview();
  await page.click('#archiveBatch');
  await page.click('#no');
  assert.equal(maintenance.length, 1);
  await page.click('#archiveBatch');
  await page.click('#yes');
  await page.getByText(/Archived · 1,000 audit events/).waitFor();
  assert.deepEqual(maintenance[1], {method:'POST', path:'/api/retention/archive', body:{version:1}});
  await page.fill('[name=audit_days]', '0');
  await page.click('#retentionForm [type=submit]');
  assert.equal(maintenance.length, 2);
  await page.fill('[name=audit_days]', '45');
  assert.equal(await page.isDisabled('#exportBatch'), true);
  await page.check('#retentionForm [name=enabled]');
  await preview();
  await page.fill('[name=run_days]', '120');
  assert.equal(await page.isDisabled('#policySave'), true);
  assert.equal(await page.isVisible('#archiveBatch'), false);
  await preview();
  const draft = {...policy, enabled:true, audit_days:45, run_days:120};
  assert.deepEqual(maintenance.at(-1).body, draft);
  await page.click('#policySave');
  assert.match(await page.textContent('#reason'), /S3 or MinIO/);
  await page.click('#no');
  assert.equal(policy.version, 1);
  await page.click('#policySave');
  await page.click('#yes');
  await page.locator('#policyState').filter({hasText: 'Automatic'}).waitFor();
  assert.deepEqual(maintenance.at(-1), {method:'PUT', path:'/api/retention', body:draft});
  await page.fill('[name=audit_days]', '20');
  await preview();
  policy.version++;
  await page.click('#policySave');
  await page.click('#yes');
  await page.getByText(/Policy changed/).waitFor();
  assert.equal(await page.inputValue('[name=audit_days]'), '20');
  assert.equal(await page.isDisabled('#policySave'), true);
  await page.click('#policyReload');
  await page.click('#no');
  assert.equal(await page.inputValue('[name=audit_days]'), '20');
  await page.click('#policyReload');
  await page.click('#yes');
  await page.getByText('v3', {exact:true}).waitFor();
  assert.equal(await page.inputValue('[name=audit_days]'), '45');
  await page.click('#exportBatch');
  policy.version++;
  await page.click('#yes');
  await page.getByText('v4', {exact:true}).waitFor();
  assert.match(await page.textContent('#retentionMessage'), /Policy changed/);
  assert.deepEqual(maintenance.at(-1), {method:'POST', path:'/api/retention/export', body:{version:3}});
  failExport = true;
  await page.click('#exportBatch');
  await page.click('#yes');
  await page.getByText('Retry scheduled').waitFor();
  assert.match(await page.textContent('#externalError'), /<upload failed>.*Next retry/);
  assert.match(await page.textContent('#retentionMessage'), /Destination unavailable/);
  await page.setViewportSize({width:375,height:812});
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true);
  assert.equal(await page.locator('#externalArchive').evaluate(el => el.scrollWidth <= el.clientWidth), true);
  await page.setViewportSize({width:1280,height:800});
  failRefresh = true;
  await page.click('#exportBatch');
  await page.click('#yes');
  await page.locator('#retentionMessage').filter({hasText: 'Status refresh failed.'}).waitFor();
  assert.equal(await page.isDisabled('#exportBatch'), true);
  failRefresh = false;
  await page.click('#policyReload');
  await page.waitForSelector('#exportBatch:enabled');
  failExport = false;
  await page.click('#exportBatch');
  await page.click('#yes');
  await page.getByText('Verified · 2 objects · 1,012 records · 2 KiB').waitFor();
  await page.locator('#verifiedRecords').filter({hasText:'2,512'}).waitFor();
  assert.deepEqual(maintenance.at(-1), {method:'POST', path:'/api/retention/export', body:{version:4}});
  assert.equal(await page.isVisible('#externalError'), false);
  assert.equal(await page.isDisabled('#exportBatch'), true);
  const previewCleanup = async (expected = 'Next batch · 800') => {
    await page.click('#cleanupForm [type=submit]');
    await page.locator('#cleanupPreview').filter({hasText:expected}).waitFor();
  };
  await page.fill('#cleanupDays', '0');
  await page.click('#cleanupForm [type=submit]');
  assert.equal(cleanupRequests.length, 0);
  await page.fill('#cleanupDays', '90');
  await previewCleanup();
  assert.deepEqual(cleanupRequests.at(-1), {method:'POST', path:'/api/retention/cleanup/preview',
    body:{version:1,days:90}});
  assert.match(await page.textContent('#cleanupPreview'), /1,200.*Held · 6/);
  await page.click('#cleanupRun');
  assert.match(await page.textContent('#reason'), /800 runs.*PostgreSQL.*S3 or MinIO/);
  await page.click('#no');
  assert.equal(cleanupRequests.length, 1);
  await page.click('#cleanupRun');
  await page.click('#yes');
  await page.locator('#cleanupDeleted').filter({hasText:'800'}).waitFor();
  assert.deepEqual(cleanupRequests.at(-1), {method:'POST', path:'/api/retention/cleanup/run',
    body:{version:1, batch_id:31, records:800}});
  assert.equal(await page.isDisabled('#cleanupRun'), true);
  await page.check('#cleanupEnabled');
  assert.equal(await page.isDisabled('#cleanupSave'), true);
  await previewCleanup();
  await page.fill('#cleanupDays', '180');
  assert.equal(await page.isDisabled('#cleanupSave'), true);
  await previewCleanup();
  assert.equal(await page.isVisible('#cleanupRun'), false);
  await page.click('#cleanupSave');
  assert.match(await page.textContent('#reason'), /permanently delete.*180 days.*S3 or MinIO/);
  await page.click('#yes');
  await page.locator('#cleanupState').filter({hasText:'Scheduled'}).waitFor();
  assert.deepEqual(cleanupRequests.at(-1), {method:'PUT', path:'/api/retention/cleanup',
    body:{version:1,enabled:true,days:180}});
  await page.uncheck('#retentionForm [name=enabled]');
  await preview();
  await page.click('#policySave');
  assert.match(await page.textContent('#reason'), /turns off automatic archive cleanup/);
  await page.click('#no');
  await page.check('#retentionForm [name=enabled]');
  await previewCleanup();
  await page.selectOption('#holdScope', 'job');
  await page.fill('#caseRef', 'bad reference');
  await page.fill('#holdJob', 'sales');
  await page.click('#holdForm [type=submit]');
  assert.equal(cleanupRequests.at(-1).path, '/api/retention/cleanup/preview');
  await page.fill('#caseRef', 'CASE-2.A_B');
  await page.click('#holdForm [type=submit]');
  await page.waitForSelector('[data-release-id]');
  assert.deepEqual(cleanupRequests.at(-1), {method:'POST', path:'/api/retention/holds',
    body:{version:2,scope:'job',job_id:'sales',case_ref:'CASE-2.A_B'}});
  assert.match(await page.textContent('#activeHolds'), /sales.*<auditor>/);
  assert.equal(await page.isDisabled('#cleanupRun'), true);
  await previewCleanup('Held · 1,206');
  assert.equal(await page.isDisabled('#cleanupRun'), true);
  await page.setViewportSize({width:375,height:812});
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true);
  for (const selector of ['#cleanupForm', '#legalHolds', '#activeHolds']) {
    assert.equal(await page.locator(selector).evaluate(el => el.scrollWidth <= el.clientWidth), true);
  }
  await page.click('[data-release-id]');
  assert.match(await page.textContent('#reason'), /CASE-2.A_B.*sales.*permanently deleted/);
  await page.click('#no');
  assert.equal(cleanup.holds.length, 1);
  await page.fill('#cleanupDays', '182');
  await page.click('[data-release-id]');
  await page.click('#yes');
  await page.locator('#holdCount').filter({hasText:'0 active'}).waitFor();
  assert.deepEqual(cleanupRequests.at(-1), {method:'POST', path:'/api/retention/holds/release',
    body:{version:3,id:12}});
  assert.equal(await page.inputValue('#cleanupDays'), '182');
  await page.click('#policyReload');
  await page.click('#no');
  assert.equal(await page.inputValue('#cleanupDays'), '182');
  await page.fill('#cleanupDays', '180');
  await page.setViewportSize({width:1280,height:800});
  cleanup.version++;
  await page.click('#cleanupForm [type=submit]');
  await page.locator('#retentionMessage').filter({hasText:'Cleanup settings changed.'}).waitFor();
  assert.equal(await page.isDisabled('#caseRef'), true);
  cleanup.destination_matches = false;
  await page.click('#policyReload');
  await page.locator('#cleanupNote').filter({hasText:'destination changed'}).waitFor();
  assert.equal(await page.isDisabled('#cleanupForm [type=submit]'), true);
  assert.equal(await page.isDisabled('#cleanupEnabled'), false);
  external = {configured:false};
  await page.click('#policyReload');
  await page.getByText('Not configured', {exact:true}).waitFor();
  assert.match(await page.textContent('#externalSetup'), /DEFNEX_ARCHIVE_S3_BUCKET/);
  assert.equal(await page.isVisible('#exportBatch'), false);
  await page.uncheck('#cleanupEnabled');
  await page.click('#cleanupSave');
  await page.click('#yes');
  await page.locator('#cleanupState').filter({hasText:'Schedule off'}).waitFor();
  assert.deepEqual(cleanupRequests.at(-1).body, {version:5,enabled:false,days:180});
  assert.equal(await page.isDisabled('#cleanupEnabled'), true);
  await page.fill('#caseRef', 'CASE-3');
  await page.click('#holdForm [type=submit]');
  await page.waitForSelector('[data-release-id]');
  assert.deepEqual(cleanupRequests.at(-1).body, {version:6,scope:'all',case_ref:'CASE-3'});
  external = {configured:false, last_error:'Missing credentials.'};
  await page.click('#policyReload');
  await page.locator('#externalState').filter({hasText:'Check settings'}).waitFor();
  assert.equal(await page.textContent('#externalError'), 'Missing credentials.');
  assert.equal(await page.isVisible('#externalStats'), false);
  external = undefined;
  const previousCleanup = cleanup;
  cleanup = undefined;
  await page.click('#policyReload');
  await page.waitForSelector('#retentionData');
  assert.equal(await page.isVisible('#externalSetup'), true);
  assert.equal(await page.isVisible('#legalHolds'), false);
  assert.equal(await page.isVisible('#cleanupForm'), false);
  external = {...configured};
  cleanup = {...previousCleanup, destination_matches:true};
  auditor = true;
  archiveAccess = ['retention.hold'];
  await open();
  await nav('retention');
  await page.waitForSelector('[data-release-id]');
  assert.equal(await page.isVisible('#cleanupControls'), false);
  assert.equal(await page.isDisabled('#caseRef'), false);
  archiveAccess = ['retention.purge'];
  await open();
  await nav('retention');
  await page.waitForSelector('#cleanupControls');
  assert.equal(await page.isVisible('#holdForm'), false);
  assert.equal(await page.isVisible('[data-release-id]'), false);
  await previewCleanup('Held · 1,206');
  archiveAccess = [];
  await open();
  await nav('retention');
  await page.waitForSelector('#retentionData');
  assert.equal(await page.isVisible('#retentionControls'), false);
  assert.equal(await page.isVisible('#cleanupControls'), false);
  assert.equal(await page.isDisabled('#cleanupDays'), true);
  assert.equal(await page.isVisible('#holdForm'), false);
  assert.match(await page.textContent('#activeHolds'), /CASE-3/);
  assert.equal(await page.isVisible('[data-release-id]'), false);
  assert.equal(await page.isVisible('#externalStats'), true);
  assert.equal(await page.isVisible('#exportBatch'), false);
  assert.equal(await page.isDisabled('[name=run_days]'), true);
  auditor = false;
  viewer = true;
  await open();
  await nav('workers');
  await page.waitForSelector('[data-action=workerHistory]');
  assert.equal(await page.locator('[data-action=workerStop]').count(), 0);
  assert.equal(await page.locator('[data-page=logs],[data-page=versions],[data-page=retention]').count(), 0);
  await nav('runs');
  await page.getByText('interrupted').waitFor();
  viewer = false;
  version = null;
  await open();
  assert.equal(await page.locator('[data-page=logs],[data-page=versions],[data-page=runs],[data-page=workers],[data-page=retention]').count(), 0);
  await nav('audit');
  assert.equal(await page.isVisible('#logSource'), false);
  await nav('dbs');
  await edit('standalone');
  await page.click('#save');
  await page.waitForSelector('#notice', { state: 'hidden' });
  assert.equal(writes.length, 4);
  assert.equal(writes[3].tag, undefined);
  assert.deepEqual(errors, []);
}

(async () => {
  const browser = await chromium.launch({ channel: 'chrome', headless: true });
  try {
    const sso = await browser.newPage();
    await sso.route('https://defnex.test/**', route => {
      const path = new URL(route.request().url()).pathname;
      if (path === '/') return route.fulfill({contentType:'text/html', body:html});
      if (path === '/api/auth/session') return route.fulfill({status:401,json:{error:'authentication required'}});
      if (path === '/login') return route.fulfill({contentType:'text/html',body:read('login.html').replace('/* sso */false','true')});
      return route.fulfill({status:200,body:'redirect fixture'});
    });
    await sso.goto('https://defnex.test/');
    await sso.locator('#oidcLogin').waitFor({timeout:5000});
    assert.equal(await sso.locator('#loginForm input:visible').count(),0);
    await sso.locator('#oidcLogin').click();
    await sso.waitForURL('https://defnex.test/api/auth/oidc/start',{timeout:5000});
    await sso.close();
    await test(await browser.newPage());
    console.log('Metadata UI smoke passed');
  } finally {
    await browser.close();
  }
})().catch(err => { console.error(err); process.exitCode = 1; });
