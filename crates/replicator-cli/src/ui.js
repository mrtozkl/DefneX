'use strict';
const $ = (id) => document.getElementById(id);
const safe = (v) =>
  String(v ?? '')
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;')
    .replaceAll("'", '&#39;');
const num = (n) => Number(n || 0).toLocaleString('en-US');
const csv = (value) =>
  value
    .split(',')
    .map((x) => x.trim())
    .filter(Boolean);
const icons = {
  audit: 'M5 3h14v18H5z M9 8h6 M9 12h6 M9 16h3',
  archive: 'M3 4h18v5H3z M5 9v11h14V9 M10 13h4',
  grid: 'M3 3h7v7H3z M14 3h7v7h-7z M3 14h7v7H3z M14 14h7v7h-7z',
  pipe: 'M2 5h6v6H2z M16 13h6v6h-6z M8 8h4v8h4 M14 5h7 M3 19h7',
  db: 'M4 6a8 3 0 1 0 16 0a8 3 0 1 0-16 0 M4 6v12a8 3 0 0 0 16 0V6 M4 12a8 3 0 0 0 16 0',
  pulse: 'M2 12h5l3-9 4 18 3-9h5',
  cube: 'M12 2l9 5v10l-9 5-9-5V7z M3 7l9 5 9-5 M12 12v10',
  check: 'M4 12l5 5L20 6',
  save: 'M4 3h13l4 4v14H3V3z M7 3v6h9V3 M7 21v-8h10v8',
  moon: 'M20 15A9 9 0 0 1 9 3a9 9 0 1 0 11 12Z',
  sun: 'M17 12a5 5 0 1 1-10 0a5 5 0 1 1 10 0 M12 2v2m0 16v2M2 12h2m16 0h2M5 5l1 1m12 12 1 1M5 19l1-1M18 6l1-1',
  plus: 'M12 5v14M5 12h14',
  close: 'M6 6l12 12M6 18 18 6',
  menu: 'M3 5h18M3 12h18M3 19h18',
  next: 'M9 6l6 6-6 6',
  out: 'M10 4H4v16h6 M10 12h11m-5-5 5 5-5 5',
  search: 'M17 10a7 7 0 1 1-14 0a7 7 0 1 1 14 0M15 15l6 6',
  refresh: 'M4 11a8 8 0 0 1 13-5l3 3m0-6v6h-6M20 13a8 8 0 0 1-13 5l-3-3m0 6v-6h6',
  start: 'M6 4l14 8-14 8z',
  stop: 'M5 5h14v14H5z',
  edit: 'M4 16L17 3l4 4-13 13-5 1zM14 6l4 4',
  layers: 'M2 7l10-5 10 5-10 5z M2 12l10 5 10-5 M2 17l10 5 10-5',
  alert: 'M12 3L2 21h20z M12 10v4m0 3v.2',
  clock: 'M21 12a9 9 0 1 1-18 0a9 9 0 1 1 18 0M12 7v6l4 2',
  copy: 'M8 8h12v13H8zM4 16H3V3h12v1',
  more: 'M5 12h.1m6.9 0h.1m6.9 0h.1',
  arrow: 'M3 12h18m-6-6 6 6-6 6',
  user: 'M16 7a4 4 0 1 1-8 0a4 4 0 1 1 8 0M4 21a8 6 0 0 1 16 0',
};
const icon = (name) =>
  '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="' +
  icons[name] +
  '"/></svg>';
const engines = {
  postgres: [
    'PostgreSQL',
    '#336aa1',
    'M9 16c-2 4-4 1-5-3C2 8 2 3 7 3c2 0 3 1 5 1 4-2 10-1 9 4l-3 8 3 1q-3 3-6 1l-1 3q-3 2-3-2v-4q-2 3-5 3M8 13Q6 4 12 4q6 0 5 8l-2 2v4M9 9h1m4 0h1',
  ],
  oracle: [
    'Oracle',
    '#db442f',
    'M8 6h8a6 6 0 0 1 0 12H8A6 6 0 0 1 8 6ZM8 8h8a4 4 0 0 1 0 8H8A4 4 0 0 1 8 8Z',
  ],
  mssql: ['SQL Server', '#c64460', 'M6 2l13 5-14 12 13 3L6 2M4 12l15-5-1 15-14-10Z'],
  mongodb: ['MongoDB', '#14975b', 'M12 2C5 10 7 16 12 20c5-4 7-10 0-18Zm0 8v12'],
  couchbase: ['Couchbase', '#da384e', 'M4 8h3v5h10V8h3v9H4zM7 8V6h10v2'],
  s3: ['Amazon S3', '#d3880c', 'M4 5q8-4 16 0l-2 15H6zM4 5q8 5 16 0M6 12q6 7 12 0'],
  iceberg: ['Iceberg', '#1581bf', 'M2 17l6-10 4 4 3-8 7 14H2ZM3 20h17M6 12l2-2 3 4 5-2'],
  kafka: [
    'Apache Kafka',
    '#7358bb',
    'M10 12a3 3 0 1 1-6 0a3 3 0 1 1 6 0M7 9V6m0 9v3M10 11l6-4m-6 6 6 4M9 4a2 2 0 1 1-4 0 2 2 0 1 1 4 0M9 20a2 2 0 1 1-4 0 2 2 0 1 1 4 0M20 6a2 2 0 1 1-4 0 2 2 0 1 1 4 0M20 18a2 2 0 1 1-4 0 2 2 0 1 1 4 0',
  ],
};
function badge(engine) {
  const [, color, path] = engines[engine] || ['Unknown', '#778899', icons.db];
  return '<span class="badge" style="--c:' + color + '">' + icon('db').replace(icons.db, path) + '</span>';
}
const pages = {
  home: ['Overview', 'grid', 'Replication overview', 'Monitor data movement and pipeline health.'],
  jobs: ['Pipelines', 'pipe', 'Pipelines', 'Manage sources, destinations, mappings and checkpoints.'],
  dbs: ['Connections', 'db', 'Connections', 'Configure shared database, storage and streaming endpoints.'],
  versions: ['Versions', 'layers', 'Workspace versions', 'Review the latest 100 configurations and restore an earlier version. Times are local.'],
  metrics: [
    'Metrics',
    'pulse',
    'Metrics',
    'Latest run per pipeline. Prometheus counters span all runs since startup.',
  ],
  schedules: ['Schedules', 'clock', 'Pipeline schedules', 'Start a saved pipeline once or at fixed intervals. All times use your local time zone.'],
  schema: ['Schema changes', 'layers', 'Schema changes', 'Compare live column names, data types and key positions with a reviewed baseline.'],
  workers: ['Workers', 'grid', 'Workers', 'Latest worker per pipeline. Select a pipeline for run history. Times are local.'],
  runs: ['Run history', 'clock', 'Run history', 'The latest 50 runs for the selected pipeline, including independent workers. Times are local.'],
  logs: ['Worker logs', 'alert', 'Worker logs', 'Recent worker events recorded in PostgreSQL. Times are local.'],
  audit: ['Audit log', 'audit', 'Audit log', 'Up to 500 recent requests on this server. Times are local. Select an action to inspect its details.'],
  retention: ['Log retention', 'archive', 'Log retention', 'Manage live logs, archived records and legal holds. Times are local.'],
  backups: ['Backups', 'clock', 'Backups and recovery', 'Manage logical backups and verify recovery points. Times are local.'],
  deploy: [
    'Deployment',
    'cube',
    'Kubernetes deployment',
    'Generate manifests for saved, enabled pipelines. The YAML includes credentials.',
  ],
};
let workspace,
  workspaceVersion = null,
  versionConflict = false,
  page = 'home',
  statuses = new Map(),
  dirty = false,
  saved = false,
  loading = false;
let paused = false,
  online = false,
  timer,
  toastTimer,
  routeId = '',
  session,
  dialogState;
const can = (permission) => session?.permissions?.includes(permission);
const canAudit = () => session?.auth_enabled && can('audit.read');
let auditEvents = [], auditMessage = '', auditRevision = 0;
const canEdit = () => can('workspace.save');
const managed = () => workspaceVersion != null;
const recordPage = () => ['versions', 'workers', 'runs', 'logs'].includes(page);
let records = [], recordsMessage = '', recordsRevision = 0;
function canVisit(id) {
  if (id === 'metrics' && session?.scoped) return false;
  if (['schedules','schema'].includes(id)) return managed() && canEdit() && !session?.scoped &&
    can(id === 'schedules' ? 'job.start' : 'catalog.read');
  if (id === 'versions') return managed() && canEdit();
  if (id === 'runs' || id === 'workers') return managed() && can('console.read');
  if (id === 'logs' || id === 'retention') return managed() && session?.authenticated && canAudit();
  if (id === 'audit') return canAudit();
  if (id === 'backups') return managed() && session?.authenticated && can('backup.read');
  if (id === 'deploy') return can('deployment.export');
  return Object.hasOwn(pages, id);
}
const canOpenSynthetic = () => ['synthetic.generate', 'synthetic.start', 'synthetic.read',
  'synthetic.provider.read', 'synthetic.provider.add', 'synthetic.provider.test'].some(can);
function allowedAction(action) {
  if (action === 'rollback' || action === 'reloadWorkspace') return canVisit('versions');
  if (action === 'runHistory') return canVisit('runs');
  if (action === 'workerStart') return canVisit('workers') && can('job.start');
  if (action === 'workerStop') return canVisit('workers') && can('job.stop');
  if (['edit', 'db', 'add', 'remove', 'addMap', 'removeMap'].includes(action)) return canEdit();
  if (['start', 'stop'].includes(action)) return can('job.' + action);
  if (action === 'reset') return can('checkpoint.reset');
  if (action === 'synthetic') return canOpenSynthetic();
  return true;
}
const busy = new Set();
const active = (state) => ['running', 'starting', 'stopping'].includes(state);
const status = (id) => statuses.get(id) || { state: 'idle', events_applied: 0, batches_committed: 0 };
function toast(message, error = false) {
  clearTimeout(toastTimer);
  $('toast').className = error ? 'error' : '';
  $('toast').textContent = message;
  $('toast').hidden = false;
  toastTimer = setTimeout(() => ($('toast').hidden = true), 4500);
}
async function reviewedAction(path, body, description) {
  const first = await request(path, 'POST', body);
  const review = first.pending_approval;
  if (!review) return first;
  if (!review.can_approve) {
    toast('Request saved. A different authorized account must review this action within ten minutes.');
    return null;
  }
  if (!await confirmAction('Approve ' + description + '?',
    'Requested by ' + review.requested_by + '. This will perform the action immediately.', 'Approve')) return null;
  const result = await request(path, 'POST', body, false, review.id);
  if (result.pending_approval) throw Error('Approval is still pending.');
  return result;
}
async function request(path, method = 'GET', body, raw = false, approval = null) {
  const versioned = (method === 'PUT' && path === '/api/workspace') ||
    (method === 'POST' && path === '/api/workspace/rollback');
  const res = await fetch(path, {
    method,
    cache: 'no-store',
    headers: {
      ...(body ? { 'Content-Type': 'application/json' } : {}),
      ...(approval ? { 'X-DefneX-Approval': approval } : {}),
      ...(versioned && managed() ? { 'If-Match': '"' + workspaceVersion + '"' } : {}),
      ...(raw === 'dataset' ? { Accept: 'application/x-ndjson' } : {}),
    },
    body: body ? JSON.stringify(body) : undefined,
  });
  if (res.status === 401 || (res.status === 403 &&
      ['/api/auth/session', '/api/status', '/api/workspace'].includes(path) && !body)) {
    leaveConsole();
    throw Error('Sign in again.');
  }
  if (raw === 'dataset' && res.ok) {
    const size = Number(res.headers.get('x-preview-bytes'));
    if (!Number.isSafeInteger(size) || size < 1) throw Error('Missing synthetic data preview.');
    const blob = await res.blob();
    const preview = JSON.parse(await blob.slice(0, size).text());
    return { preview, download: blob.slice(size, blob.size, 'application/json') };
  }
  const text = await res.text();
  let data;
  try {
    data = JSON.parse(text);
  } catch {
    data = null;
  }
  if (!res.ok) {
    const message = data?.error || text || 'Request failed';
    if (versioned && managed() && res.status === 409 && /workspace changed/i.test(message)) {
      versionConflict = true;
    }
    throw Object.assign(Error(message), { status: res.status });
  }
  return raw ? text : data;
}
function options(items, current) {
  return items
    .map(
      ([id, label]) =>
        `<option value="${safe(id)}" ${id === current ? 'selected' : ''}>${safe(label)}</option>`,
    )
    .join('');
}
function navigate(next, pipeline = '') {
  if (!canVisit(next)) return;
  clearRetention();
  records = [];
  recordsRevision++;
  auditEvents = [];
  auditRevision++;
  page = next;
  document.body.classList.remove('open');
  const [name, , title, subtitle] = pages[page];
  $('pageName').textContent = name;
  $('title').textContent = title;
  $('subtitle').textContent = page === 'audit' && managed()
    ? 'Recent requests saved in PostgreSQL across restarts. Times are local. Select an action to inspect its details.'
    : subtitle;
  document.title = name + ' · DefneX';
  $('search').value = '';
  $('auditAction').hidden = page !== 'audit';
  $('auditAction').replaceChildren();
  $('logSource').hidden = !managed() || !['audit', 'logs', 'runs'].includes(page);
  $('logSource').value = 'live';
  $('filter').hidden = page === 'versions';
  $('filter').setAttribute('aria-label', page === 'runs' ? 'Select pipeline' : 'Filter');
  $('search').placeholder = page === 'audit' ? 'Search audit log' : page === 'dbs' ? 'Search connections' : 'Search pipelines';
  $('filter').innerHTML = options(
    page === 'audit'
      ? [['', 'All outcomes'], ['success', 'Success'], ['denied', 'Denied'], ['failed', 'Failed']]
      : page === 'dbs'
      ? [['', 'All engines'], ...Object.entries(engines).map(([k, v]) => [k, v[0]])]
      : [
          ['', 'All statuses'],
          ...['Running', 'Starting', 'Stopping', 'Stopped', 'Idle', 'Error'].map((s) => [s.toLowerCase(), s]),
        ],
    '',
  );
  $('listTitle').textContent =
    page === 'audit' ? 'Requests' : page === 'dbs' ? 'Data connections' : page === 'metrics' ? 'Worker activity' : 'Pipelines';
  $('kpis').hidden = !['home', 'metrics'].includes(page);
  $('trend').hidden = page !== 'metrics';
  $('flow').hidden = page !== 'home';
  $('list').hidden = page === 'deploy' || maintenancePage();
  $('operations').hidden = !['schedules','schema'].includes(page);
  opsGeneration++;
  $('opsForm').replaceChildren();
  $('opsRows').replaceChildren();
  $('backups').hidden = page !== 'backups';
  $('retention').hidden = page !== 'retention';
  for (const id of ['refresh', 'poll', 'update']) $(id).hidden = maintenancePage();
  $('policyUpdated').hidden = page !== 'retention';
  document.querySelector('header .line').hidden = maintenancePage();
  $('output').hidden = !['deploy', 'metrics'].includes(page);
  $('outTitle').textContent = page === 'deploy' ? 'Kubernetes YAML' : 'Prometheus exposition';
  $('raw').textContent = page === 'deploy' ? 'Generate YAML to preview the saved configuration.' : '';
  $('generate').textContent = page === 'deploy' ? 'Generate YAML' : 'Refresh';
  $('copy').disabled = true;
  $('actions').innerHTML =
    !canEdit() || ['deploy', 'metrics', 'audit'].includes(page)
      ? ''
      : `<button class="primary" data-action="add">${icon('plus')}New ${page === 'dbs' ? 'connection' : 'pipeline'}</button>`;
  if (recordPage()) {
    const titles = { versions: 'Versions', workers: 'Workers', runs: 'Runs', logs: 'Events' };
    $('listTitle').textContent = titles[page];
    $('search').placeholder = 'Search ' + titles[page].toLowerCase();
    if (page === 'runs') {
      const jobs = workspace.jobs.map(j => [j.job_id, j.job_id]);
      if (pipeline && !jobs.some(([id]) => id === pipeline)) jobs.unshift([pipeline, pipeline]);
      $('filter').innerHTML = options(jobs, pipeline);
    } else if (page === 'workers') {
      $('filter').innerHTML = options([['', 'All workers'], ['active', 'Active'], ['inactive', 'Inactive']], '');
    } else if (page === 'logs') {
      $('filter').innerHTML = options([['', 'All levels'], ['info', 'Info'], ['warning', 'Warning'], ['error', 'Error']], '');
    }
    $('actions').innerHTML = '<button data-action="reloadRecords">' + icon('refresh') + 'Refresh</button>';
    loadRecords();
  } else if (page === 'audit') {
    $('actions').innerHTML = '<button data-action="reloadAudit">' + icon('refresh') + 'Refresh log</button>';
    loadAudit();
  } else if (['schedules','schema'].includes(page)) {
    $('actions').innerHTML = '<button id="opsReload">' + icon('refresh') + 'Refresh</button>';
    $('opsReload').onclick = () => navigate(page);
    loadOperations(opsGeneration);
  } else if (page === 'backups') {
    $('actions').innerHTML = '<button id="reloadBackups">' + icon('refresh') + 'Refresh</button>';
    $('reloadBackups').onclick = () => loadBackups();
    loadBackups();
  } else if (page === 'retention') {
    $('actions').innerHTML = '<button id="policyReload">' + icon('refresh') + 'Refresh</button>';
    $('policyReload').onclick = loadRetention;
    loadRetention();
  }
  if (page === 'dbs' && canOpenSynthetic())
    $('actions').insertAdjacentHTML('beforeend', '<button data-action="synthetic">' + icon('layers') + 'Synthetic data</button>');
  render();
  if (page === 'metrics') loadOutput();
}
function render() {
  const jobs = workspace.jobs,
    count = Object.keys(workspace.databases).length;
  $('nav').innerHTML = Object.entries(pages)
    .filter(([id]) => canVisit(id))
    .map(
      ([id, [name, ico]]) =>
        (id === 'home' ? '<h3>Workspace</h3>' : id === 'metrics' ? '<h3>Operations</h3>' : '') +
        `<button data-page="${id}" class="${page === id ? 'active' : ''}" ${page === id ? 'aria-current="page"' : ''}>${icon(ico)}${name}${id === 'jobs' ? '<span>' + jobs.length + '</span>' : id === 'dbs' ? '<span>' + count + '</span>' : ''}</button>`,
    )
    .join('');
  $('save').hidden = maintenancePage() || !canEdit();
  $('validate').hidden = maintenancePage() || !can('workspace.validate');
  $('save').disabled = (!dirty && saved) || busy.has('save') || versionConflict;
  $('versionConflict').hidden = maintenancePage() || !versionConflict;
  if (page === 'versions') {
    $('listTitle').textContent = workspaceVersion ? 'Loaded version ' + num(workspaceVersion) : 'No saved version';
    recordList();
  }
  $('save').classList.toggle('primary', dirty || !saved);
  $('notice').hidden = online && (maintenancePage() || (saved && !dirty));
  $('notice').className = online ? '' : 'error';
  $('notice').textContent = !online
    ? 'Status unavailable. Last known values are shown.'
    : dirty
      ? 'Unsaved changes. Validate and save before starting pipelines or exporting YAML.'
      : !saved
        ? (managed() ? 'New workspace' : 'Sample workspace') + ' · Configure connections and save before starting pipelines.'
        : '';
  $('generate').disabled = page === 'deploy' && (dirty || !saved || versionConflict);
  if (page === 'home') {
    if (!jobs.some((j) => j.job_id === routeId)) routeId = '';
    $('route').innerHTML = options(
      [['', 'All pipelines'], ...jobs.map((j) => [j.job_id, j.job_id])],
      routeId,
    );
  }
  liveView();
}
function liveView() {
  const jobs = workspace.jobs,
    stats = jobs.map((j) => status(j.job_id));
  const total = (key) => stats.reduce((a, s) => a + (s[key] || 0), 0);
  const running = stats.filter((s) => s.state === 'running').length,
    failed = stats.filter((s) => s.state === 'error').length;
  const cards =
    page === 'metrics'
      ? [
          ['pulse', 'Applied events', num(total('events_applied')), ''],
          ['layers', 'Batches committed', num(total('batches_committed')), 'blue'],
          ['alert', 'Batch errors', num(total('batch_errors')), 'rose'],
          ['db', 'DLQ records', num(total('dlq_records')), 'violet'],
        ]
      : [
          ['pipe', 'Running pipelines', running + ' <small>/ ' + jobs.length + '</small>', ''],
          ['db', 'Connections', Object.keys(workspace.databases).length, 'blue'],
          ['layers', 'Events applied', num(total('events_applied')), 'violet'],
          ['alert', 'Failed pipelines', failed, failed ? 'rose' : ''],
        ];
  $('kpis').innerHTML = cards
    .map(
      ([ico, title, value, color]) =>
        `<div class="kpi"><div class="tag"><span class="tile ${color}">${icon(ico)}</span>${title}</div><div class="number">${value}</div></div>`,
    )
    .join('');
  if (page === 'home') drawMap();
  if (page === 'metrics') drawChart();
  if (['home', 'jobs', 'dbs', 'metrics'].includes(page)) list();
}
function drawMap() {
  const jobs = workspace.jobs.filter((j) => !routeId || routeId === j.job_id);
  if (!jobs.length) {
    $('network').innerHTML = '<div class="empty">Create a pipeline to see its source and destination.</div>';
    return;
  }
  const ids = Object.keys(workspace.databases);
  const groups = ['source_db_id', 'target_db_id'].map((k) => [...new Set(jobs.map((j) => j[k]))]);
  const limit = 4,
    n = Math.min(limit, Math.max(...groups.map((g) => g.length)));
  const h = n * 75 + (matchMedia('(max-width:760px)').matches ? 19 : 35);
  let paths = '';
  function side(index) {
    const group = groups[index],
      shown = group.slice(0, limit);
    return (
      '<div class="nodes">' +
      shown
        .map((id, i) => {
          const db = workspace.databases[id],
            eng = db?.engine;
          const y = h / 2 + (i - (shown.length - 1) / 2) * 75;
          const d = index
            ? `M 200 ${h / 2} C 320 ${h / 2} 280 ${y} 400 ${y}`
            : `M 0 ${y} C 120 ${y} 80 ${h / 2} 200 ${h / 2}`;
          const moving = jobs.some(
            (j) => j[index ? 'target_db_id' : 'source_db_id'] === id && status(j.job_id).state === 'running',
          );
          const color = index ? 'var(--blue)' : 'var(--teal)';
          paths +=
            `<path d="${d}" stroke="${color}" opacity=".35" vector-effect="non-scaling-stroke"/>` +
            (moving && online
              ? `<path class="moving" d="${d}" stroke="${color}" vector-effect="non-scaling-stroke"/>`
              : '');
          const label = group.length > limit && i === limit - 1;
          return `<button class="node" data-action="${label || !canEdit() ? 'all' : 'db'}" data-index="${ids.indexOf(id)}" title="${safe(id)}">
        ${label ? icon('more') : badge(eng)}<span class="grow"><strong>${label ? '+' + (group.length - limit + 1) + ' more' : safe(id)}</strong>
        <small>${index ? 'Target' : 'Source'} · ${label ? 'View all' : engines[eng]?.[0] || 'Unknown'}</small></span></button>`;
        })
        .join('') +
      '</div>'
    );
  }
  const left = side(0),
    right = side(1);
  $('network').innerHTML =
    left +
    '<div class="hub" title="DefneX CDC"><svg><use href="#mark"/></svg></div>' +
    right +
    `<svg class="wires" viewBox="0 0 400 ${h}" preserveAspectRatio="none" fill="none" stroke-width="2" aria-hidden="true">${paths}</svg>`;
}
function tool(action, label, i, disabled = false, ico = action) {
  if (!allowedAction(action)) return '';
  return `<button data-action="${action}" data-index="${i}" class="icon ${action}" aria-label="${label}" title="${label}" ${disabled ? 'disabled' : ''}>${icon(ico)}</button>`;
}
const maintenancePage = () => ['retention','backups','schedules','schema'].includes(page);
let opsGeneration = 0;
async function loadOperations(generation) {
  const form = $('opsForm'), rows = $('opsRows'), title = $('opsSummary');
  const current = () => generation === opsGeneration;
  const message = (text, error = false) => {
    if (!current()) return;
    title.classList.toggle('error', error);
    title.textContent = text;
  };
  function table(head, data) {
    rows.innerHTML = '<table><thead><tr>' + head.map(h => '<th>' + safe(h) + '</th>').join('') +
      '</tr></thead><tbody>' + data.map(([kind, ...values]) =>
        '<tr class="' + kind + '">' + values.map(v => '<td>' + safe(v) + '</td>').join('') + '</tr>').join('') + '</tbody></table>';
  }
  if (!saved || dirty || versionConflict || !workspaceVersion)
    return message('Save or reload the workspace before continuing.', true);
  const version = workspaceVersion;
  const time = t => t ? new Date(t).toLocaleString() : '—';
  const field = (label, html) => '<label>' + label + html + '</label>';
  const select = (id, list) => '<select id="' + id + '" required>' + options(list, '') + '</select>';
  const busyForm = b => { for (const item of form.elements) item.disabled = b; };
  message('Loading…');
  if (page === 'schedules') {
    if (!workspace.jobs.length) return message('Create a pipeline to schedule a start.');
    let plans;
    try { plans = await request('/api/schedules'); }
    catch (e) { return message(e.message, true); }
    if (!current()) return;
    const byJob = new Map(plans.map(s => [s.job_id, s]));
    const jobs = workspace.jobs.map(j => [j.job_id, j.job_id + (j.enabled === false ? ' · disabled' : '')]);
    form.innerHTML = field('Pipeline', select('opsJob', jobs)) +
      field('Next start', '<input id="opsNext" type="datetime-local" required>') +
      field('Repeat every (min)', '<input id="opsEvery" type="number" min="0" max="525600" step="1" required>') +
      '<button class="primary" id="opsSave">Save schedule</button><button type="button" id="opsPause">Pause</button>' +
      '<p>Use 0 for a single start. Running jobs are skipped. Missed starts are combined. After a workspace change, review and save each schedule again. Pausing leaves running jobs active.</p>';
    const job = $('opsJob'), next = $('opsNext'), repeat = $('opsEvery');
    job.onchange = () => {
      const s = byJob.get(job.value);
      const date = new Date(s?.next_run || Date.now() + 10 * 60000);
      next.value = new Date(date.getTime() - date.getTimezoneOffset() * 60000).toISOString().slice(0, 16);
      repeat.value = s?.every_minutes || 0;
      $('opsPause').disabled = !s?.next_run;
      $('opsSave').disabled = workspace.jobs.find(j => j.job_id === job.value)?.enabled === false;
    };
    job.onchange();
    message('Saved schedules · Workspace v' + version);
    table(['Pipeline','Next start','Interval','Last attempt','Status'], jobs.map(([id]) => {
      const s = byJob.get(id), stale = s && s.workspace_version !== version;
      return [stale ? 'removed' : '', id, stale ? '—' : time(s?.next_run),
        !s ? '—' : s.every_minutes ? num(s.every_minutes) + ' min' : 'Once',
        time(s?.claimed_at), stale ? 'Review required' : s?.outcome || 'Unscheduled'];
    }));
    async function save(pause) {
      const ms = pause ? null : new Date(next.value).getTime();
      if (!pause && (!Number.isFinite(ms) || ms <= Date.now())) return message('Choose a future start time.', true);
      const id = job.value;
      const data = {job_id:id, workspace_version:version, revision:byJob.get(id)?.revision || 0,
        next_ms:ms, every_minutes:pause ? 0 : Number(repeat.value)};
      if (!pause && !await confirmAction('Schedule ' + id + '?', 'Next start ' + time(ms) +
          (data.every_minutes ? ', then every ' + num(data.every_minutes) + ' minutes.' : ', once.'), 'Schedule')) return;
      if (!current()) return;
      busyForm(true);
      try {
        await request('/api/schedules','PUT',data);
        if (current()) { toast(pause ? 'Schedule paused' : 'Schedule saved'); navigate('schedules'); }
      } catch(e) {
        if (current()) { message(e.message,true); busyForm(false); $('opsPause').disabled = !byJob.get(id)?.next_run; }
      }
    }
    form.onsubmit = e => { e.preventDefault(); save(false); };
    $('opsPause').onclick = () => save(true);
    return;
  }
  const databases = Object.entries(workspace.databases).filter(([,d]) => ['postgres','mssql','oracle'].includes(d.engine));
  if (!databases.length) return message('Save a PostgreSQL, SQL Server or Oracle connection first.');
  form.innerHTML = field('Connection', select('opsDb', databases.map(([id]) => [id,id]))) +
    field('Schema', '<input id="opsSchema" required maxlength="256" placeholder="public">') +
    field('Table', '<input id="opsTable" required maxlength="256" placeholder="orders">') +
    '<button class="primary">Compare</button><button type="button" id="opsCapture" disabled>Save baseline</button>' +
    '<p>Baselines belong to the current workspace version. A comparison reads the catalog only. No DDL is executed.</p>';
  let revision = null;
  const reset = () => {
    revision = null;
    $('opsCapture').disabled = true;
    rows.replaceChildren();
    message('Choose a table to compare');
  };
  form.oninput = reset;
  reset();
  async function compare(capture) {
    const query = {database_id:$('opsDb').value, table:$('opsTable').value,
      schema:$('opsSchema').value, workspace_version:version};
    if (capture) {
      if (revision == null || !await confirmAction('Save current schema?',
          'Read the live columns again and replace the baseline for ' + query.schema + '.' + query.table + '.', 'Save baseline')) return;
      query.revision = revision;
    }
    if (!current()) return;
    busyForm(true);
    message('Checking catalog…');
    try {
      const {baseline,columns} = await request('/api/schema/compare','POST',query);
      if (!current()) return;
      const before = new Map((baseline?.columns || []).map(c => [c.name,c]));
      const after = new Map(columns.map(c => [c.name,c]));
      const detail = c => !c ? '—' : (c.data_type || 'Unknown') + (c.key_position ? ' · Key ' + c.key_position : '');
      const data = Array.from(new Set([...before.keys(), ...after.keys()]), name => {
        const a = before.get(name), b = after.get(name);
        const state = !baseline ? 'Current' : !a ? 'Added' : !b ? 'Removed' : detail(a) !== detail(b) ? 'Changed' : 'Unchanged';
        return [state === 'Removed' ? 'removed' : ['Added','Changed'].includes(state) ? 'changed' : '',name,detail(a),detail(b),state];
      });
      table(['Column','Baseline','Live','Status'],data);
      revision = columns.length ? baseline?.revision || 0 : null;
      message(!columns.length ? 'No visible columns. Check table visibility and permissions.' :
        baseline ? data.filter(r => r[0]).length + ' changes · Baseline from ' + time(baseline.captured_at) :
        'No baseline · Review ' + columns.length + ' columns before saving.', !columns.length);
    } catch(e) { if (current()) { reset(); message(e.message,true); } }
    finally { if (current()) { busyForm(false); $('opsCapture').disabled = revision == null; } }
  }
  form.onsubmit = e => { e.preventDefault(); compare(false); };
  $('opsCapture').onclick = () => compare(true);
}
let backupState, backupTimer, restoreJob, backupRevision = 0;
function resetBackupView() {
  clearTimeout(backupTimer);
  backupRevision++;
  backupState = restoreJob = null;
  $('restoreForm').reset();
  $('restoreForm').hidden = $('backupNow').hidden = true;
  for (const id of ['agentState','backupSummary','backupHistory','backupMessage','restoreDetails']) $(id).replaceChildren();
}
function drawBackups() {
  const state = backupState;
  if (!state) return;
  const {online, recovery_db: db, jobs} = state;
  const busy = jobs.some(j => ['queued','running'].includes(j.state));
  const latest = jobs.find(j => j.operation === 'backup' && j.state === 'succeeded');
  const date = s => s ? new Date(s).toLocaleString() : '—';
  $('agentState').textContent = !online ? 'Agent offline' : busy ? 'In progress' : 'Ready';
  $('agentState').className = 'state' + (online ? ' running' : '');
  $('backupNow').hidden = !can('backup.manage');
  $('backupNow').disabled = !online || busy;
  $('backupSummary').innerHTML = [['Latest backup', date(latest?.finished_at)],
    ['Compressed size', latest ? formatBytes(latest.bytes) : '—'], ['Recovery database',db || 'Disabled'],
    ['Last archived WAL',state.archiving ? date(state.last_wal) : 'Archiving off'], ['Connected replicas',num(state.replicas)]]
    .map(([label,value]) => '<div><dt>' + label + '</dt><dd>' + safe(value) + '</dd></div>').join('');
  const filter = $('backupFilter').value;
  $('backupHistory').innerHTML = jobs.filter(j => !filter || j.operation === filter).map(j => {
    const actions = j.operation === 'backup' && j.state === 'succeeded' && j.available && online && !busy;
    const button = (op,label) => '<button data-operation="' + op + '" data-job="' + j.id + '">' + label + '</button>';
    return '<li><div><strong>' + ({backup:'Backup', verify:'Verification', restore:'Restore'})[j.operation] +
      ' · #' + j.id + '</strong><small>' + safe(date(j.created_at)) + ' · ' + safe(j.actor) +
      (j.bytes ? ' · ' + formatBytes(j.bytes) : '') + (j.recovery_db ? ' · ' + safe(j.recovery_db) : '') + '</small>' +
      (j.backup_id ? '<code>' + safe(j.backup_id) + '</code>' : '') +
      (j.state === 'interrupted' ? '<small>Outcome unknown. Check the destination before retrying.</small>' :
       j.state === 'failed' ? '<small>Check the backup agent logs before retrying.</small>' : '') +
      '</div><span class="state ' + (j.state === 'succeeded' ? 'running' : j.state === 'failed' ? 'error' : '') +
      '">' + safe(j.state) + '</span>' + (actions && can('backup.manage') ? button('verify','Verify') : '') +
      (actions && db && can('backup.restore') ? button('restore','Restore') : '') + '</li>';
  }).join('') || '<li>No matching operations in the latest 100 jobs.</li>';
}
async function loadBackups(message = '', error = false) {
  resetBackupView();
  const revision = backupRevision;
  $('backupMessage').textContent = 'Reading backup history…';
  try {
    const data = await request('/api/backups');
    if (revision !== backupRevision || page !== 'backups') return;
    backupState = data;
    drawBackups();
    const active = data.jobs.some(j => ['queued','running'].includes(j.state));
    if (active && data.online) backupTimer = setTimeout(() => loadBackups(), 3500);
    $('backupMessage').textContent = message || (!data.online ? 'Start the dedicated backup agent to enable operations. History remains available.' :
      active ? 'Refreshing while the operation is in progress…' : '');
  } catch (e) {
    if (revision !== backupRevision) return;
    $('backupMessage').textContent = e.message;
    error = true;
  }
  $('backupMessage').className = error ? 'error' : '';
}
async function submitBackup(op, job) {
  const data = backupState;
  if (!data?.online || !can(op === 'restore' ? 'backup.restore' : 'backup.manage')) return;
  const body = {version:data.version};
  if (job) body.backup_id = job.backup_id;
  if (op === 'restore') {
    if (!data.recovery_db || $('restoreName').value !== data.recovery_db) return;
    body.confirm_database = data.recovery_db;
    if (!await confirmAction('Restore backup #' + job.id + '?','Import into ' + data.recovery_db +
      ' only if empty. Retention schedules will be disabled. Check the result before connecting any workers.', 'Restore backup')) return;
  }
  if (data !== backupState) return;
  $('backupMessage').textContent = 'Submitting operation…';
  backupState = null;
  const revision = backupRevision;
  try {
    const result = await request('/api/backups/' + op,'POST',body);
    if (revision === backupRevision) loadBackups('Operation #' + result.job_id + ' queued.');
  } catch (e) {
    if (revision === backupRevision) loadBackups(e.message,true);
  }
}
let retention = null;
const policyInputs = () => $('retentionForm').querySelectorAll('input');
function clearRetention() {
  resetBackupView();
  retention = null;
  $('retentionData').hidden = true;
  $('exportBatch').textContent = 'Export one batch';
  $('retentionForm').reset();
  $('cleanupForm').reset();
  $('holdForm').reset();
  for (const id of ['retentionMessage', 'policyPreview', 'retentionStorage', 'storageWarning',
    'lastMaintenance', 'lastBatch', 'nextMaintenance', 'maintenanceError', 'policyState', 'policyVersion', 'policyUpdated',
    'externalState', 'pendingAudit', 'pendingRuns', 'verifiedObjects', 'verifiedRecords', 'verifiedBytes',
    'lastVerification', 'externalError', 'externalNote', 'cleanupState', 'cleanupPreview', 'cleanupLast',
    'cleanupNext', 'cleanupDeleted', 'cleanupError', 'cleanupNote', 'holdPipelines', 'activeHolds', 'holdCount']) {
    $(id).replaceChildren();
  }
}
function policyDraft() {
  const draft = {version: retention.policy.version};
  for (const field of policyInputs()) {
    draft[field.name] = field.type === 'checkbox' ? field.checked : field.valueAsNumber;
  }
  return draft;
}
function policyChanged() {
  return retention?.policy && Object.entries(policyDraft()).some(([k, v]) => retention.policy[k] !== v);
}
function cleanupChanged() {
  const saved = retention?.cleanup;
  return saved && (saved.days !== $('cleanupDays').valueAsNumber || saved.enabled !== $('cleanupEnabled').checked);
}
function retentionChanged() {
  return policyChanged() || cleanupChanged() || (retention?.cleanup &&
    ($('caseRef').value || $('holdScope').value !== 'all' || $('holdJob').value));
}
function policyMessage(text, error = false) {
  $('retentionMessage').textContent = text;
  $('retentionMessage').className = error ? 'error' : '';
  $('retentionMessage').hidden = !text;
}
function logCounts(audits, runs) {
  return num(audits) + (audits === 1 ? ' audit event' : ' audit events') + ' · ' +
    num(runs) + (runs === 1 ? ' run' : ' runs');
}
function formatBytes(bytes) {
  const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB', 'PiB'];
  let i = 0;
  while (bytes >= 1024 && i < units.length - 1) { bytes /= 1024; i++; }
  return Number(bytes).toLocaleString('en-US', { maximumFractionDigits: 2 }) + ' ' + units[i];
}
function displayExternalArchive(external, enabled) {
  const ready = !!external?.configured;
  const error = external?.last_error;
  const retry = external?.next_retry_at;
  retention.external = external;
  $('externalSetup').hidden = ready;
  $('externalStats').hidden = !ready;
  $('externalNote').hidden = !ready;
  $('externalError').hidden = !error && !retry;
  $('externalError').textContent = [error, retry && 'Next retry · ' + new Date(retry).toLocaleString()]
    .filter(Boolean).join(' · ');
  $('externalState').className = 'state' + (error ? ' error' : ready && enabled ? ' running' : '');
  $('externalState').textContent = !ready ? (error ? 'Check settings' : 'Not configured') :
    retry ? 'Retry scheduled' : error ? 'Export failed' : enabled ? 'Automatic' : 'Manual';
  if (!ready) return;
  $('pendingAudit').textContent = num(external.pending_audit);
  $('pendingRuns').textContent = num(external.pending_runs);
  $('verifiedObjects').textContent = num(external.verified_objects);
  $('verifiedRecords').textContent = num(external.verified_records);
  $('verifiedBytes').textContent = formatBytes(external.verified_bytes);
  $('lastVerification').textContent = external.last_verified_at
    ? new Date(external.last_verified_at).toLocaleString() : 'Never';
}
function hasPendingExport(external) {
  return external?.configured && (external.pending_audit > 0 || external.pending_runs > 0);
}
function holdLabel(hold) {
  return {all: 'All records', audit: 'Audit events', runs: 'Runs and worker logs',
    job: 'Pipeline · ' + hold.job_id}[hold.scope];
}
function cleanupBatchLabel({records, kind}) {
  if (!records) return '0';
  return num(records) + (kind === 'runs' ? (records === 1 ? ' run' : ' runs') :
    (records === 1 ? ' audit event' : ' audit events'));
}
function displayCleanup(cleanup, keepDraft = false) {
  retention.cleanup = cleanup;
  retention.cleanupPreview = null;
  $('cleanupForm').hidden = $('legalHolds').hidden = !cleanup;
  if (!cleanup) return;
  if (!keepDraft) {
    $('cleanupDays').value = cleanup.days;
    $('cleanupEnabled').checked = cleanup.enabled;
  }
  const paused = cleanup.enabled && !cleanup.destination_matches;
  $('cleanupState').className = 'state' + (paused ? ' error' : cleanup.enabled ? ' running' : '');
  $('cleanupState').textContent = paused ? 'Paused' : cleanup.enabled ? 'Scheduled' : 'Schedule off';
  $('cleanupLast').textContent = cleanup.last_run_at ? new Date(cleanup.last_run_at).toLocaleString() : 'Never';
  $('cleanupDeleted').textContent = cleanup.last_run_at ? num(cleanup.last_deleted) : '—';
  $('cleanupNext').textContent = paused ? 'Paused' : cleanup.next_run_at
    ? new Date(cleanup.next_run_at).toLocaleString() : cleanup.enabled ? 'Pending' : 'Off';
  $('cleanupError').hidden = !cleanup.last_error;
  $('cleanupError').textContent = cleanup.last_error || '';
  $('holdCount').textContent = num(cleanup.holds.length) + ' active';
  $('holdPipelines').innerHTML = workspace.jobs.map(j => '<option value="' + safe(j.job_id) + '"></option>').join('');
  $('activeHolds').innerHTML = cleanup.holds.map(hold => {
    const release = can('retention.hold') ? '<button type="button" data-release-id="' + safe(hold.id) +
      '" aria-label="Release hold ' + safe(hold.case_ref) + ' for ' + safe(holdLabel(hold)) + '">Release</button>' : '';
    return '<li><div><strong>' + safe(hold.case_ref) + '</strong> · ' + safe(holdLabel(hold)) +
      '<small>' + safe(hold.created_by) + ' · ' + safe(new Date(hold.created_at).toLocaleString()) +
      '</small></div>' + release + '</li>';
  }).join('');
}
function cleanupControls() {
  const {cleanup, cleanupPreview: preview, pending, stale, external, policy} = retention;
  if (!cleanup) return;
  const blocked = pending || stale || !can('retention.purge');
  const configured = external?.configured && cleanup.destination_matches;
  const enabled = $('cleanupEnabled').checked;
  const changed = cleanupChanged();
  $('cleanupDays').disabled = blocked;
  $('cleanupEnabled').disabled = blocked || (!cleanup.enabled && !enabled && !(configured && policy.enabled));
  $('cleanupNote').className = cleanup.enabled && !configured ? 'error' : '';
  $('cleanupNote').textContent = !external?.configured ? 'Cleanup requires a configured S3 or MinIO destination.' :
    !cleanup.destination_matches ? 'The destination changed. Disable cleanup and save before enabling it for the new destination.' :
    !policy.enabled ? 'Turn on automatic archiving to schedule cleanup. Manual cleanup is available.' :
    'When enabled, cleanup runs every ' + num(policy.interval_minutes) + ' minutes, up to ' +
      num(policy.batch_size) + ' records at a time.';
  $('cleanupControls').hidden = !can('retention.purge');
  $('cleanupForm').querySelector('button[type=submit]').disabled = blocked || !configured;
  $('cleanupSave').hidden = !changed;
  $('cleanupSave').disabled = blocked || !changed || (enabled && !(configured && policy.enabled && preview && !policyChanged()));
  $('cleanupRun').hidden = !!changed;
  $('cleanupRun').disabled = blocked || !configured || changed || policyChanged() || !preview?.batch_id || !(preview.records > 0);
  const summary = preview ? 'Eligible · ' + num(preview.eligible) + ' · Held · ' + num(preview.held) +
    ' · Next batch · ' + cleanupBatchLabel(preview) : '';
  $('cleanupPreview').textContent = stale ? 'Refresh to load the latest policy and holds.' :
    !configured ? 'Manual cleanup is unavailable.' :
    changed && !enabled && !preview ? 'Save with automatic cleanup off.' :
    !preview ? 'Preview eligible records before enabling cleanup or deleting a batch.' :
    summary + (policyChanged() ? '. Save or discard retention edits first.' : changed ? '. Save changes before deleting.' : '');

  const holdBlocked = pending || stale || !can('retention.hold');
  $('holdForm').hidden = !can('retention.hold');
  $('holdJobField').hidden = $('holdScope').value !== 'job';
  for (const field of $('holdForm').elements) {
    field.disabled = holdBlocked || (field.id === 'holdJob' && $('holdJobField').hidden);
  }
  for (const button of $('activeHolds').querySelectorAll('button')) button.disabled = holdBlocked;
}
function displayRetention(data) {
  retention.policy = data.policy;
  retention.preview = null;
  const {policy, storage} = data;
  for (const field of policyInputs()) {
    if (field.type === 'checkbox') field.checked = policy.enabled;
    else field.value = policy[field.name];
  }
  $('policyVersion').textContent = 'v' + num(policy.version);
  $('policyState').textContent = policy.enabled ? 'Automatic' : 'Manual';
  $('policyState').className = policy.enabled ? 'state running' : 'state';
  $('retentionStorage').innerHTML = [['hot', 'Live', 'db'], ['archive', 'Archive', 'archive']].map(
    ([key, label, ico]) => '<div><div class="tag">' + icon(ico) + label + '</div><strong>' +
      formatBytes(storage[key + '_bytes']) + '</strong><small>' +
      logCounts(storage[key + '_audit'], storage[key + '_runs']) + '</small></div>',
  ).join('');
  $('storageWarning').hidden = !data.warning;
  $('storageWarning').textContent = 'Combined log storage reached the warning threshold of ' + num(policy.warn_mib) + ' MiB.';
  const local = value => new Date(value).toLocaleString();
  $('policyUpdated').textContent = data.updated_at
    ? 'Policy updated ' + local(data.updated_at) + ' by ' + data.updated_by : '';
  $('lastMaintenance').textContent = data.last_run_at ? local(data.last_run_at) : 'Never';
  $('lastBatch').textContent = data.last_run_at ? logCounts(data.last_audit, data.last_runs) : '—';
  $('nextMaintenance').textContent = data.next_run_at ? local(data.next_run_at) : policy.enabled ? 'Pending' : 'Off';
  $('maintenanceError').hidden = !data.last_error;
  $('maintenanceError').textContent = data.last_error || '';
  displayExternalArchive(data.external, policy.enabled);
  displayCleanup(data.cleanup, cleanupChanged());
  $('retentionData').hidden = false;
}
function policyControls() {
  const {pending, preview, stale, external} = retention;
  const changed = policyChanged();
  const writable = can('retention.manage');
  const blocked = pending || stale || !writable;
  $('policyReload').disabled = pending;
  for (const field of policyInputs()) field.disabled = blocked;
  $('retentionControls').hidden = !writable;
  $('retentionForm').querySelector('button[type=submit]').disabled = blocked;
  $('policySave').hidden = !changed;
  $('policySave').disabled = blocked || !preview;
  $('archiveBatch').hidden = !!changed;
  $('archiveBatch').disabled = blocked || !(preview?.audit_events || preview?.runs);
  $('exportBatch').hidden = !writable || !external?.configured;
  $('exportBatch').disabled = blocked || changed || !hasPendingExport(external);
  $('externalNote').textContent = 'Exports send compressed JSON Lines (.jsonl.gz) to the configured S3 or MinIO bucket. ' +
    'Exports leave the original records in PostgreSQL. Archive cleanup is a separate step.' +
    (changed ? ' Save or discard policy edits before exporting.' : '');
  $('policyPreview').textContent = preview
    ? 'Eligible now · ' + logCounts(preview.audit_events, preview.runs)
    : changed ? 'Preview your changes before saving.' : 'Preview eligible records before archiving a batch.';
  cleanupControls();
}
async function loadRetention() {
  if (page !== 'retention' || !canVisit(page) || retention?.pending) return;
  if (retentionChanged() && !await confirmAction('Discard retention edits?',
    'Refresh replaces your drafts with the latest saved policies and holds.', 'Discard and refresh')) return;
  $('holdForm').reset();
  const state = retention = { pending: true };
  $('policyReload').disabled = true;
  $('retentionData').hidden = true;
  $('policyUpdated').textContent = '';
  policyMessage('Loading log retention…');
  try {
    const data = await request('/api/retention');
    if (retention !== state) return;
    displayRetention(data);
    policyMessage('');
  } catch (err) {
    if (retention === state) policyMessage(err.message, true);
  } finally {
    if (retention === state) {
      state.pending = false;
      policyControls();
    }
  }
}
async function runRetentionBatch(action, state, body = {version: state.policy.version}) {
  let failure;
  try {
    const result = await request('/api/retention/' + action, 'POST', body);
    if (retention !== state) return;
    if (action === 'export') {
      toast(result.objects ? 'Verified · ' + num(result.objects) + (result.objects === 1 ? ' object' : ' objects') +
        ' · ' + num(result.records) + (result.records === 1 ? ' record' : ' records') + ' · ' + formatBytes(result.bytes)
        : 'No pending records to export.');
    } else if (action === 'cleanup/run') {
      toast('Deleted from the PostgreSQL archive · ' + num(result.deleted));
    } else {
      toast('Archived · ' + logCounts(result.audit_events, result.runs));
    }
  } catch (err) {
    failure = err;
  }
  if (retention !== state) return;
  // A failed export can still update the verified totals or schedule a retry.
  try {
    const data = await request('/api/retention');
    if (retention !== state) return;
    displayRetention(data);
    const message = failure ? failure.message + (failure.status === 409 ? ' Review the refreshed policy before retrying.' : '') : '';
    policyMessage(message, !!failure);
    if (failure) toast(message, true);
  } catch (err) {
    if (retention !== state) return;
    state.stale = true;
    const message = (failure ? failure.message + ' ' : '') + 'Status refresh failed. ' + err.message + ' Refresh before retrying.';
    policyMessage(message, true);
    toast(message, true);
  }
}
async function updateRetention(action) {
  const state = retention;
  if (!state?.policy || state.pending || state.stale || !canVisit('retention') ||
      !can('retention.manage') || !$('retentionForm').reportValidity()) return;
  const draft = policyDraft();
  const preview = state.preview;
  if (action === 'save') {
    if (!preview || !policyChanged()) return;
    const schedule = draft.enabled ? 'Archiving starts at the next scheduler check and repeats every ' +
      num(draft.interval_minutes) + ' minutes.' : 'Automatic archiving will be off.';
    if (!await confirmAction('Save the retention policy?', schedule +
      (draft.enabled && state.external?.configured ? ' Automatic exports include previously archived records pending upload to S3 or MinIO.' : '') +
      (!draft.enabled && state.cleanup?.enabled ? ' This also turns off automatic archive cleanup.' : '') +
      ' Each batch moves up to ' + num(draft.batch_size) + ' records per category. Eligible now · ' +
      logCounts(preview.audit_events, preview.runs) + '.', 'Save policy')) return;
  } else if (action === 'archive') {
    if (policyChanged() || !(preview?.audit_events || preview?.runs)) return;
    if (!await confirmAction('Archive one batch now?', 'Move up to ' + num(draft.batch_size) +
      ' records per category into the PostgreSQL archive.' +
      (draft.enabled ? ' The automatic interval restarts after this batch.' : '') + ' Eligible at preview · ' +
      logCounts(preview.audit_events, preview.runs) + '.', 'Archive batch')) return;
  } else if (action === 'export') {
    if (policyChanged() || !hasPendingExport(state.external)) return;
    if (!await confirmAction('Export one batch?', 'Send a compressed batch from the PostgreSQL archive to the configured S3 or MinIO bucket. ' +
      'The original records stay in PostgreSQL. Pending · ' + logCounts(state.external.pending_audit, state.external.pending_runs) +
      '.', 'Export batch')) return;
  }
  if (retention !== state) return;
  state.pending = true;
  state.preview = null;
  policyControls();
  policyMessage({preview: 'Checking eligibility…', save: 'Saving policy…', archive: 'Archiving…', export: 'Exporting and verifying…'}[action]);
  if (action === 'export') $('exportBatch').textContent = 'Exporting…';
  try {
    if (action === 'preview') {
      state.preview = await request('/api/retention/preview', 'POST', draft);
    } else if (action === 'save') {
      const data = await request('/api/retention', 'PUT', draft);
      if (retention !== state) return;
      displayRetention(data);
      toast('Retention policy saved.');
    } else {
      await runRetentionBatch(action, state);
      return;
    }
    if (retention === state) policyMessage('');
  } catch (err) {
    if (retention !== state) return;
    state.stale = err.status === 409;
    policyMessage(err.message + (state.stale ? ' Refresh to load the current policy.' : ''), true);
  } finally {
    if (retention === state) {
      state.pending = false;
      $('exportBatch').textContent = 'Export one batch';
      policyControls();
    }
  }
}
async function updateCleanup(action, id) {
  const state = retention;
  const holdAction = action === 'holds' || action === 'holds/release';
  if (!state?.cleanup || state.pending || state.stale || !canVisit('retention') ||
      !can(holdAction ? 'retention.hold' : 'retention.purge')) return;
  const {cleanup, cleanupPreview: preview} = state;
  const body = {version: cleanup.version};
  let success;
  if (action === 'holds') {
    if (!$('holdForm').reportValidity()) return;
    body.scope = $('holdScope').value;
    body.case_ref = $('caseRef').value;
    if (body.scope === 'job') body.job_id = $('holdJob').value;
    success = 'Legal hold placed.';
  } else if (action === 'holds/release') {
    const hold = cleanup.holds.find(item => String(item.id) === id);
    if (!hold || !await confirmAction('Release legal hold?', 'Release ' + hold.case_ref + ' for ' +
      holdLabel(hold) + '? Eligible records may be permanently deleted from the PostgreSQL archive at the next cleanup. ' +
      'The S3 or MinIO copy stays in place.', 'Release hold')) return;
    body.id = hold.id;
    success = 'Legal hold released.';
  } else if (action === 'cleanup/run') {
    if ($('cleanupRun').disabled || !preview) return;
    body.batch_id = preview.batch_id;
    body.records = preview.records;
    if (!await confirmAction('Delete one PostgreSQL batch?', 'Permanently delete up to ' + cleanupBatchLabel(preview) +
      (preview.kind === 'runs' ? ' and associated worker logs' : '') + ' from the PostgreSQL archive? ' +
      'The verified S3 or MinIO copy stays in place. This cannot be undone.', 'Delete batch')) return;
  } else {
    if (!$('cleanupForm').reportValidity()) return;
    body.days = $('cleanupDays').valueAsNumber;
    if (action === 'cleanup') {
      if ($('cleanupSave').disabled) return;
      body.enabled = $('cleanupEnabled').checked;
      const details = body.enabled ? 'Automatic cleanup will permanently delete eligible records from the PostgreSQL archive after ' +
        num(body.days) + ' days. Eligible now · ' + num(preview.eligible) + '. The S3 or MinIO copy stays in place.' :
        'Automatic cleanup will be off. Manual cleanup uses the saved period of ' + num(body.days) + ' days.';
      if (!await confirmAction('Save archive cleanup?', details, 'Save cleanup')) return;
      success = 'Cleanup settings saved.';
    } else if (action !== 'cleanup/preview' || !state.external?.configured || !cleanup.destination_matches) return;
  }
  if (retention !== state) return;
  state.pending = true;
  state.cleanupPreview = null;
  policyControls();
  policyMessage('');
  if (!holdAction) {
    $('cleanupPreview').textContent = action === 'cleanup/run' ? 'Verifying the object and cleaning up the local batch…' :
      action === 'cleanup/preview' ? 'Checking eligible records and holds…' : 'Saving cleanup settings…';
  }
  try {
    if (action === 'cleanup/run') {
      await runRetentionBatch(action, state, body);
      return;
    }
    const result = await request('/api/retention/' + action, action === 'cleanup' ? 'PUT' : 'POST', body);
    if (retention !== state) return;
    if (action === 'cleanup/preview') {
      state.cleanupPreview = result;
    } else {
      if (action === 'holds') $('holdForm').reset();
      displayCleanup(result, holdAction && cleanupChanged());
      toast(success);
    }
  } catch (err) {
    if (retention !== state) return;
    state.stale = err.status === 409;
    const message = err.message + (state.stale ? ' Refresh to load the latest policy and holds.' : '');
    policyMessage(message, true);
    toast(message, true);
  } finally {
    if (retention === state) {
      state.pending = false;
      policyControls();
    }
  }
}
function logQuery() {
  return !$('logSource').hidden && $('logSource').value === 'archive' ? '?archive=true' : '';
}
async function loadRecords(background = false) {
  if (!recordPage() || !canVisit(page)) return;
  const revision = ++recordsRevision;
  if (!background) records = [];
  if (page === 'runs' && (!$('filter').value || !saved)) {
    recordsMessage = 'Save a pipeline to view its run history.';
    return recordList();
  }
  const url = page === 'runs' ? jobUrl($('filter').value, 'history')
    : page === 'workers' ? '/api/workers'
    : page === 'logs' ? '/api/logs' : '/api/workspace/versions';
  recordsMessage = 'Loading…';
  if (!background) recordList();
  try {
    const data = await request(url + logQuery());
    if (revision !== recordsRevision || !canVisit(page)) return;
    records = data;
    recordsMessage = 'No records yet.';
    if (page === 'versions' && records[0]?.version > workspaceVersion) {
      versionConflict = true;
      return render();
    }
  } catch (err) {
    if (revision !== recordsRevision) return;
    records = [];
    recordsMessage = err.message;
  }
  recordList();
}
function canStartWorker(id) {
  return saved && workspaceVersion > 0 && !dirty && !versionConflict && online &&
    workspace.jobs.some(job => job.job_id === id);
}
function recordList() {
  const query = $('search').value.trim().toLowerCase();
  const filter = $('filter').value;
  const labels = {
    versions: ['Version', 'Saved', 'User', 'Connections', 'Pipelines', 'Action'],
    workers: ['Pipeline', 'State', 'Started', 'Last heartbeat', 'Finished', 'Events', 'Batches', 'Actions'],
    runs: ['Run', 'State', 'Started', 'Last heartbeat', 'Finished', 'Events', 'Batches', 'Errors', 'DLQ'],
    logs: ['Time', 'Pipeline', 'Run', 'Event', 'Error kind', 'Level'],
  }[page];
  const time = (value) => {
    if (!value) return '—';
    const date = new Date(value);
    return '<time title="' + safe(value) + '">' + safe(date.toLocaleTimeString()) +
      '<small>' + safe(date.toLocaleDateString()) + '</small></time>';
  };
  const rows = [];
  records.forEach((r, i) => {
    if (query && !JSON.stringify(r).toLowerCase().includes(query)) return;
    const takeover = r.takeover_of == null ? '' : '<small>Took over from #' + safe(r.takeover_of) + '</small>';
    const version = r.workspace_version == null ? '' : ' · v' + num(r.workspace_version);
    let cells;
    if (page === 'versions') {
      const current = r.version === workspaceVersion;
      const disabled = dirty || versionConflict || busy.has('save');
      cells = [
        '<strong>v' + num(r.version) + '</strong>' + (r.rollback_from == null ? '' : '<small>Restored from v' + num(r.rollback_from) + '</small>'),
        time(r.created_at), safe(r.actor), num(r.connections), num(r.pipelines),
        current ? '<span class="state running">Loaded</span>' :
          '<button data-action="rollback" data-index="' + i + '" aria-label="Restore version ' + num(r.version) +
          '"' + (disabled ? ' disabled' : '') + '>Restore</button>',
      ];
    } else if (page === 'workers') {
      const on = active(r.state);
      if (filter && (filter === 'active') !== on) return;
      const state = on && r.stop_requested ? 'stopping' : r.state;
      const disabled = busy.has(r.job_id) || (on
        ? state === 'stopping' || !Number.isSafeInteger(r.run_id)
        : !canStartWorker(r.job_id));
      cells = [
        '<button class="link" data-action="workerHistory" data-index="' + i + '">' + safe(r.job_id) + '</button>' +
          (r.run_id == null ? '' : '<small>#' + safe(r.run_id) + version + '</small>') + takeover,
        '<span class="state ' + (state === 'interrupted' ? 'error' : safe(state)) + '">' + safe(state) + '</span>',
        time(r.started_at), time(r.heartbeat_at), time(r.finished_at), num(r.events_applied), num(r.batches_committed),
        '<div class="tools">' + (on ? tool('workerStop', 'Stop this run', i, disabled, 'stop')
          : tool('workerStart', 'Start pipeline', i, disabled, 'start')) + '</div>',
      ];
    } else if (page === 'runs') {
      const tone = r.state === 'interrupted' ? 'error' : safe(r.state);
      cells = [
        '#' + safe(r.run_id) + version + '<small>' + safe(r.source_engine) + ' → ' + safe(r.target_engine) + '</small>' + takeover,
        '<span class="state ' + tone + '">' + safe(r.state) + '</span>' +
          (r.error_kind ? '<small>' + safe(r.error_kind) + '</small>' : ''),
        time(r.started_at), time(r.heartbeat_at), time(r.finished_at),
        num(r.events_applied), num(r.batches_committed), num(r.batch_errors), num(r.dlq_records),
      ];
    } else {
      const rawLevel = r.level.toLowerCase();
      const level = rawLevel === 'warn' ? 'warning' : rawLevel;
      if (filter && level !== filter) return;
      const tone = level === 'error' ? 'error' : level === 'warning' ? 'starting' : '';
      cells = [
        time(r.timestamp), safe(r.job_id), r.run_id == null ? '—' : '#' + safe(r.run_id) + version,
        safe(r.event) + takeover, safe(r.error_kind || '—'), '<span class="state ' + tone + '">' + safe(level) + '</span>',
      ];
    }
    rows.push('<tr>' + cells.map((cell, k) => '<td data-label="' + labels[k] + '">' + cell + '</td>').join('') + '</tr>');
  });
  $('count').textContent = rows.length;
  $('rows').innerHTML = rows.length
    ? '<table class="audit-table"><thead><tr><th>' + labels.join('</th><th>') +
      '</th></tr></thead><tbody>' + rows.join('') + '</tbody></table>'
    : '<div class="empty">' + safe(records.length ? 'No matching records.' : recordsMessage) + '</div>';
}
async function loadAudit() {
  if (!canAudit() || page !== 'audit') return;
  const revision = ++auditRevision;
  auditEvents = [];
  auditMessage = 'Loading audit log…';
  list();
  try {
    const events = await request('/api/audit' + logQuery());
    if (revision !== auditRevision || !canAudit()) return;
    auditEvents = events;
    const actions = Array.from(new Set(events.map(e => e.action))).sort();
    $('auditAction').innerHTML = options([['', 'All actions'], ...actions.map(a => [a, a])], $('auditAction').value);
    auditMessage = 'No requests recorded yet.';
  } catch (err) {
    if (revision !== auditRevision) return;
    auditMessage = err.message;
  }
  list();
}
function auditList() {
  const query = $('search').value.trim().toLowerCase();
  const outcome = $('filter').value;
  const action = $('auditAction').value;
  const rows = [];
  auditEvents.forEach((e, i) => {
    if (action && action !== e.action) return;
    if (outcome && outcome !== e.outcome) return;
    if (query && !JSON.stringify(e).toLowerCase().includes(query)) return;
    const when = new Date(e.timestamp_ms);
    const actor = e.actor ?? e.target.attempted_user ?? 'Unauthenticated';
    const role = e.actor ? [e.provider, e.role].join(' · ') : 'Unverified';
    const target = e.changes.length ? e.changes.map(c => c.operation + ' ' + c.resource + ' ' + c.id).join(', ') :
      Object.values(e.target).join(' · ') || e.route;
    const tone = { success: 'running', denied: 'error', failed: 'starting' }[e.outcome];
    rows.push(`<tr>
      <td title="${safe(e.timestamp)}">${safe(when.toLocaleTimeString())}<small>${safe(when.toLocaleDateString())}</small></td>
      <td data-label="User">${safe(actor)}<small>${safe(role)}</small></td>
      <td data-label="Action"><button class="link" data-action="auditDetails" data-index="${i}">${safe(e.action)}</button>
        <small>${safe(e.method)} ${safe(e.route)}</small></td>
      <td data-label="Target">${safe(target.slice(0, 90))}${target.length > 90 ? '…' : ''}</td>
      <td data-label="Permission">${e.authorization.map(a => safe(a.permission)).join('<br>') || '—'}</td>
      <td data-label="Outcome"><span class="state ${tone}">${safe(e.outcome)} · ${safe(e.status)}</span></td>
    </tr>`);
  });
  $('count').textContent = rows.length;
  $('rows').innerHTML = rows.length
    ? '<table class="audit-table"><thead><tr><th>Time</th><th>User</th><th>Action</th><th>Target</th><th>Permission</th><th>Outcome</th></tr></thead><tbody>' +
      rows.join('') + '</tbody></table>'
    : '<div class="empty">' + safe(auditEvents.length ? 'No matching requests.' : auditMessage) + '</div>';
}
function auditDetails(i) {
  const e = auditEvents[i];
  if (!e || !canAudit()) return;
  const checks = e.authorization.map(a =>
    '<p><strong>' + safe(a.permission) + '</strong> · ' + (a.granted ? 'Granted' : 'Denied') + '</p>' +
    a.groups.map(g => '<p>' + safe(g) + '</p>').join('')).join('');
  const changes = e.changes.map(c => '<p><strong>' + safe(c.id) + '</strong> · ' +
    safe(c.resource + ' ' + c.operation) + '</p><p>' + safe(c.fields.join(', ')) + '</p>').join('');
  const target = Object.entries({...e.target, ...e.resources}).map(([k, v]) =>
    '<p><strong>' + safe(k.replaceAll('_', ' ')) + '</strong> · ' + safe(Array.isArray(v) ? v.join(', ') : v) + '</p>').join('');
  openEditor(e.action, 'audit', i, '<div class="audit-details"><p>' + safe(e.timestamp) + '</p><p>' +
    safe(e.method + ' ' + e.route + ' · ' + e.status + ' ' + e.outcome) + '</p><h3>Identity</h3><p>' +
    safe(e.actor ? [e.actor, e.provider, e.role].join(' · ') : 'No verified session') + '</p>' +
    (target ? '<h3>Target</h3>' + target : '') + (checks ? '<h3>Permission checks</h3>' + checks : '') +
    (changes ? '<h3>Saved changes</h3>' + changes : '') + '</div>', false, false);
}
function list() {
  if (recordPage()) return recordList();
  if (page === 'audit') return auditList();
  const query = $('search').value.trim().toLowerCase(),
    filter = $('filter').value;
  const dbs = workspace.databases,
    ids = Object.keys(dbs),
    metrics = page === 'metrics';
  const head =
    page === 'dbs'
      ? ['Connection', 'Engine', 'Used by', 'Actions']
      : metrics
        ? ['Pipeline', 'Status', 'Events', 'Batches', 'Last batch', 'Errors', 'DLQ']
        : ['Pipeline', 'Source', 'Target', 'Status', 'Events', 'Actions'];
  const rows = [];
  const engine = (id) => `<span class="engine">${badge(dbs[id]?.engine)}${safe(id)}</span>`;
  const link = (action, id, i) =>
    `<button class="link" data-action="${action}" data-index="${i}">${safe(id)}</button>`;
  if (page === 'dbs') {
    ids.forEach((id, i) => {
      const eng = dbs[id].engine;
      if ((filter && eng !== filter) || !(id + ' ' + engines[eng]?.[0]).toLowerCase().includes(query)) return;
      const count = workspace.jobs.filter((j) => [j.source_db_id, j.target_db_id].includes(id)).length;
      rows.push([
        canEdit() ? link('db', id, i) : safe(id),
        '<span class="engine">' + badge(eng) + safe(engines[eng]?.[0]) + '</span>',
        count + ' pipeline' + (count === 1 ? '' : 's'),
        '<div class="tools">' + tool('db', 'Edit connection', i, false, 'edit') + '</div>',
      ]);
    });
  } else {
    workspace.jobs.forEach((job, i) => {
      const id = job.job_id,
        st = status(id),
        on = active(st.state);
      if (
        (filter && st.state !== filter) ||
        ![id, job.source_db_id, job.target_db_id].join(' ').toLowerCase().includes(query)
      )
        return;
      const state = `<span class="state ${safe(st.state)}" title="${safe(st.last_error)}">${safe(st.state)}</span>`;
      const name = link('details', id, i);
      const tools =
        tool(
          on ? 'stop' : 'start',
          st.external ? 'Managed by another worker' : on ? 'Stop pipeline' : 'Start pipeline',
          i,
          st.external || busy.has(id) || st.state === 'stopping' || (!on && (dirty || !saved || !online || versionConflict)),
        ) +
        tool('details', 'Inspect pipeline and checkpoint', i, dirty || !saved, 'clock') +
        tool('edit', 'Edit pipeline', i, on);
      rows.push(
        metrics
          ? [
              name,
              state,
              num(st.events_applied),
              num(st.batches_committed),
              st.last_batch_ms == null ? '—' : st.last_batch_ms.toFixed(1) + ' ms',
              num(st.batch_errors),
              num(st.dlq_records),
            ]
          : [
              name,
              engine(job.source_db_id),
              engine(job.target_db_id),
              state,
              num(st.events_applied),
              '<div class="tools">' + tools + '</div>',
            ],
      );
    });
  }
  $('count').textContent = rows.length;
  const focused = document.activeElement,
    restore = $('rows').contains(focused);
  $('rows').innerHTML = rows.length
    ? '<table><thead><tr>' +
      head.map((h) => '<th>' + h + '</th>').join('') +
      '</tr></thead><tbody>' +
      rows
        .map(
          (cells) =>
            '<tr>' +
            cells
              .map(
                (v, i) =>
                  '<td' +
                  (i && head[i] !== 'Actions' ? ' data-label="' + head[i] + '"' : '') +
                  '>' +
                  v +
                  '</td>',
              )
              .join('') +
            '</tr>',
        )
        .join('') +
      '</tbody></table>'
    : '<div class="empty">' +
      (query || filter
        ? 'No results match these filters.'
        : page === 'dbs'
          ? 'No connections yet.'
          : 'No pipelines yet.') +
      '</div>';
  if (restore)
    Array.from($('rows').querySelectorAll('button'))
      .find((b) => b.dataset.index === focused.dataset.index && b.dataset.action === focused.dataset.action)
      ?.focus({ preventScroll: true });
}
const dbFields = {
  postgres: 'host port database username password',
  oracle: 'host port service_name username password',
  mssql: 'host port database username password',
  mongodb: 'uri database',
  couchbase: 'hosts connection_string bucket username password',
  s3: 's3_bucket s3_prefix s3_region s3_endpoint access_key_id secret_access_key',
  iceberg:
    'polaris_catalog_uri polaris_warehouse polaris_client_id polaris_client_secret s3_bucket s3_prefix s3_region s3_endpoint access_key_id secret_access_key',
  kafka: 'hosts kafka_topic username password',
};
const labels = {
  uri: 'MongoDB URI',
  connection_string: 'Connection string',
  username: 'Username',
  hosts: 'Hosts (comma separated)',
  kafka_topic: 'Topic',
  partitions: 'Partitions (comma-separated, default 0)',
  partition_workers: 'Worker count (optional)',
  partition_index: 'Worker index (starts at 0)',
  s3_bucket: 'S3 bucket',
  s3_prefix: 'Key prefix',
  s3_region: 'Region',
  s3_endpoint: 'Endpoint',
  access_key_id: 'Access key',
  secret_access_key: 'Secret key',
  polaris_catalog_uri: 'Catalog URI',
  polaris_warehouse: 'Warehouse',
  polaris_client_id: 'Client ID',
  polaris_client_secret: 'Client secret',
  service_name: 'Service name',
  slot_name: 'Replication slot',
  publication_name: 'Publication',
  capture_instances: 'Capture instances',
  scope: 'Scope',
};
function field(label, name, value = '', type = 'text', extra = '') {
  const input = Array.isArray(type)
    ? `<select name="${name}" ${extra}>${options(type, value)}</select>`
    : `<input name="${name}" type="${type}" value="${safe(value)}" ${extra}>`;
  return `<label>${label}${input}</label>`;
}
function check(label, name, value) {
  return `<label class="check"><input name="${name}" type="checkbox" ${value ? 'checked' : ''}>${label}</label>`;
}
function openEditor(title, kind, i, content, submit, remove) {
  dialogState = { kind, i };
  $('drawer').classList.toggle('job-editor', kind === 'job');
  $('drawerTitle').textContent = title;
  $('formError').textContent = '';
  $('fields').innerHTML = content;
  $('buttons').innerHTML =
    (remove ? '<button type="button" class="danger" data-action="remove">Delete</button>' : '') +
    '<div class="grow"></div><button type="button" data-action="cancel">' +
    (submit ? 'Cancel' : 'Close') +
    '</button>' +
    (submit ? '<button class="primary">' + submit + '</button>' : '');
  $('drawer').showModal();
  $('fields').scrollTop = 0;
}
function idField(id) {
  return field(
    'Identifier',
    'identifier',
    id,
    'text',
    id
      ? 'readonly'
      : 'required pattern="[A-Za-z0-9_][A-Za-z0-9_.\\-]*" title="Use letters, numbers, underscores, periods or hyphens"',
  );
}
function dbInputs(db) {
  const defaults = { postgres: 5432, mssql: 1433, oracle: 1521 };
  return (
    dbFields[db.engine]
      .split(' ')
      .map((k) => {
        const secret = [
          'password',
          'access_key_id',
          'secret_access_key',
          'polaris_client_secret',
          'uri',
        ].includes(k);
        let v = db[k] ?? (k === 'port' ? defaults[db.engine] : k === 's3_region' ? 'us-east-1' : '');
        if (k === 'hosts') v = db.hosts?.join(', ') || db.host || '';
        const label =
          k === 'hosts' && db.engine === 'kafka'
            ? 'Brokers (comma separated)'
            : labels[k] || k[0].toUpperCase() + k.slice(1);
        return field(
          label,
          k,
          v,
          k === 'port' ? 'number' : secret ? 'password' : 'text',
          k === 'port' ? 'min="1" max="65535"' : secret ? 'autocomplete="new-password"' : '',
        );
      })
      .join('') +
    (['s3', 'iceberg'].includes(db.engine)
      ? check('Path-style access', 's3_path_style', db.s3_path_style ?? true)
      : '')
  );
}
function openDb(i) {
  const id = Object.keys(workspace.databases)[i],
    db = workspace.databases[id] || { engine: 'postgres' };
  openEditor(
    id ? 'Edit connection' : 'New connection',
    'db',
    i,
    '<div class="fieldset">' +
      idField(id) +
      field(
        'Engine',
        'engine',
        db.engine,
        Object.entries(engines).map(([id, [name]]) => [id, name]),
      ) +
      '</div>' +
      '<h3>Connection settings</h3><div class="fieldset" id="dbInputs">' +
      dbInputs(db) +
      '</div>' +
      '<h3>Credentials</h3><p>Existing secrets are masked. Leave them unchanged to keep the stored values.</p>',
    'Apply changes',
    !!id,
  );
  $('editor').elements.engine.onchange = (e) => {
    $('dbInputs').innerHTML = dbInputs(e.target.value === db.engine ? db : { engine: e.target.value });
  };
}
/* mapping */
/* synthetic */
function mappingFilters(mappings, key) {
  const names = mappings.map((m) => (key === 'schemas' ? m.source_namespace : m.source_name));
  return names.some((name) => !name || name.includes('*')) ? [] : [...new Set(names)];
}
function sourceFields(engine, options = {}, mappings = []) {
  if (engine === 'oracle' || engine === 'mongodb') {
    const savedFilters = engine === 'oracle' ? ['schemas', 'tables'] : ['collections'];
    const linked =
      (!mappings.length && savedFilters.every((key) => !options[key]?.length)) ||
      savedFilters.every((key) => {
        const values = mappingFilters(mappings, key);
        return (
          (options[key] || []).length === values.length &&
          values.every((name) => options[key]?.includes(name))
        );
      });
    return (
      '<h3>Source filters</h3>' +
      check(
        'Use mapped ' + (engine === 'oracle' ? 'schemas and tables' : 'collections'),
        'linked_filters',
        linked,
      ) +
      '<div class="fieldset custom-filters">' +
      savedFilters
        .map((key) => field(key[0].toUpperCase() + key.slice(1), 'opt_' + key, options[key]?.join(', ')))
        .join('') +
      '</div>'
    );
  }
  const fields = {
    postgres: ['slot_name', 'publication_name'],
    mssql: ['capture_instances'],
    kafka: ['partitions', 'partition_workers', 'partition_index'],
    couchbase: ['scope', 'collections'],
    iceberg: ['schemas', 'tables'],
  };
  const keys = fields[engine] || [];
  return keys.length
    ? '<h3>Source options</h3><div class="fieldset">' +
        keys
          .map((k) =>
            field(
              labels[k] || k[0].toUpperCase() + k.slice(1),
              'opt_' + k,
              Array.isArray(options[k]) ? options[k].join(', ') : options[k],
            ),
          )
          .join('') +
        '</div>'
    : '';
}
function openJob(i) {
  const ids = Object.keys(workspace.databases);
  if (!ids.length) {
    toast('Create a connection first.');
    openDb(-1);
    return;
  }
  const job = workspace.jobs[i] || {
    source_db_id: ids[0],
    target_db_id: ids[1] || ids[0],
    enabled: true,
    mappings: [{}],
  };
  const cfg = job.engine || {},
    choices = ids.map((id) => [id, id]);
  const source = workspace.databases[job.source_db_id]?.engine;
  openEditor(
    job.job_id ? 'Edit pipeline' : 'New pipeline',
    'job',
    i,
    '<div class="fieldset">' +
      idField(job.job_id) +
      check('Enable for automatic start', 'enabled', job.enabled) +
      field('Source', 'source', job.source_db_id, choices) +
      field('Target', 'target', job.target_db_id, choices) +
      '</div>' +
      '<div id="sourceFields">' +
      sourceFields(source, job.source_options, job.job_id ? job.mappings : []) +
      '</div>' +
      '<h3>Replication settings</h3><div class="fieldset">' +
      field('Batch size', 'size', cfg.batch_size ?? 500, 'number', 'required min="1"') +
      field('Maximum batch bytes', 'maxBytes', cfg.max_batch_bytes ?? 8388608, 'number', 'required min="1"') +
      check('Commit receipts with data (PostgreSQL CDC to MongoDB, SQL Server or Oracle)', 'targetReceipts', cfg.target_receipts) +
      check('Block automatic retries after ambiguous CDC writes (managed worker)', 'deliveryGuard', cfg.delivery_guard) +
      check('Verify both catalogs before each CDC batch (fixed relational tables)', 'catalogGuard', cfg.catalog_guard) +
      check('Fence stale workers (PostgreSQL epoch or guarded manual takeover)', 'targetFence', cfg.target_fencing) +
      check('Keep source transactions together', 'preserveTx', cfg.preserve_transactions) +
      '<div id="txNote">' +
      field('Transaction spill limit (bytes, 0 disables)', 'txLimit', cfg.transaction_spool_bytes ?? 0, 'number', 'min="0" max="9007199254740991"') +
      check('Verify target transaction receipts', 'txReceipts', cfg.transaction_receipts) +
      '<p>Each commit stays together. Preinstall the receipt tables on the target before enabling verification. Spill and receipt checks require fixed target columns.</p></div>' +
      field('Batch timeout (ms)', 'timeout', cfg.batch_timeout_ms ?? 250, 'number', 'required min="1"') +
      field('Events per second (0 unlimited)', 'maxRate', cfg.max_events_per_second ?? 0, 'number', 'required min="0" max="4294967295"') +
      field('Start mode', 'mode', cfg.snapshot_mode || 'cdc_only', [
        ['cdc_only', 'CDC only'],
        ['initial_and_cdc', 'Initial copy + CDC'],
        ['initial_only', 'Initial copy only'],
      ]) +
      '<div id="copyOptions" class="wide">' +
      field('Rows per resumable part (0 streams directly)', 'copyRows', cfg.snapshot_chunk_rows ?? 0, 'number', 'min="0" max="1000000"') +
      field('Parallel writers', 'copyWorkers', cfg.snapshot_parallelism ?? 1, 'number', 'required min="1" max="16"') +
      field('Staging limit (bytes)', 'copyBytes', cfg.snapshot_max_bytes ?? 8589934592, 'number', 'required min="1" max="9007199254740991"') +
      '<p>Resumable copy needs snapshot tables and a dedicated encryption key. Use independent keys and fixed target columns.</p></div>' +
      field(
        'Checkpoint path',
        'path',
        job.checkpoint_path,
        'text',
        'placeholder="Generated from identifier"',
      ) +
      check('Enable dead letter queue', 'dlq', cfg.dlq?.enabled) +
      field('Encrypted DLQ directory', 'dlq_path', cfg.dlq?.path) +
      '<p>Enable the dead letter queue only after setting DEFNEX_DLQ_KEY on the worker.</p>' +
      '</div><div class="bar"><h3>Mappings</h3><div class="grow"></div><button type="button" data-action="addMap">+ Add mapping</button></div>' +
      '<p>Select a table to match columns by name. Edit targets, keys and masking below.</p>' +
      savedLineage(workspace.jobs, job.job_id) +
      '<div id="mappings">' +
      job.mappings.map(mappingFields).join('') +
      '</div>',
    'Apply changes',
    !!job.job_id,
  );
  initCatalogPicker();
  dialogState.maps = new WeakMap();
  dialogState.catalog = new Map();
  Array.from($('mappings').children).forEach((el, k) => initMapping(el, job.mappings[k]));
  const reloadMappings = (side) => {
    for (const el of $('mappings').children) dialogState.maps.get(el).reload(side);
  };
  const fields = $('editor').elements;
  function modes() {
    const eng = workspace.databases[fields.source.value]?.engine;
    const dst = workspace.databases[fields.target.value]?.engine;
    fields.deliveryGuard.disabled = fields.mode.value !== 'cdc_only';
    fields.catalogGuard.disabled = fields.deliveryGuard.disabled || ![eng, dst].every(x => ['postgres', 'mssql', 'oracle'].includes(x));
    fields.targetReceipts.disabled = fields.mode.value !== 'cdc_only' || eng !== 'postgres' || !['mongodb','mssql','oracle'].includes(dst);
    const native = !fields.targetReceipts.disabled && fields.targetReceipts.checked;
    fields.deliveryGuard.disabled ||= native;
    fields.targetFence.disabled = !native && dst !== 'postgres' && (fields.deliveryGuard.disabled || !fields.deliveryGuard.checked);
    if (native) fields.targetFence.checked = true;
    if (fields.targetFence.disabled) fields.targetFence.checked = false;
    const pgPair = eng === 'postgres' && dst === 'postgres';
    $('copyOptions').hidden = dst !== 'postgres' || !['postgres', 'mssql', 'oracle', 'mongodb', 'couchbase', 'kafka'].includes(eng) || fields.mode.value === 'cdc_only';
    const serialCopy = ['kafka', 'couchbase'].includes(eng);
    fields.copyWorkers.max = serialCopy ? 1 : 16;
    if (serialCopy) fields.copyWorkers.value = 1;
    fields.copyRows.disabled = $('copyOptions').hidden;
    fields.copyWorkers.disabled = fields.copyBytes.disabled = $('copyOptions').hidden || !Number(fields.copyRows.value);
    fields.preserveTx.disabled = ![eng, dst].every(x => ['postgres', 'mssql', 'oracle'].includes(x));
    if (fields.preserveTx.disabled) fields.preserveTx.checked = false;
    const atomic = pgPair && fields.preserveTx.checked;
    $('txNote').hidden = !atomic;
    fields.txLimit.disabled = fields.txReceipts.disabled = !atomic;
    for (const opt of fields.mode.options)
      opt.disabled =
        opt.value !== 'cdc_only' &&
        !['postgres', 'mongodb', 'oracle', 'mssql', 'couchbase', 'kafka', 's3', 'iceberg'].includes(eng);
  }
  fields.source.onchange = () => {
    const eng = workspace.databases[fields.source.value].engine;
    $('sourceFields').innerHTML = sourceFields(
      eng,
      eng === source ? job.source_options : {},
      eng === source && job.job_id ? job.mappings : [],
    );
    modes();
    if (fields.mode.selectedOptions[0]?.disabled) fields.mode.value = 'cdc_only';
    reloadMappings('source');
  };
  fields.deliveryGuard.onchange = modes;
  fields.targetReceipts.onchange = modes;
  fields.preserveTx.onchange = modes;
  fields.mode.onchange = modes;
  fields.copyRows.oninput = modes;
  fields.target.onchange = () => { modes(); reloadMappings('target'); };
  modes();
}
function applyEdit(event) {
  event.preventDefault();
  if (dialogState.kind === 'synthetic') return generateSynthetic();
  const { kind, i } = dialogState,
    f = $('editor').elements;
  const id = f.identifier.value.trim();
  try {
    if (!id) throw Error('Enter an identifier.');
    if (kind === 'db') {
      if (i < 0 && Object.hasOwn(workspace.databases, id)) throw Error('Connection already exists.');
      const engine = f.engine.value,
        old = workspace.databases[id];
      const db = old?.engine === engine ? { ...old } : { engine };
      for (const k of dbFields[engine].split(' ')) {
        const v = f[k].value;
        db[k] = k === 'hosts' ? csv(v) : k === 'port' ? (v ? Number(v) : null) : v || null;
      }
      if (f.s3_path_style) db.s3_path_style = f.s3_path_style.checked;
      Object.defineProperty(workspace.databases, id, {
        value: db,
        enumerable: true,
        configurable: true,
        writable: true,
      });
    } else {
      if (i < 0 && workspace.jobs.some((j) => j.job_id === id)) throw Error('Pipeline already exists.');
      const old = workspace.jobs[i] || {};
      const path = f.path.value.trim() || 'checkpoints/' + id + '.json';
      if (workspace.jobs.some((j, k) => k !== i && j.checkpoint_path === path))
        throw Error('Choose a separate checkpoint path for each pipeline.');
      const source_options =
        workspace.databases[old.source_db_id]?.engine === workspace.databases[f.source.value].engine
          ? { ...old.source_options }
          : {};
      const mappings = Array.from($('mappings').children, readMapping);
      if (f.linked_filters?.checked) {
        const filters = dbEngine('source') === 'oracle' ? ['schemas', 'tables'] : ['collections'];
        for (const key of filters) source_options[key] = mappingFilters(mappings, key);
      }
      for (const el of $('sourceFields').querySelectorAll('input[name^=opt_]')) {
        if (f.linked_filters?.checked) continue;
        const key = el.name.slice(4);
        if (key === 'partitions') {
          const ids = el.value.trim() ? el.value.split(',').map((v) => v.trim()) : [];
          if (ids.some((id) => !/^\d+$/.test(id) || Number(id) > 2147483647))
            throw Error('Enter non-negative partition numbers separated by commas.');
          source_options.partitions = ids.map(Number);
          if (new Set(source_options.partitions).size !== ids.length)
            throw Error('Enter each partition only once.');
          continue;
        }
        if (key === 'partition_workers' || key === 'partition_index') {
          if (!el.value.trim()) delete source_options[key];
          else {
            if (!/^\d+$/.test(el.value.trim())) throw Error('Enter whole numbers for Kafka workers.');
            source_options[key] = Number(el.value);
          }
          continue;
        }
        source_options[key] = ['tables', 'schemas', 'capture_instances', 'collections'].includes(key)
          ? csv(el.value)
          : el.value.trim() || null;
      }
      if (source_options.partition_workers != null || source_options.partition_index != null) {
        const {partition_workers:n,partition_index:i,partitions:ids} = source_options;
        if (!(n > 0 && n <= ids.length && i >= 0 && i < n))
          throw Error('Enter the partition list, worker count and a zero-based index smaller than that count.');
      }
      const targetReceipts = !f.targetReceipts.disabled && f.targetReceipts.checked;
      if (targetReceipts && (!f.targetFence.checked || (!f.preserveTx.checked && Number(f.size.value) !== 1))) {
        throw Error('Target receipts require fencing and batch size 1 or preserved transactions.');
      }
      const deliveryGuard = !f.deliveryGuard.disabled && f.deliveryGuard.checked;
      const catalogGuard = !f.catalogGuard.disabled && f.catalogGuard.checked;
      if (deliveryGuard && (f.dlq.checked || (!f.txReceipts.disabled && (f.txReceipts.checked || Number(f.txLimit.value))))) {
        throw Error('Disable DLQ, transaction receipts and spooling to guard uncertain deliveries.');
      }
      if (f.targetFence.checked && f.dlq.checked) {
        throw Error('Disable the dead letter queue to fence stale workers.');
      }
      if (f.preserveTx.checked && f.dlq.checked) {
        throw Error('Disable the dead letter queue to keep transactions together.');
      }
      const job = {
        ...old,
        job_id: id,
        enabled: f.enabled.checked,
        source_db_id: f.source.value,
        target_db_id: f.target.value,
        checkpoint_path: path,
        source_options,
        target_options: f.targetFence.checked || catalogGuard || deliveryGuard
          ? { ...old.target_options, auto_create_target: false }
          : old.target_options || { auto_create_target: true, ordered_writes: true },
        engine: {
          ...old.engine,
          batch_size: Number(f.size.value),
          max_batch_bytes: Number(f.maxBytes.value),
          target_receipts: targetReceipts,
          delivery_guard: deliveryGuard,
          catalog_guard: catalogGuard,
          target_fencing: f.targetFence.checked,
          preserve_transactions: f.preserveTx.checked,
          transaction_spool_bytes: !f.txLimit.disabled ? Number(f.txLimit.value) : 0,
          transaction_receipts: !f.txReceipts.disabled && f.txReceipts.checked,
          batch_timeout_ms: Number(f.timeout.value),
          snapshot_mode: f.mode.value,
          max_events_per_second: Number(f.maxRate.value),
          snapshot_chunk_rows: f.copyRows.disabled ? 0 : Number(f.copyRows.value),
          snapshot_parallelism: f.copyWorkers.disabled ? 1 : Number(f.copyWorkers.value),
          snapshot_max_bytes: Number(f.copyBytes.value) || 8589934592,
          dlq: { enabled: f.dlq.checked, path: f.dlq_path.value || null },
        },
        mappings,
      };
      if (i < 0) workspace.jobs.push(job);
      else workspace.jobs[i] = job;
    }
    changed();
  } catch (err) {
    $('formError').textContent = err.message;
  }
}
function changed() {
  dirty = true;
  $('drawer').close();
  $('search').value = '';
  $('filter').value = '';
  render();
}
function confirmAction(title, text, action) {
  $('question').textContent = title;
  $('reason').textContent = text;
  $('yes').textContent = action;
  $('confirm').returnValue = '';
  $('confirm').showModal();
  return new Promise((resolve) => {
    $('confirm').onclose = () => resolve($('confirm').returnValue === 'yes');
  });
}
async function removeItem() {
  const { kind, i } = dialogState;
  const id = kind === 'db' ? Object.keys(workspace.databases)[i] : workspace.jobs[i].job_id;
  if (kind === 'db' && workspace.jobs.some((j) => [j.source_db_id, j.target_db_id].includes(id))) {
    $('formError').textContent = 'This connection is used by a pipeline. Update its mappings first.';
    return;
  }
  if (
    !(await confirmAction(
      'Delete ' + id + '?',
      'This removes the configuration when you save. Existing checkpoints are retained.',
      'Delete',
    ))
  )
    return;
  if (kind === 'db') delete workspace.databases[id];
  else workspace.jobs.splice(i, 1);
  changed();
}
async function details(i) {
  const j = workspace.jobs[i],
    s = status(j.job_id);
  openEditor(
    j.job_id,
    'details',
    i,
    `<span class="state ${safe(s.state)}">${safe(s.state)}</span>${s.last_error ? '<div class="alert">' + safe(s.last_error) + '</div>' : ''}
    ${s.external ? '<p>Another worker owns this pipeline. See Workers for details.</p>' : ''}
    <h3>${safe(j.source_db_id)} → ${safe(j.target_db_id)}</h3>
    <p>${num(s.events_applied)} events · ${num(s.batches_committed)} batches · ${num(s.dlq_records)} DLQ records</p>
    ${canVisit('runs') ? '<button type="button" data-action="runHistory">' + icon('clock') + 'Run history</button>' : ''}
    <h3>Mappings</h3>${j.mappings.map((m) => '<p>' + safe([m.source_namespace, m.source_name].filter(Boolean).join('.')) + ' → ' + safe([m.target_namespace, m.target_name].filter(Boolean).join('.')) + '</p>').join('') || '<p>No explicit mappings</p>'}
    <div class="bar" ${can('checkpoint.read') || can('checkpoint.reset') ? '' : 'hidden'}><h3>Checkpoint</h3><div class="grow"></div><button class="danger" type="button" data-action="reset" ${can('checkpoint.reset') ? '' : 'hidden'} disabled>Reset checkpoint</button></div>
    <pre id="checkpoint">Reading checkpoint…</pre>`,
    false,
    false,
  );
  const box = $('checkpoint');
  if (!can('checkpoint.read')) {
    box.hidden = true;
    $('fields').querySelector('[data-action=reset]').disabled = dirty || !saved || versionConflict || active(s.state);
    return;
  }
  if (dirty || !saved) {
    box.textContent = 'Save changes before inspecting the checkpoint.';
    return;
  }
  try {
    const data = await request(jobUrl(j.job_id, 'checkpoint'));
    if (!box.isConnected) return;
    box.textContent = data.found
      ? JSON.stringify(data.checkpoint, null, 2)
      : 'No checkpoint yet.' + (data.path ? '\n' + data.path : '');
    $('fields').querySelector('[data-action=reset]').disabled =
      !data.found || versionConflict || active(s.state) || data.checkpoint?.pipeline_id !== j.job_id;
  } catch (err) {
    box.textContent = err.message;
  }
}
const jobUrl = (id, operation) => '/api/jobs/' + encodeURIComponent(id) + '/' + operation;
// Derive rates only from adjacent measurements. A counter reset begins a new run.
let measuredAt = 0;
const historySamples = [];
function sample(next) {
  const now = Date.now(),
    elapsed = (now - measuredAt) / 1000;
  if (measuredAt && elapsed >= 1 && elapsed < 12) {
    let delta = 0;
    for (const [id, job] of next) {
      const previous = statuses.get(id);
      if (previous) delta += Math.max(0, job.events_applied - previous.events_applied);
    }
    historySamples.push({ time: now, rate: delta / elapsed });
    if (historySamples.length > 60) historySamples.shift();
  } else if (elapsed >= 12) historySamples.length = 0;
  measuredAt = now;
}
function drawChart() {
  const data = historySamples;
  $('rate').textContent = data.length
    ? data.at(-1).rate.toLocaleString('en-US', { maximumFractionDigits: 1 }) + ' events/s'
    : '';
  if (data.length < 2) {
    $('chart').textContent = paused
      ? 'Resume updates to collect samples.'
      : 'Collecting samples from the workspace…';
    return;
  }
  const max = Math.max(...data.map((p) => p.rate)),
    span = data.at(-1).time - data[0].time;
  const path = data
    .map(({ time, rate }) =>
      [((time - data[0].time) / span) * 900, 126 - (rate / Math.max(1, max)) * 118].join(','),
    )
    .join(' ');
  const stamp = (t) => new Date(t).toLocaleTimeString();
  $('chart').innerHTML =
    `<svg viewBox="0 0 900 130" preserveAspectRatio="none" role="img" aria-label="Events applied per second across pipelines">
    <polygon fill="var(--mint)" points="0,130 ${path} 900,130"/>
    <polyline fill="none" stroke="var(--teal)" stroke-width="2" vector-effect="non-scaling-stroke" points="${path}"/></svg>
    <p><span>${stamp(data[0].time)}</span><span>Peak ${max.toFixed(1)} events/s</span><span>${stamp(data.at(-1).time)}</span></p>`;
}
async function run(id, action, runId) {
  if (busy.has(id)) return;
  const remote = runId != null;
  if (
    action === 'stop' &&
    !(await confirmAction(
      'Stop ' + id + (remote ? ' run #' + runId : '') + '?',
      remote ? 'Only this run will receive the stop request. An orchestrator may restart the worker.'
        : 'The worker will finish shutting down before it can restart.',
      'Stop',
    ))
  )
    return;
  busy.add(id);
  list();
  try {
    await request(jobUrl(id, action), 'POST', remote ? {run_id: runId} : undefined);
    toast(action === 'stop' ? 'Stop requested.' : 'Start requested.');
    await refreshStatus();
  } finally {
    busy.delete(id);
    if (page === 'workers') await loadRecords(true);
    else list();
  }
}
async function refreshStatus() {
  if (loading || !workspace || $('app').hidden) return;
  loading = true;
  try {
    const data = await request('/api/status');
    const next = new Map(data.jobs.map((s) => [s.job_id, s]));
    sample(next);
    statuses = next;
    $('update').textContent = (data.metadata === 'postgres' ? 'PostgreSQL · ' : '') + 'Last updated ' + new Date().toLocaleTimeString();
    if (!online) {
      online = true;
      render();
    } else liveView();
    if (page === 'metrics' && !paused) await loadOutput();
    if (page === 'workers' && !busy.size) await loadRecords(true);
  } catch (err) {
    online = false;
    render();
    $('update').textContent = 'Unable to refresh status';
  } finally {
    loading = false;
    pollLabel();
  }
}
function pollLabel() {
  $('poll').className = 'plain ' + (paused || !online ? '' : 'live');
  $('poll').innerHTML = '<span class="dot"></span>' + (paused ? 'Paused' : online ? 'Live · 4s' : 'Offline');
  $('poll').title = paused ? 'Resume live updates' : 'Pause live updates';
}
function replaceWorkspace(data) {
  workspace = data.workspace;
  workspaceVersion = data.version ?? null;
  saved = data.saved !== false;
  savedConnections = new WeakSet(saved ? Object.values(workspace.databases) : []);
  dirty = false;
  versionConflict = false;
  measuredAt = 0;
  historySamples.length = 0;
  statuses.clear();
}
async function restoreWorkspace(version) {
  const reload = version == null;
  if (!canVisit('versions') || busy.has('save')) return;
  if (reload) {
    if (dirty && !(await confirmAction('Discard unsaved edits?',
      'Reloading replaces your local changes with the latest saved workspace.', 'Discard and reload'))) return;
  } else {
    if (dirty || versionConflict || version === workspaceVersion) return;
    if (!(await confirmAction('Restore version ' + num(version) + '?',
      'This creates a new workspace version with the earlier connections and pipelines. Checkpoints stay unchanged.',
      'Restore'))) return;
  }
  busy.add('save');
  $('app').inert = true;
  try {
    const data = reload ? await request('/api/workspace')
      : await reviewedAction('/api/workspace/rollback', {version}, 'restore of version ' + num(version));
    if (!data) return;
    replaceWorkspace(data);
    navigate(page);
    toast(reload ? 'Workspace reloaded.' : 'Restored as version ' + num(workspaceVersion) + '.');
    await refreshStatus();
  } finally {
    busy.delete('save');
    $('app').inert = false;
    render();
  }
}
async function save(validate) {
  if (!validate && versionConflict) return;
  if (!can(validate ? 'workspace.validate' : 'workspace.save') || busy.has('save')) return;
  busy.add('save');
  $('save').disabled = true;
  $('validate').disabled = true;
  const body = structuredClone(workspace);
  try {
    const result = await request(
      validate ? '/api/validate' : '/api/workspace',
      validate ? 'POST' : 'PUT',
      body,
    );
    if (validate)
      toast(
        'Configuration valid · ' + result.databases + ' connections · ' + result.jobs.length + ' pipelines',
      );
    else {
      saved = true;
      workspaceVersion = result.version ?? null;
      if (JSON.stringify(body) === JSON.stringify(workspace)) {
        workspace = result.workspace;
        savedConnections = new WeakSet(Object.values(workspace.databases));
        dirty = false;
      }
      $('raw').textContent = '';
      $('copy').disabled = true;
      toast(managed() ? 'Workspace saved as version ' + num(workspaceVersion) + '.' : 'Workspace saved.');
      if (page === 'versions' || page === 'runs' || page === 'workers') loadRecords();
      await refreshStatus();
    }
  } catch (err) {
    toast(err.message, true);
  } finally {
    busy.delete('save');
    $('validate').disabled = false;
    render();
  }
}
async function loadOutput() {
  const view = page;
  try {
    const text = await request(view === 'deploy' ? '/api/export/k8s' : '/metrics', 'GET', undefined, true);
    if (page !== view) return;
    $('raw').textContent = text || 'No metrics yet. Start a pipeline to collect counters.';
    $('copy').disabled = !text;
  } catch (err) {
    if (page === view) {
      $('raw').textContent = err.message;
      $('copy').disabled = true;
    }
  }
}
async function handleAction(action, i, button) {
  if (!allowedAction(action)) return;
  switch (action) {
    case 'workerStart':
    case 'workerStop':
    case 'workerHistory': {
      const worker = records[i];
      if (page !== 'workers' || !worker || !canVisit('workers')) return;
      const {job_id, run_id, state, stop_requested} = worker;
      if (action === 'workerHistory') return navigate('runs', job_id);
      if (action === 'workerStart' && !active(state) && canStartWorker(job_id)) return run(job_id, 'start');
      if (action === 'workerStop' && active(state) && !stop_requested && Number.isSafeInteger(run_id))
        return run(job_id, 'stop', run_id);
      return;
    }
    case 'runHistory':
      $('drawer').close();
      return navigate('runs', workspace.jobs[dialogState.i].job_id);
    case 'reloadRecords':
      return loadRecords();
    case 'reloadWorkspace':
      return restoreWorkspace(null);
    case 'rollback':
      if (page === 'versions' && records[i]) return restoreWorkspace(records[i].version);
      return;
    case 'auditDetails':
      return auditDetails(i);
    case 'reloadAudit':
      return loadAudit();
    case 'synthetic':
      return openSynthetic();
    case 'add':
      return page === 'dbs' ? openDb(-1) : openJob(-1);
    case 'db':
      return openDb(i);
    case 'all':
      return navigate('jobs');
    case 'edit':
      return openJob(i);
    case 'details':
      return details(i);
    case 'start':
    case 'stop':
      return run(workspace.jobs[i].job_id, action);
    case 'cancel':
      return $('drawer').close();
    case 'remove':
      return removeItem();
    case 'addMap':
      $('mappings').insertAdjacentHTML('beforeend', mappingFields());
      initMapping($('mappings').lastElementChild);
      return $('mappings').lastElementChild.querySelector('input').focus();
    case 'removeMap':
      dialogState.maps.get(button.closest('fieldset')).dispose();
      return button.closest('fieldset').remove();
    case 'reset': {
      const id = workspace.jobs[dialogState.i].job_id;
      if (
        !(await confirmAction(
          'Reset checkpoint for ' + id + '?',
          'The saved checkpoint will be deleted. Restarting can replay or skip records depending on the source.',
          'Reset',
        ))
      )
        return;
      if (!await reviewedAction(jobUrl(id, 'checkpoint/reset'), undefined, 'checkpoint reset for ' + id)) return;
      $('drawer').close();
      toast('Checkpoint reset.');
      return;
    }
  }
}
document.addEventListener('click', async (e) => {
  const b = e.target.closest('button');
  if (b?.dataset.page) {
    if (retentionChanged() && !await confirmAction('Discard retention edits?',
      'Leaving this page will discard your changes to log retention.', 'Discard edits')) return;
    navigate(b.dataset.page);
  }
  if (b?.dataset.action)
    handleAction(b.dataset.action, Number(b.dataset.index), b).catch((err) => {
      if ($('drawer').open) $('formError').textContent = err.message;
      else toast(err.message, true);
    });
});
function theme(dark) {
  document.documentElement.classList.toggle('dark', dark);
  $('theme').innerHTML = icon(dark ? 'sun' : 'moon');
}
async function showSessions() {
  if (!can('session.manage')) return;
  const list = $('sessionList'), message = $('sessionMessage');
  if (!$('sessionDialog').open) $('sessionDialog').showModal();
  list.replaceChildren();
  message.textContent = 'Loading sessions…';
  $('sessionRefresh').disabled = true;
  try {
    const data = await request('/api/auth/sessions');
    if (!$('sessionDialog').open) return;
    message.textContent = 'Showing up to 500 recent sessions. Revocation takes effect on the next request.';
    for (const item of data.sessions) {
      const current = data.current === item.id;
      const li = document.createElement('li');
      const time = n => new Date(n * 1000).toLocaleString();
      li.innerHTML = '<div><strong>' + safe(item.username) + '</strong> · ' + safe(item.provider.toUpperCase()) +
        (current ? ' · This session' : '') + '<small>Started ' + safe(time(item.issued_at)) +
        '</small><small>Expires ' + safe(time(item.expires_at)) + '</small></div>';
      for (const all of [false, true]) {
        const button = document.createElement('button');
        button.textContent = all ? 'Revoke all for user' : 'Revoke';
        button.onclick = async () => {
          const title = all ? 'Revoke all sessions for this user?' : 'Revoke this session?';
          if (!await confirmAction(title, item.provider + ' · ' + item.username, 'Revoke')) return;
          button.disabled = true;
          try {
            const scope = all ? {provider:item.provider,username:item.username} : {id:item.id};
            await request('/api/auth/sessions/revoke','POST',scope);
            if (current || (all && item.username === session.username && item.provider === session.provider)) {
              dirty = false;
              clearRetention();
              location.reload();
              return;
            }
            await showSessions();
          } catch (err) {
            message.textContent = err.message;
            button.disabled = false;
          }
        };
        li.append(button);
      }
      list.append(li);
    }
  } catch (err) {
    message.textContent = err.message;
  } finally {
    $('sessionRefresh').disabled = false;
  }
}
function initControls() {
  $('manageSessions').onclick = $('sessionRefresh').onclick = showSessions;
  $('sessionClose').onclick = () => $('sessionDialog').close();
  $('sessionDialog').onclose = () => $('sessionList').replaceChildren();
  for (const [id, name] of Object.entries({
    menu: 'menu',
    close: 'close',
    refresh: 'refresh',
    logout: 'out',
    divider: 'next',
  }))
    $(id).innerHTML = icon(name);
  document.querySelector('.search').insertAdjacentHTML('afterbegin', icon('search'));
  theme(localStorage.getItem('defnex-theme') === 'dark');
  $('theme').onclick = () => {
    const dark = !document.documentElement.classList.contains('dark');
    theme(dark);
    localStorage.setItem('defnex-theme', dark ? 'dark' : 'light');
  };
  $('menu').onclick = () => document.body.classList.add('open');
  $('scrim').onclick = () => document.body.classList.remove('open');
  $('save').onclick = () => save(false);
  $('validate').onclick = () => save(true);
  $('no').onclick = () => $('confirm').close();
  $('yes').onclick = () => $('confirm').close('yes');
  $('close').onclick = () => $('drawer').close();
  $('editor').onsubmit = applyEdit;
  $('backupFilter').onchange = drawBackups;
  $('backupNow').onclick = () => submitBackup('run');
  $('backupHistory').onclick = event => {
    const button = event.target.closest('button[data-operation]');
    if (!button || !backupState) return;
    const job = backupState.jobs.find(j => j.id === Number(button.dataset.job));
    if (!job) return;
    if (button.dataset.operation === 'verify') return submitBackup('verify',job);
    restoreJob = job;
    $('restoreForm').reset();
    $('restoreForm').hidden = false;
    $('queueRestore').disabled = true;
    $('restoreDetails').textContent = 'Backup #' + job.id + ' · ' + job.backup_id +
      '. Confirm the isolated target ' + backupState.recovery_db + '. Existing databases with data are refused.';
    $('restoreName').focus();
  };
  $('cancelRestore').onclick = () => { $('restoreForm').hidden = true; restoreJob = null; };
  $('restoreName').oninput = () => { $('queueRestore').disabled = $('restoreName').value !== backupState?.recovery_db; };
  $('restoreForm').onsubmit = e => { e.preventDefault(); if (restoreJob) submitBackup('restore',restoreJob); };
  $('retentionForm').oninput = () => {
    if (!retention?.policy) return;
    retention.preview = null;
    policyMessage('');
    policyControls();
  };
  $('retentionForm').onsubmit = (event) => {
    event.preventDefault();
    updateRetention('preview');
  };
  $('policySave').onclick = () => updateRetention('save');
  $('archiveBatch').onclick = () => updateRetention('archive');
  $('exportBatch').onclick = () => updateRetention('export');
  $('cleanupForm').oninput = () => {
    if (!retention?.cleanup) return;
    retention.cleanupPreview = null;
    cleanupControls();
  };
  $('cleanupForm').onsubmit = event => {
    event.preventDefault();
    updateCleanup('cleanup/preview');
  };
  $('cleanupSave').onclick = () => updateCleanup('cleanup');
  $('cleanupRun').onclick = () => updateCleanup('cleanup/run');
  $('holdScope').onchange = () => {
    $('holdJob').value = '';
    cleanupControls();
  };
  $('holdForm').onsubmit = event => {
    event.preventDefault();
    updateCleanup('holds');
  };
  $('activeHolds').onclick = event => {
    const button = event.target.closest('button[data-release-id]');
    if (button) updateCleanup('holds/release', button.dataset.releaseId);
  };
  $('route').onchange = (e) => {
    routeId = e.target.value;
    drawMap();
  };
  matchMedia('(max-width:760px)').onchange = () => {
    if (workspace && page === 'home') drawMap();
  };
  $('filter').onchange = () => page === 'runs' ? loadRecords() : list();
  $('logSource').onchange = () => page === 'audit' ? loadAudit() : loadRecords();
  $('auditAction').onchange = list;
  $('search').oninput = list;
  $('generate').onclick = loadOutput;
  $('copy').onclick = async () => {
    try {
      await navigator.clipboard.writeText($('raw').textContent);
      toast('Copied to clipboard.');
    } catch {
      toast('Clipboard unavailable. Select and copy the text manually.', true);
    }
  };
  $('poll').onclick = () => {
    paused = !paused;
    pollLabel();
    if (!paused) refreshStatus();
    if (page === 'metrics') drawChart();
  };
  $('refresh').onclick = refreshStatus;
  $('logout').onclick = async () => {
    if (
      (dirty || retentionChanged()) &&
      !(await confirmAction('Discard unsaved changes?', 'Signing out will discard your edits.', 'Sign out'))
    )
      return;
    try {
      await request('/api/auth/logout', 'POST');
      signOutChannel?.postMessage('logout');
      leaveConsole();
    } catch (err) {
      toast(err.message, true);
    }
  };
  window.addEventListener('beforeunload', (e) => {
    if (dirty || retentionChanged()) {
      e.preventDefault();
      e.returnValue = true;
    }
  });
}
const signOutChannel = typeof BroadcastChannel === 'function' ? new BroadcastChannel('defnex-session') : null;
let leaving = false;
function leaveConsole() {
  if (leaving) return;
  leaving = true;
  clearInterval(timer);
  dirty = false;
  clearRetention();
  document.body.replaceChildren();
  location.replace('/login');
}
if (signOutChannel) signOutChannel.onmessage = leaveConsole;
function permitted(current) {
  return current.auth_enabled && current.authenticated && current.permissions?.includes('console.read');
}
async function recheckSession() {
  if (!session || leaving || document.hidden) return;
  try {
    const current = await request('/api/auth/session');
    if (!permitted(current) || current.username !== session.username || current.provider !== session.provider ||
        JSON.stringify(current.permissions) !== JSON.stringify(session.permissions)) return leaveConsole();
    if (!document.hidden && !leaving) document.body.style.visibility = '';
  } catch {
    leaveConsole();
  }
}
document.addEventListener('visibilitychange', () => {
  if (document.hidden) document.body.style.visibility = 'hidden';
  else recheckSession();
});
async function init() {
  try {
    session = await request('/api/auth/session');
    if (!permitted(session)) return leaveConsole();
    replaceWorkspace(await request('/api/workspace'));
    if (leaving) return;
    if (!document.hidden) document.body.style.visibility = '';
    $('app').hidden = false;
    $('user').textContent = session.username;
    $('avatar').innerHTML = icon('user');
    $('provider').textContent = session.provider.toUpperCase() + ' · ' + session.role;
    $('provider').title = session.permissions.join(', ');
    $('manageSessions').hidden = !can('session.manage');
    $('logout').hidden = false;
    online = true;
    navigate('home');
    await refreshStatus();
    clearInterval(timer);
    timer = setInterval(() => {
      if (paused) recheckSession();
      else if (!document.hidden) refreshStatus();
    }, 4000);
  } catch (err) {
    if (leaving) return;
    $('app').hidden = true;
    $('startupError').hidden = false;
    $('startupError').textContent = err.message + ' · Reload to retry.';
  }
}
window.addEventListener('pageshow', e => { if (e.persisted) location.reload(); });
initControls();
init();
