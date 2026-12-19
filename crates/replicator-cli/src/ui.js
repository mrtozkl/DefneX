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
  metrics: [
    'Metrics',
    'pulse',
    'Metrics',
    'Latest run per pipeline. Prometheus counters span all runs since startup.',
  ],
  deploy: [
    'Deployment',
    'cube',
    'Kubernetes deployment',
    'Generate manifests for saved, enabled pipelines. The YAML includes credentials.',
  ],
};
let workspace,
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
const admin = () => !session?.auth_enabled || session.role === 'admin';
const operator = () => admin() || session.role === 'operator';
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
async function request(path, method = 'GET', body, raw = false) {
  const res = await fetch(path, {
    method,
    cache: 'no-store',
    headers: {
      ...(body ? { 'Content-Type': 'application/json' } : {}),
      ...(raw === 'dataset' ? { Accept: 'application/x-ndjson' } : {}),
    },
    body: body ? JSON.stringify(body) : undefined,
  });
  if (res.status === 401 && !path.startsWith('/api/auth/')) {
    clearInterval(timer);
    $('drawer').close();
    $('confirm').close();
    $('app').hidden = true;
    $('login').hidden = false;
    $('loginError').textContent = 'Session expired. Sign in again.';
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
  if (!res.ok) throw Error(data?.error || text || 'Request failed');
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
function navigate(next) {
  if (next === 'deploy' && !admin()) return;
  page = next;
  document.body.classList.remove('open');
  const [name, , title, subtitle] = pages[page];
  $('pageName').textContent = name;
  $('title').textContent = title;
  $('subtitle').textContent = subtitle;
  document.title = name + ' · DefneX';
  $('search').value = '';
  $('search').placeholder = page === 'dbs' ? 'Search connections' : 'Search pipelines';
  $('filter').innerHTML = options(
    page === 'dbs'
      ? [['', 'All engines'], ...Object.entries(engines).map(([k, v]) => [k, v[0]])]
      : [
          ['', 'All statuses'],
          ...['Running', 'Starting', 'Stopping', 'Stopped', 'Idle', 'Error'].map((s) => [s.toLowerCase(), s]),
        ],
    '',
  );
  $('listTitle').textContent =
    page === 'dbs' ? 'Data connections' : page === 'metrics' ? 'Worker activity' : 'Pipelines';
  $('kpis').hidden = !['home', 'metrics'].includes(page);
  $('trend').hidden = page !== 'metrics';
  $('flow').hidden = page !== 'home';
  $('list').hidden = page === 'deploy';
  $('output').hidden = !['deploy', 'metrics'].includes(page);
  $('outTitle').textContent = page === 'deploy' ? 'Kubernetes YAML' : 'Prometheus exposition';
  $('raw').textContent = page === 'deploy' ? 'Generate YAML to preview the saved configuration.' : '';
  $('generate').textContent = page === 'deploy' ? 'Generate YAML' : 'Refresh';
  $('copy').disabled = true;
  $('actions').innerHTML =
    !admin() || ['deploy', 'metrics'].includes(page)
      ? ''
      : `<button class="primary" data-action="add">${icon('plus')}New ${page === 'dbs' ? 'connection' : 'pipeline'}</button>`;
  if (page === 'dbs' && admin())
    $('actions').insertAdjacentHTML('beforeend', '<button data-action="synthetic">' + icon('layers') + 'Synthetic data</button>');
  render();
  if (page === 'metrics') loadOutput();
}
function render() {
  const jobs = workspace.jobs,
    count = Object.keys(workspace.databases).length;
  $('nav').innerHTML = Object.entries(pages)
    .filter(([id]) => id !== 'deploy' || admin())
    .map(
      ([id, [name, ico]]) =>
        (id === 'home' ? '<h3>Workspace</h3>' : id === 'metrics' ? '<h3>Operations</h3>' : '') +
        `<button data-page="${id}" class="${page === id ? 'active' : ''}" ${page === id ? 'aria-current="page"' : ''}>${icon(ico)}${name}${id === 'jobs' ? '<span>' + jobs.length + '</span>' : id === 'dbs' ? '<span>' + count + '</span>' : ''}</button>`,
    )
    .join('');
  $('save').hidden = $('validate').hidden = !admin();
  $('save').disabled = (!dirty && saved) || busy.has('save');
  $('save').classList.toggle('primary', dirty || !saved);
  $('notice').hidden = online && saved && !dirty;
  $('notice').className = online ? '' : 'error';
  $('notice').textContent = !online
    ? 'Status unavailable. Last known values are shown.'
    : dirty
      ? 'Unsaved changes. Validate and save before starting pipelines or exporting YAML.'
      : !saved
        ? 'Sample workspace · Configure connections and save before starting pipelines.'
        : '';
  $('generate').disabled = page === 'deploy' && (dirty || !saved);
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
  if (page !== 'deploy') list();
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
          return `<button class="node" data-action="${label || !admin() ? 'all' : 'db'}" data-index="${ids.indexOf(id)}" title="${safe(id)}">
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
  if (['db', 'edit'].includes(action) && !admin()) return '';
  if (['start', 'stop'].includes(action) && !operator()) return '';
  return `<button data-action="${action}" data-index="${i}" class="icon ${action}" aria-label="${label}" title="${label}" ${disabled ? 'disabled' : ''}>${icon(ico)}</button>`;
}
function list() {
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
        admin() ? link('db', id, i) : safe(id),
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
          on ? 'Stop pipeline' : 'Start pipeline',
          i,
          busy.has(id) || st.state === 'stopping' || (!on && (dirty || !saved || !online)),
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
    kafka: ['partitions'],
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
      field('Batch timeout (ms)', 'timeout', cfg.batch_timeout_ms ?? 250, 'number', 'required min="1"') +
      field('Start mode', 'mode', cfg.snapshot_mode || 'cdc_only', [
        ['cdc_only', 'CDC only'],
        ['initial_and_cdc', 'Initial copy + CDC'],
        ['initial_only', 'Initial copy only'],
      ]) +
      field(
        'Checkpoint path',
        'path',
        job.checkpoint_path,
        'text',
        'placeholder="Generated from identifier"',
      ) +
      check('Enable dead letter queue', 'dlq', cfg.dlq?.enabled) +
      field('DLQ file (optional)', 'dlq_path', cfg.dlq?.path) +
      '</div><div class="bar"><h3>Mappings</h3><div class="grow"></div><button type="button" data-action="addMap">+ Add mapping</button></div>' +
      '<p>Select a table to match columns by name. Edit targets, keys and masking below.</p>' +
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
  fields.target.onchange = () => reloadMappings('target');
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
        source_options[key] = ['tables', 'schemas', 'capture_instances', 'collections'].includes(key)
          ? csv(el.value)
          : el.value.trim() || null;
      }
      const job = {
        ...old,
        job_id: id,
        enabled: f.enabled.checked,
        source_db_id: f.source.value,
        target_db_id: f.target.value,
        checkpoint_path: path,
        source_options,
        target_options: old.target_options || { auto_create_target: true, ordered_writes: true },
        engine: {
          ...old.engine,
          batch_size: Number(f.size.value),
          batch_timeout_ms: Number(f.timeout.value),
          snapshot_mode: f.mode.value,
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
      'This removes the configuration when you save. Existing checkpoint files are retained.',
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
    <h3>${safe(j.source_db_id)} → ${safe(j.target_db_id)}</h3>
    <p>${num(s.events_applied)} events · ${num(s.batches_committed)} batches · ${num(s.dlq_records)} DLQ records</p>
    <h3>Mappings</h3>${j.mappings.map((m) => '<p>' + safe([m.source_namespace, m.source_name].filter(Boolean).join('.')) + ' → ' + safe([m.target_namespace, m.target_name].filter(Boolean).join('.')) + '</p>').join('') || '<p>No explicit mappings</p>'}
    <div class="bar"><h3>Checkpoint</h3><div class="grow"></div><button class="danger" type="button" data-action="reset" ${admin() ? '' : 'hidden'} disabled>Reset checkpoint</button></div>
    <pre id="checkpoint">Reading checkpoint…</pre>`,
    false,
    false,
  );
  const box = $('checkpoint');
  if (dirty || !saved) {
    box.textContent = 'Save changes before inspecting the checkpoint.';
    return;
  }
  try {
    const data = await request(jobUrl(j.job_id, 'checkpoint'));
    if (!box.isConnected) return;
    box.textContent = data.found
      ? JSON.stringify(data.checkpoint, null, 2)
      : 'No checkpoint yet.\n' + data.path;
    $('fields').querySelector('[data-action=reset]').disabled =
      !data.found || active(s.state) || data.checkpoint?.pipeline_id !== j.job_id;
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
async function run(id, action) {
  if (busy.has(id)) return;
  if (
    action === 'stop' &&
    !(await confirmAction(
      'Stop ' + id + '?',
      'The worker will finish shutting down before it can restart.',
      'Stop',
    ))
  )
    return;
  busy.add(id);
  list();
  try {
    await request(jobUrl(id, action), 'POST');
    toast(action === 'stop' ? 'Stop requested.' : 'Start requested.');
    await refreshStatus();
  } finally {
    busy.delete(id);
    list();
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
    $('update').textContent = 'Last updated ' + new Date().toLocaleTimeString();
    if (!online) {
      online = true;
      render();
    } else liveView();
    if (page === 'metrics' && !paused) await loadOutput();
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
async function save(validate) {
  if (busy.has('save')) return;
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
      if (JSON.stringify(body) === JSON.stringify(workspace)) {
        workspace = result.workspace;
        savedConnections = new WeakSet(Object.values(workspace.databases));
        dirty = false;
      }
      $('raw').textContent = '';
      $('copy').disabled = true;
      toast('Workspace saved.');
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
  if (!admin() && ['edit', 'db', 'reset', 'add', 'remove', 'synthetic'].includes(action)) return;
  if (!operator() && ['start', 'stop'].includes(action)) return;
  switch (action) {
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
          'The saved cursor and its backup will be deleted. Restarting can replay or skip records depending on the source.',
          'Reset',
        ))
      )
        return;
      await request(jobUrl(id, 'checkpoint/reset'), 'POST');
      $('drawer').close();
      toast('Checkpoint reset.');
      return;
    }
  }
}
document.addEventListener('click', (e) => {
  const b = e.target.closest('button');
  if (b?.dataset.page) navigate(b.dataset.page);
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
function initControls() {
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
  $('route').onchange = (e) => {
    routeId = e.target.value;
    drawMap();
  };
  matchMedia('(max-width:760px)').onchange = () => {
    if (workspace && page === 'home') drawMap();
  };
  $('filter').onchange = list;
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
      dirty &&
      !(await confirmAction('Discard unsaved changes?', 'Signing out will discard your edits.', 'Sign out'))
    )
      return;
    try {
      await request('/api/auth/logout', 'POST');
      dirty = false;
      location.reload();
    } catch (err) {
      toast(err.message, true);
    }
  };
  window.addEventListener('beforeunload', (e) => {
    if (dirty) {
      e.preventDefault();
      e.returnValue = true;
    }
  });
  $('loginForm').onsubmit = async (e) => {
    e.preventDefault();
    $('loginError').textContent = '';
    try {
      await request('/api/auth/login', 'POST', Object.fromEntries(new FormData(e.target)));
      e.target.reset();
      await init();
    } catch (err) {
      $('loginError').textContent = err.message;
    }
  };
}
async function init() {
  try {
    const previous = session;
    session = await request('/api/auth/session');
    if (session.auth_enabled && !session.authenticated) {
      $('login').hidden = false;
      return;
    }
    if (
      !workspace ||
      !dirty ||
      previous?.username !== session.username ||
      previous?.role !== session.role ||
      previous?.provider !== session.provider
    ) {
      const data = await request('/api/workspace');
      workspace = data.workspace;
      saved = data.saved !== false;
      savedConnections = new WeakSet(saved ? Object.values(workspace.databases) : []);
      dirty = false;
      measuredAt = 0;
      historySamples.length = 0;
      statuses.clear();
    }
    $('login').hidden = true;
    $('app').hidden = false;
    $('user').textContent = session.auth_enabled ? session.username : 'Local workspace';
    $('avatar').innerHTML = icon('user');
    $('provider').textContent = session.auth_enabled
      ? session.provider.toUpperCase() + ' · ' + session.role
      : 'Authentication off';
    $('logout').hidden = !session.auth_enabled;
    online = true;
    navigate('home');
    await refreshStatus();
    clearInterval(timer);
    timer = setInterval(() => {
      if (!paused && !document.hidden) refreshStatus();
    }, 4000);
  } catch (err) {
    $('app').hidden = true;
    $('login').hidden = false;
    $('loginError').textContent = err.message + ' · Reload to retry.';
  }
}
initControls();
init();
