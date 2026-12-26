function openSynthetic() {
  const dbs = Object.entries(workspace.databases)
    .filter(([, db]) => ['postgres', 'oracle'].includes(db.engine) && savedConnections.has(db))
    .map(([id, db]) => [id, id + ' · ' + engines[db.engine][0]]);
  const generate = can('synthetic.generate') || can('synthetic.start');
  const available = generate && dbs.length > 0;
  const browse = can('catalog.read');
  const profiles = can('synthetic.provider.read');
  const add = can('synthetic.provider.add');
  const test = can('synthetic.provider.test');
  openEditor(
    'Synthetic data', 'synthetic', -1,
    '<div id="generationJobs" aria-live="polite"></div>' +
      (generate && !available ? '<p>Save a PostgreSQL or Oracle connection first.</p>' : '') +
      '<div id="generationSource"><h3>Source and related tables</h3><div class="fieldset">' +
      field('Database connection', 'database_id', dbs[0]?.[0], dbs) +
      field('Schema', 'schema', '', browse ? [] : 'text', available ? 'required' : '') +
      field('Source table', 'table', '', browse ? [] : 'text', available ? 'required' : '') +
      field('Rows to generate', 'rows', 100, 'number', 'required min="1"') +
      field('Seed', 'seed', 42, 'number', 'required min="0" max="4294967295"') +
      '</div><details class="syntheticOptions"><summary>Sampling, privacy and business rules</summary>' +
      field('Maximum sample rows per table', 'sample_rows', 8192, 'number', 'required min="1"') +
      field('Additional sensitive columns', 'sensitive', '', 'text', 'placeholder="account, home_location"') +
      field('Root table rules', 'rules', '', 'text', 'placeholder="amount >= 0, ordered < delivered"') +
      '<p>Separate entries with commas. Use exact names and spaces around operators. Automatic privacy checks are always on.</p></details></div><div id="profileSelection"><h3>Text generation</h3><div class="fieldset">' +
      field('External LLM connection', 'llm', '', [['', 'Statistics only']]) +
      field('Served model', 'model', '', 'text', 'disabled placeholder="Select a connection"') +
      '</div><p class="syntheticNote" id="llmNote">Use an existing service. No model server will be started.</p>' +
      '<button type="button" id="testSaved" hidden>Test selected model</button></div>' +
      '<details class="syntheticOptions" id="addProvider"><summary>Add external LLM connection</summary>' +
      '<div class="fieldset"><label>Profile name<input id="profileName" placeholder="inference"></label>' +
      '<label>Protocol<select id="profileType"><option value="vllm">vLLM</option><option value="openai">OpenAI compatible</option><option value="ollama">Ollama</option></select></label>' +
      '<label class="wide">Base URL<input id="profileUrl" placeholder="http://127.0.0.1:8000/v1"></label>' +
      '<label>Model<input id="profileModel" placeholder="Served name"></label>' +
      '<label>API key (optional)<input id="profileToken" type="password" autocomplete="new-password"></label></div>' +
      '<p>Use HTTPS for remote tokens. Testing sends only a fictional prompt.</p>' +
      '<div class="bar"><button type="button" id="testNew">Test model</button><button type="button" id="saveProvider">Save connection</button></div></details>' +
      '<p id="providerStatus" role="status"></p>' +
      '<div id="generationDestination"><h3>Destination</h3>' +
      field('<span id="schemaLabel"></span>', 'output_schema', '', 'text', 'placeholder="Leave blank for a read-only preview"') +
      '<p class="syntheticNote" id="oracleNote" hidden>Use an existing, separate Oracle owner. New tables are created before inserting rows. Empty tables may remain after a failure.</p>' +
      '<div id="summaryOption" hidden>' + check('Save to the database without a full JSON download', 'summary_only', false) + '</div>' +
      '</div>' +
      check('Run in background and keep result for one hour', 'background', false) +
      '<div id="syntheticResult" aria-live="polite"></div>',
    available ? (can('synthetic.generate') ? 'Generate' : 'Run in background') : false,
  );
  const state = dialogState;
  state.catalog = new Map();
  const f = $('editor').elements;
  const submit = $('buttons').querySelector('.primary');
  $('generationSource').hidden = !available;
  $('generationDestination').hidden = !available || !can('synthetic.write');
  $('profileSelection').hidden = !profiles;
  $('addProvider').hidden = !add && !test;
  $('saveProvider').hidden = !add;
  $('testNew').hidden = !test;
  f.background.closest('label').hidden = !available || !can('synthetic.start') || !can('synthetic.generate');
  f.background.checked = !can('synthetic.generate');
  const clear = () => {
    $('syntheticResult').replaceChildren();
    $('formError').textContent = '';
  };
  async function load(schemaOnly) {
    const revision = state.revision = (state.revision || 0) + 1;
    const current = () => dialogState === state && state.revision === revision;
    submit.disabled = true;
    f.table.replaceChildren();
    if (!schemaOnly) f.schema.replaceChildren();
    try {
      if (!schemaOnly) {
        const db = workspace.databases[f.database_id.value];
        const oracle = db.engine === 'oracle';
        $('schemaLabel').textContent = oracle ? 'Existing Oracle output schema (optional)' : 'New schema in this database (optional)';
        $('oracleNote').hidden = !oracle;
        f.output_schema.value = '';
        f.summary_only.checked = false;
        $('summaryOption').hidden = true;
        if (!browse) {
          f.schema.value = oracle ? db.username || '' : 'public';
          f.table.value = '';
          submit.disabled = false;
          return;
        }
        const schemas = await catalog(f.database_id.value);
        if (!current()) return;
        f.schema.innerHTML = options(schemas.map(({ name }) => [name, name]), oracle ? db.username?.toUpperCase() : 'public');
      }
      if (!f.schema.value) throw Error('No schemas available.');
      const tables = await catalog(f.database_id.value, f.schema.value);
      if (!current()) return;
      f.table.innerHTML = options(tables.map(({ name }) => [name, name]), '');
      if (!tables.length) throw Error('No base tables in this schema.');
      submit.disabled = false;
    } catch (err) {
      if (current()) $('formError').textContent = err.message;
    }
  }
  for (const input of $('fields').querySelectorAll('input,select')) input.oninput = clear;
  f.output_schema.oninput = () => {
    clear();
    $('summaryOption').hidden = !f.output_schema.value.trim();
    if ($('summaryOption').hidden) f.summary_only.checked = false;
  };
  const note = $('llmNote');
  const hint = note.textContent;
  async function profilesList(selected = '') {
    if (!can('synthetic.provider.read')) return;
    const profiles = await request('/api/synthetic/providers');
    if (dialogState !== state) return;
    const choices = Object.entries(profiles).map(([id, p]) => [id, id + ' · ' + p.protocol]);
    f.llm.innerHTML = options([['', 'Statistics only'], ...choices], selected);
    f.llm.onchange = () => {
      $('providerStatus').textContent = '';
      $('testSaved').hidden = !test || !f.llm.value;
      f.model.disabled = !f.llm.value;
      f.model.required = !!f.llm.value;
      f.model.value = profiles[f.llm.value]?.model || '';
      f.model.placeholder = f.llm.value ? 'Enter the served model name' : 'Select a connection';
      note.textContent = f.llm.value
        ? 'The selected service receives table and column names, types and text statistics only. DefneX does not start a model server.'
        : hint;
    };
    if (selected) f.llm.onchange();
  }
  profilesList().catch((err) => { note.textContent = err.message; });
  for (const id of ['saveProvider', 'testNew', 'testSaved']) {
    $(id).onclick = async (event) => {
      const button = event.currentTarget;
      const status = $('providerStatus');
      const save = id === 'saveProvider';
      const body = id === 'testSaved' ? {profile: f.llm.value, model: f.model.value.trim()} : {
        name: $('profileName').value.trim(), protocol: $('profileType').value, base_url: $('profileUrl').value.trim(),
        model: $('profileModel').value.trim(), token: $('profileToken').value || null,
      };
      button.disabled = true;
      status.textContent = save ? 'Saving…' : 'Testing model response…';
      try {
        await request('/api/synthetic/providers' + (save ? '' : '/test'), 'POST', body);
        if (dialogState !== state) return;
        if (save) {
          $('profileToken').value = '';
          $('addProvider').open = false;
          await profilesList(body.name);
        }
        status.textContent = save ? 'Connection saved.' : 'Model returned a valid response.';
      } catch (err) { status.textContent = err.message; }
      finally { button.disabled = false; }
    };
  }
  for (const input of [f.model, ...$('addProvider').querySelectorAll('input,select')]) {
    input.addEventListener('input', () => { $('providerStatus').textContent = ''; });
  }
  state.refreshJobs = () => can('synthetic.read') && refreshGenerationJobs(state);
  state.refreshJobs();
  if (!available) return;
  f.database_id.onchange = () => load(false);
  if (browse) f.schema.onchange = () => load(true);
  load(false);
}

async function generateSynthetic() {
  const state = dialogState;
  const submit = $('buttons').querySelector('.primary');
  if (!submit || submit.disabled) return;
  const input = Object.fromEntries(new FormData($('editor')));
  input.rows = Number(input.rows);
  input.sample_rows = Number(input.sample_rows);
  for (const name of ['rules','sensitive']) input[name] = input[name].split(',').map((s) => s.trim()).filter(Boolean);
  const background = !!input.background;
  delete input.background;
  if (!Number.isSafeInteger(input.sample_rows) || input.sample_rows < 1) {
    $('formError').textContent = 'Enter a positive integer for the sample size.';
    return;
  }
  if (!Number.isSafeInteger(input.rows)) {
    $('formError').textContent = 'Enter an exact positive integer for the row count.';
    return;
  }
  input.seed = Number(input.seed);
  input.llm = input.llm || null;
  input.model = input.llm ? input.model.trim() : null;
  input.output_schema = input.output_schema.trim() || null;
  input.summary_only = input.summary_only === 'on';
  const oracle = workspace.databases[input.database_id].engine === 'oracle';
  if (input.output_schema && !(await confirmAction(
    (oracle ? 'Create tables in ' : 'Create schema ') + input.output_schema + '?',
    'This will create new tables and insert synthetic rows on ' + input.database_id +
      (oracle ? '. Existing tables are never replaced. Empty tables may remain after a failure.' : '. Existing schemas cannot be replaced.'),
    oracle ? 'Create tables' : 'Create schema',
  ))) return;
  const result = $('syntheticResult');
  const controls = $('fields').querySelectorAll('input,select,#addProvider button,#testSaved');
  for (const el of controls) el.disabled = true;
  submit.disabled = true;
  $('formError').textContent = '';
  result.textContent = 'Profiling source rows and generating related tables…';
  try {
    if (background) {
      await request('/api/synthetic/jobs', 'POST', input);
      result.textContent = '';
      if (dialogState === state) { await state.refreshJobs(); $('fields').scrollTop = 0; }
      return;
    }
    const { preview: data, download } = await request('/api/synthetic', 'POST', input, 'dataset');
    if (dialogState !== state || !$('drawer').open) {
      if (data.output_schema) toast('Created tables in ' + data.output_schema);
      return;
    }
    showSyntheticResult(result, data, download, input.summary_only);
  } catch (error) {
    result.textContent = '';
    if (dialogState === state && $('drawer').open) $('formError').textContent = error.message;
    else toast(error.message, true);
  } finally {
    for (const el of controls) el.disabled = el.name === 'model' && !input.llm;
    submit.disabled = false;
  }
}

function showSyntheticResult(result, data, download, summary) {
    result.innerHTML = '<div class="bar"><h3>' +
      (data.output_schema ? 'Saved in ' + safe(data.output_schema) : 'Read-only preview') +
      '</h3><div class="grow"></div><button type="button">' +
      (summary ? 'Download summary' : 'Download JSON') + '</button></div>' +
      data.tables.map(syntheticTable).join('');
    result.querySelector('button').onclick = () => {
      const link = document.createElement('a');
      link.href = URL.createObjectURL(download);
      link.download = 'synthetic-data.json';
      link.click();
      setTimeout(() => URL.revokeObjectURL(link.href), 1000);
    };
    result.scrollIntoView({ block: 'nearest' });
}

async function refreshGenerationJobs(state) {
  const current = () => dialogState === state && $('drawer').open;
  if (!current()) return;
  const revision = state.jobRevision = (state.jobRevision || 0) + 1;
  clearTimeout(state.jobTimer);
  try {
    const jobs = await request('/api/synthetic/jobs');
    if (!current() || revision !== state.jobRevision) return;
    const area = $('generationJobs');
    let running = false;
    area.innerHTML = jobs.map((job) => {
      const done = ['failed','ready','cancelled'].includes(job.phase);
      if (!done) running = true;
      const percent = Math.floor(100 * job.completed / Math.max(1, job.total));
      const action = (cmd, title) => cmd !== 'view' && !can('synthetic.control') ? '' : '<button type="button" data-gen="' + cmd + '" data-id="' + job.id + '">' + title + '</button>';
      const buttons = done ? ((job.phase === 'ready' ? action('view','View result') : '') + action('remove','Remove')) :
        ['cancelling','committing'].includes(job.phase) ? '' : job.phase === 'pausing' ? action('cancel','Cancel job') :
        (job.phase === 'paused' ? action('resume','Resume') : action('pause','Pause')) + action('cancel','Cancel job');
      return '<section><strong>' + safe(job.title) + '</strong><div class="bar">' + safe(job.phase) + ' · ' +
        percent + '% · ' + num(job.completed) + ' / ' + num(job.total) + '</div><progress max="100" value="' + percent +
        '"></progress>' + (job.error ? '<p>' + safe(job.error) + '</p>' : '') + '<div class="bar">' + buttons + '</div></section>';
    }).join('');
    area.onclick = async (ev) => {
      const b = ev.target.closest('[data-gen]');
      if (!b || (b.dataset.gen !== 'view' && !can('synthetic.control'))) return;
      const url = '/api/synthetic/jobs/' + b.dataset.id;
      b.disabled = true;
      try {
        if (b.dataset.gen === 'view') {
          const {preview,download} = await request(url,'GET',undefined,'dataset');
          if (current()) showSyntheticResult($('syntheticResult'), preview, download, preview.summary_only);
        } else {
          await request(url + '/' + b.dataset.gen, 'POST');
          await state.refreshJobs();
        }
      } catch (err) { toast(err.message,true); }
      finally { b.disabled = false; }
    };
    if (running) state.jobTimer = setTimeout(state.refreshJobs, 1500);
  } catch (err) { if (current()) $('generationJobs').textContent = err.message; }
}

function syntheticTable(t) {
  const title = (n) => safe(n.schema) + '.' + safe(n.table);
  const table = (headers, rows) =>
    '<div class="sample"><table><thead><tr>' + headers.map((h) => '<th>' + safe(h) + '</th>').join('') +
    '</tr></thead><tbody>' + rows.map((row) => '<tr>' +
      row.map((v) => '<td>' + safe(v ?? '—') + '</td>').join('') + '</tr>').join('') + '</tbody></table></div>';
  const cols = t.columns.map((c) => c.name);
  return '<h3>' + title(t.name) + ' · ' + num(t.generated_rows) + ' generated</h3>' +
    t.foreign_keys.map((k) => '<p>' + safe(k.columns.join(', ')) + ' → ' + title(k.parent) +
      ' (' + safe(k.references.join(', ')) + ')</p>').join('') +
    table(cols, t.rows.slice(0, 5).map((r) => cols.map((name) => r[name]))) +
    (t.quality ? '<details><summary>Quality · ' + (t.quality.score == null ? 'No comparable fields' : t.quality.score.toFixed(1) + ' / 100') +
      ' · ' + num(t.quality.sample_rows) + ' sampled</summary>' +
      (t.quality.protected_columns.length ? '<p>Protected fields · ' + safe(t.quality.protected_columns.join(', ')) + '</p>' : '') +
      table(['Column','Score','Null rate','Mean','Std. dev.','Distribution','Pearson'], Object.entries(t.quality.columns).map(([name,m]) =>
        [name, m.score.toFixed(1), (100*m.null_rate).toFixed(1)+'%', m.mean?.toFixed(2), m.stddev?.toFixed(2), m.distribution_similarity?.toFixed(3), m.pearson?.toFixed(3)])) +
      '<p>Generated rows compared with the source. Keys and protected fields are excluded.</p></details>' : '') +
    '<details><summary>Source statistics · ' + num(t.source_rows) + ' rows</summary>' +
    table(['Column', 'Type', 'Nulls', 'Distinct', 'Min', 'Mean', 'Max', 'Std. dev.', 'Q1', 'Median', 'Q3',
      'Strongest correlation', 'Top sample counts'], t.columns.map((c) => {
      const s = t.statistics[c.name];
      const pair = s.strongest_correlation;
      return [c.name, c.data_type, s.protected ? 'Protected' : s.nulls, s.distinct, s.min, s.mean?.toFixed?.(2), s.max,
        s.stddev?.toFixed?.(2), ...(s.quartiles || [null, null, null]),
        pair && pair.column + ' (' + pair.pearson.toFixed(3) + ')', s.sample_top_counts?.join(', ')];
    })) + '<p>Text values use character counts. Dates and timestamps use Unix seconds.</p></details>';
}
