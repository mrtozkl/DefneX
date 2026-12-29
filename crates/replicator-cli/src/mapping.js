// Each open editor gets its own request cache. Only persisted connection IDs go to the catalog.
let savedConnections = new WeakSet();
let mappingIndex = 0;
const dbEngine = (side) => workspace.databases[$('editor').elements[side].value]?.engine;
const sqlEngine = (e) => ['postgres', 'oracle', 'mssql'].includes(e);
const masks = [
  ['', 'No mask'],
  ['redact', 'Redact'],
  ['email', 'Email'],
  ['partial', 'Partial'],
  ['hash_sha256', 'SHA-256'],
  ['null', 'Set null'],
];

function catalog(id, schema, table) {
  const body = { database_id: id, schema, table };
  const key = JSON.stringify(body);
  const cache = dialogState.catalog;
  if (!cache.has(key)) {
    cache.set(
      key,
      request('/api/catalog', 'POST', body)
        .then((data) => data.items)
        .catch((error) => {
          cache.delete(key);
          throw error;
        }),
    );
  }
  return cache.get(key);
}

// Keep the complete list in memory. Render a few extra rows for Tab and
// preserve the focused control even when a pointer scrolls it out of view.
function virtualList(view, height, create) {
  const pad = document.createElement('div');
  pad.className = 'list-space';
  view.replaceChildren(pad);
  let data = [],
    size = 0;
  const mounted = new Map();
  function draw() {
    const start = Math.max(0, Math.floor(view.scrollTop / size) - 3);
    const end = Math.min(data.length, Math.ceil((view.scrollTop + view.clientHeight) / size) + 3);
    for (const [i, node] of mounted) {
      if ((i < start || i >= end) && !node.contains(document.activeElement)) {
        node.remove();
        mounted.delete(i);
      }
    }
    let next = null;
    for (let i = end - 1; i >= start; i--) {
      let node = mounted.get(i);
      if (!node) {
        node = create(data[i], i);
        node.style.top = i * size + 'px';
        node.style.height = size + 'px';
        pad.insertBefore(node, next);
        mounted.set(i, node);
      }
      next = node;
    }
  }
  function update(list, reset = false) {
    const previous = size;
    size = height();
    const top = reset ? 0 : (view.scrollTop * size) / (previous || size);
    if (list !== data || previous !== size) {
      data = list;
      for (const [i, node] of mounted) {
        if (node.contains(document.activeElement) && node.item === data[i]) {
          node.style.top = i * size + 'px';
          node.style.height = size + 'px';
        } else {
          node.remove();
          mounted.delete(i);
        }
      }
      pad.style.height = data.length * size + 'px';
    }
    view.scrollTop = top;
    draw();
  }
  function reveal(index) {
    const top = index * size;
    if (top < view.scrollTop) view.scrollTop = top;
    else if (top + size > view.scrollTop + view.clientHeight) view.scrollTop = top + size - view.clientHeight;
    draw();
    return mounted.get(index);
  }
  view.onscroll = draw;
  return { update, reveal, resize: () => update(data), get: (i) => mounted.get(i) };
}

const catalogIndexes = new WeakMap();
function matching(items, name) {
  if (!name) return;
  let index = catalogIndexes.get(items);
  if (!index) {
    const exact = new Map(),
      folded = new Map();
    for (const item of items) {
      exact.set(item.name, item);
      const key = item.name.toLowerCase();
      folded.set(key, folded.has(key) ? null : item);
    }
    index = { exact, folded };
    catalogIndexes.set(items, index);
  }
  return index.exact.get(name) || index.folded.get(name.toLowerCase());
}

function setList(list, items) {
  list.items = items;
}

function typeFamily(type) {
  const name = type?.toLowerCase().split('(')[0].trim();
  if (!name) return;
  if (
    /^(smallint|integer|int\d*|tinyint|bigint|number|decimal|numeric|money|float\d*|real|double precision|double|long)$/.test(
      name,
    )
  )
    return 'number';
  if (/^(n?varchar2?|n?char|character varying|character|text|ntext|n?clob|string)$/.test(name)) return 'text';
  if (/^(date|datetime2?|datetimeoffset|smalldatetime|time|timestamp.*)$/.test(name)) return 'date';
  if (/^(boolean|bit|bool)$/.test(name)) return 'boolean';
  if (/^(varbinary|blob|bytea|binary|raw)$/.test(name)) return 'binary';
}

// One listbox per editor, so a wide table does not duplicate the catalog for every column.
function initCatalogPicker() {
  const root = $('mappings');
  const popup = document.createElement('div');
  popup.id = 'catalog-choices';
  popup.setAttribute('role', 'listbox');
  popup.hidden = true;
  $('fields').append(popup);
  let owner,
    active = -1;
  const close = () => {
    if (owner) {
      owner.setAttribute('aria-expanded', 'false');
      owner.removeAttribute('aria-activedescendant');
    }
    owner = null;
    popup.hidden = true;
    active = -1;
  };
  let choices = [];
  const menu = virtualList(
    popup,
    () => 36,
    (item, i) => {
      const option = document.createElement('div');
      option.setAttribute('role', 'option');
      option.setAttribute('aria-posinset', i + 1);
      option.setAttribute('aria-setsize', choices.length);
      option.setAttribute('aria-selected', i === active);
      option.id = 'catalog-option-' + i;
      option.dataset.value = item.name;
      option.textContent = item.name;
      option.title = item.name;
      if (item.data_type) {
        const detail = document.createElement('small');
        detail.textContent = item.data_type;
        option.append(detail);
      }
      return option;
    },
  );
  function highlight(index) {
    menu.get(active)?.setAttribute('aria-selected', 'false');
    active = index;
    const option = menu.reveal(index);
    option.setAttribute('aria-selected', 'true');
    owner.setAttribute('aria-activedescendant', option.id);
  }
  function show(input, filter = '') {
    close();
    const list = $(input.dataset.choices);
    const term = filter.toLowerCase();
    choices = (list.items || []).filter((o) => o.name.toLowerCase().includes(term));
    if (!choices.length) return;
    owner = input;
    owner.setAttribute('aria-expanded', 'true');
    const scrollTop = $('fields').scrollTop;
    $('fields').onscroll = () => {
      if ($('fields').scrollTop !== scrollTop) close();
    };
    const rect = input.getBoundingClientRect();
    const width = Math.min(innerWidth - 24, Math.max(220, rect.width));
    const up = innerHeight - rect.bottom < 235 && rect.top > innerHeight - rect.bottom;
    Object.assign(popup.style, {
      left: Math.min(rect.left, innerWidth - width - 12) + 'px',
      width: width + 'px',
      bottom: up ? innerHeight - rect.top + 5 + 'px' : 'auto',
      top: up ? 'auto' : rect.bottom + 5 + 'px',
      maxHeight: Math.min(230, (up ? rect.top : innerHeight - rect.bottom) - 12) + 'px',
    });
    popup.hidden = false;
    menu.update(choices, true);
  }
  const choose = (option) => {
    const input = owner;
    close();
    if (!input) return;
    if (input.value === option.dataset.value) {
      input.blur();
      return;
    }
    input.value = option.dataset.value;
    input.dispatchEvent(new Event('input', { bubbles: true }));
    input.dispatchEvent(new Event('change', { bubbles: true }));
    close();
  };
  root.addEventListener('click', ({ target }) => {
    if (target.dataset.choices) show(target);
  });
  root.addEventListener('input', ({ target }) => {
    if (target.dataset.choices) show(target, target.value);
  });
  root.addEventListener('keydown', (event) => {
    const input = event.target;
    if (!input.dataset.choices) return;
    if (event.key === 'ArrowDown' || event.key === 'ArrowUp') {
      event.preventDefault();
      if (!owner) show(input);
      if (!owner) return;
      const size = choices.length;
      highlight(event.key === 'ArrowDown' ? (active + 1) % size : active <= 0 ? size - 1 : active - 1);
    } else if (owner && event.key === 'Enter') {
      event.preventDefault();
      if (active >= 0 || choices.length === 1) choose(menu.get(Math.max(0, active)));
      else input.blur();
    } else if (owner && event.key === 'Escape') {
      event.preventDefault();
      close();
    }
  });
  root.addEventListener(
    'scroll',
    (event) => {
      if (event.target.classList.contains('column-rows')) close();
    },
    true,
  );
  const exit = (event) => {
    const expanded = root.querySelector('.expanded');
    if (expanded) {
      if (event.type === 'cancel') event.preventDefault();
      expanded.querySelector('.expand-map').click();
    }
  };
  $('drawer').addEventListener('cancel', exit);
  $('editor').addEventListener('invalid', exit, true);
  popup.onmousedown = (event) => event.preventDefault();
  popup.onclick = (event) => {
    const option = event.target.closest('[role=option]');
    if (option) choose(option);
  };
  root.addEventListener('focusout', close);
  $('drawer').addEventListener(
    'close',
    () => {
      $('drawer').removeEventListener('cancel', exit);
      $('editor').removeEventListener('invalid', exit, true);
      $('fields').onscroll = null;
      close();
    },
    { once: true },
  );
}

// Use saved metadata only. No sample values or credentials enter this view.
function sensitiveName(name) {
  const normalized = name.replace(/([a-z])([A-Z])/g, '$1_$2').toLowerCase();
  return /(^|[^a-z0-9])(e_?mail|phone|mobile|telephone|telefon|iban|ssn|tckn|tc_?kimlik|password|passwd|parola|token|api_?key|credit_?card|card_?(no|number)|account_?(no|number)|passport|birth_?date|dob)([^a-z0-9]|$)/.test(normalized);
}

function savedLineage(jobs, jobId) {
  const edges = new Map();
  const node = (db, schema, name) => JSON.stringify([db, schema || '', name]);
  const label = (key) => JSON.parse(key).filter(Boolean).join('.');
  const roots = [];
  for (const job of jobs) {
    for (const map of job.mappings || []) {
      const source = node(job.source_db_id, map.source_namespace, map.source_name);
      const target = node(job.target_db_id, map.target_namespace, map.target_name);
      const edge = { job, map, source, target };
      if (!edges.has(source)) edges.set(source, []);
      edges.get(source).push(edge);
      if (job.job_id === jobId) roots.push(edge);
    }
  }
  if (!roots.length) return '';
  const seen = new Set(), queue = roots.slice(), lines = [];
  for (const edge of queue) {
    if (seen.has(edge)) continue;
    seen.add(edge);
    const { job, map, source, target } = edge;
    const masks = new Map((map.masking_rules || []).map(rule => [rule.column, rule.strategy]));
    const renames = Object.entries(map.column_renames || {});
    const columns = new Set([...(map.mapped_columns || []), ...renames.map(pair => pair[1]), ...masks.keys()]);
    const fields = Array.from(columns, column => {
      const from = renames.find(pair => pair[1] === column)?.[0] || column;
      return from + ' → ' + column + (masks.has(column) ? ' [' + masks.get(column) + ']' : '');
    });
    if (!map.drop_unmapped_columns || !map.mapped_columns?.length) fields.push('Other fields may pass through');
    const next = edges.get(target) || [];
    const loop = next.some(candidate => roots.includes(candidate));
    lines.push('<li><strong>' + safe(job.job_id) + '</strong> · ' + safe(label(source)) + ' → ' +
      safe(label(target)) + (loop ? ' · Possible return path' : '') +
      '<p>' + safe(fields.join(' · ')) + '</p></li>');
    for (const candidate of next) if (!seen.has(candidate)) queue.push(candidate);
  }
  return '<details class="lineage"><summary>Data lineage · ' + lines.length +
    ' saved mappings</summary><p>Downstream paths use exact database, schema and table names in the visible workspace. Includes disabled pipelines.</p><ol>' +
    lines.join('') + '</ol></details>';
}

function mappingFields(m = {}) {
  const uid = 'map-' + ++mappingIndex;
  const selector = (side) => {
    const label = side === 'source' ? 'Source' : 'Target';
    const prefix = uid + '-' + side;
    return `<div class="catalog-side" data-side="${side}">
      <strong>${icon('db')}${label}</strong>
      ${field(label + ' schema', side + '_namespace', m[side + '_namespace'], 'text', 'autocomplete="off" role="combobox" aria-autocomplete="list" aria-expanded="false" aria-controls="catalog-choices" data-choices="' + prefix + '-schemas" placeholder="Choose schema"')}
      <datalist id="${prefix}-schemas"></datalist>
      ${field(label + ' table / collection', side + '_name', m[side + '_name'], 'text', 'required autocomplete="off" role="combobox" aria-autocomplete="list" aria-expanded="false" aria-controls="catalog-choices" data-choices="' + prefix + '-tables" placeholder="Choose or type a name"')}
      <datalist id="${prefix}-tables"></datalist>
      <datalist id="${prefix}-columns"></datalist>
      <small role="status"></small></div>`;
  };
  return `<fieldset id="${uid}" class="table-map"><legend>Table mapping</legend>
    <div class="fieldset">${selector('source')}${selector('target')}</div>
    <section class="mapping-panel">
    <div class="map-tools">
      <strong>Column mapping</strong><span class="column-count" role="status"></span>
      <span class="grow"></span>
      <button type="button" class="auto-map">${icon('refresh')}Auto-map</button>
      <button type="button" class="expand-map" aria-pressed="false">Full screen</button>
    </div>
    <div class="table-route"></div>
    <div class="map-stats"></div>
    <div class="map-search">
      <input type="search" aria-label="Search source and target columns" placeholder="Search columns…" autocomplete="off">
      <select aria-label="Filter columns" class="column-filter"></select>
      <button type="button" class="bulk-mode" aria-pressed="false">Bulk mask</button>
    </div>
    <div class="bulk-tools" hidden>
      <label class="check"><input type="checkbox" class="select-results">Select results</label>
      <span class="selection-count"></span>
      <select aria-label="Bulk masking strategy">${options(masks, 'redact')}</select>
      <button type="button" class="apply-mask">Apply mask</button>
    </div>
    <div class="column-grid column-labels" aria-hidden="true"><span>Key</span><span>Source column</span><span></span><span>Target column</span><span>Masking</span></div>
    <div class="column-rows" tabindex="0" role="region" aria-label="Column mappings"></div>
    <p class="map-empty"></p>
    <div class="map-tools"><button type="button" class="add-column">${icon('plus')}Add column</button>
    <span class="grow"></span>${check('Schema evolution', 'evolve', m.schema_evolution)}</div>
    </section>
    <div class="map-tools map-footer">${check('Only copy listed columns', 'only', m.drop_unmapped_columns)}
    <span class="grow"></span><button type="button" class="plain" data-action="removeMap">Remove mapping</button></div></fieldset>`;
}

function initMapping(el, old = {}) {
  const form = $('editor').elements;
  const find = (selector) => el.querySelector(selector);
  const rows = find('.column-rows');
  const only = find('[name=only]');
  const base = dialogState;
  const state = { old, only, edited: false, source: [], target: [] };
  base.maps.set(el, state);
  const sides = {};
  for (const side of ['source', 'target']) {
    const block = find('[data-side=' + side + ']');
    sides[side] = {
      schema: find('[name=' + side + '_namespace]'),
      table: find('[name=' + side + '_name]'),
      schemas: $(el.id + '-' + side + '-schemas'),
      tables: $(el.id + '-' + side + '-tables'),
      columns: $(el.id + '-' + side + '-columns'),
      status: block.querySelector('small'),
      version: 0,
    };
  }
  const source = sides.source,
    target = sides.target;
  let followName = !old.target_name;
  const column = (row, side) => row.querySelector('[name=' + side + '_column]');
  const records = [],
    selected = new Set();
  const search = find('.map-search input'),
    filter = find('.column-filter'),
    bulk = find('.bulk-tools'),
    selectAll = find('.select-results');
  const labels = {
    all: 'All columns',
    unmatched: 'Unmatched',
    warning: 'Type warnings',
    edited: 'Edited',
    masked: 'Masked',
    sensitive: 'Sensitive candidates',
    unprotected: 'Candidates without a mask',
    key: 'Primary keys',
  };
  for (const [id, label] of Object.entries(labels)) filter.add(new Option(label, id));
  const stats = find('.map-stats');
  for (const id of ['unprotected', 'sensitive', 'unmatched', 'warning', 'masked', 'key', 'edited']) {
    const button = document.createElement('button');
    button.type = 'button';
    button.dataset.filter = id;
    button.onclick = () => {
      filter.value = filter.value === id ? 'all' : id;
      filter.onchange();
    };
    stats.append(button);
  }
  let results = [];
  const grid = virtualList(rows, () => (matchMedia('(max-width:680px)').matches ? 190 : 73), renderRow);
  const observer = new ResizeObserver(() => grid.resize());
  observer.observe(rows);
  state.dispose = () => observer.disconnect();
  $('drawer').addEventListener('close', state.dispose, { once: true });
  function describe(item) {
    const left = matching(state.source, item.from),
      right = matching(state.target, item.to);
    item.left = left?.data_type;
    item.right = right?.data_type;
    item.unmatched =
      !item.from || !item.to || (state.source.length > 0 && !left) || (state.target.length > 0 && !right);
    const a = typeFamily(item.left),
      b = typeFamily(item.right);
    item.warning = !!(a && b && a !== b);
    item.masked = !!item.mask;
    item.sensitive = sensitiveName(item.from) || sensitiveName(item.to);
    item.unprotected = item.sensitive && !item.masked;
  }
  function updateSelection() {
    const count = selected.size;
    selectAll.checked = !!count && count === results.length;
    selectAll.indeterminate = count > 0 && count < results.length;
    selectAll.disabled = !results.length;
    find('.selection-count').textContent = count + ' selected';
    find('.apply-mask').disabled = !count;
  }
  function summary(reset = false, editing = false) {
    const term = search.value.trim().toLowerCase();
    const counts = {};
    for (const key of Object.keys(labels)) counts[key] = 0;
    const previous = results;
    results = records.filter((item) => {
      if (term && !item.from.toLowerCase().includes(term) && !item.to.toLowerCase().includes(term))
        return false;
      counts.all++;
      for (const key in counts) if (item[key]) counts[key]++;
      return filter.value === 'all' || item[filter.value];
    });
    for (const option of filter.options)
      option.textContent = labels[option.value] + ' (' + counts[option.value] + ')';
    const count = records.length;
    stats.hidden = count < 20 && !counts.sensitive && filter.value === 'all';
    for (const button of stats.children) {
      const id = button.dataset.filter;
      button.hidden = count < 20 && id !== 'unprotected' && id !== 'sensitive';
      button.textContent = labels[id] + ' · ' + counts[id];
      button.setAttribute('aria-pressed', filter.value === id);
      button.disabled = !counts[id] && filter.value !== id;
    }
    find('.column-count').textContent = count
      ? results.length === count
        ? count
        : results.length + ' / ' + count
      : '';
    find('.map-search').hidden = !count;
    find('.map-empty').hidden = !!results.length;
    find('.map-empty').textContent = count
      ? 'No columns match this search or filter.'
      : 'Choose a source table to load columns, or add a column manually.';
    rows.hidden = !results.length;
    find('.column-labels').hidden = !results.length;
    find('.auto-map').disabled = !state.source.length;
    only.parentElement.hidden = !sqlEngine(dbEngine('target'));
    const path = (s) => [s.schema.value || s.scope, s.table.value].filter(Boolean).join('.') || '…';
    find('.table-route').textContent = path(source) + ' → ' + path(target);
    for (const side of [source, target]) {
      const label = side.schema.parentElement;
      label.firstChild.textContent =
        (side === source ? 'Source' : 'Target') +
        (dbEngine(side === source ? 'source' : 'target') === 'mongodb' ? ' database' : ' schema');
    }
    if (selected.size) {
      const visible = new Set(results);
      for (const item of selected) if (!visible.has(item)) selected.delete(item);
    }
    updateSelection();
    if (editing && previous.length === results.length && previous.every((x, i) => x === results[i])) return;
    grid.update(results, reset);
  }
  function resetFilters() {
    search.value = '';
    filter.value = 'all';
    selected.clear();
  }
  function setBulk(on) {
    selected.clear();
    bulk.hidden = !on;
    el.classList.toggle('selecting', on);
    find('.bulk-mode').setAttribute('aria-pressed', on);
    find('.bulk-mode').textContent = on ? 'Cancel' : 'Bulk mask';
    summary();
    grid.resize();
  }
  search.oninput = filter.onchange = () => {
    selected.clear();
    summary(true);
  };
  search.onkeydown = (e) => {
    if (e.key === 'Enter') e.preventDefault();
  };
  find('.bulk-mode').onclick = () => setBulk(bulk.hidden);
  selectAll.onchange = () => {
    selected.clear();
    if (selectAll.checked) for (const item of results) selected.add(item);
    updateSelection();
    grid.update([...results]);
  };
  find('.apply-mask').onclick = () => {
    const strategy = bulk.querySelector('select').value;
    for (const item of selected) {
      item.mask = strategy;
      item.edited = true;
      describe(item);
    }
    state.edited = true;
    setBulk(false);
  };
  const expand = find('.expand-map');
  function fullscreen(on) {
    el.classList.toggle('expanded', on);
    expand.setAttribute('aria-pressed', on);
    expand.textContent = on ? 'Exit full screen' : 'Full screen';
    grid.resize();
    expand.scrollIntoView({ block: 'nearest' });
  }
  expand.onclick = () => fullscreen(!el.classList.contains('expanded'));
  function addRow(from = '', to = from, key = false, mask = null, automatic = false) {
    const item = {
      from,
      to,
      key,
      mask: mask?.strategy || '',
      originalMask: mask,
      customTarget: !automatic && !!to,
      edited: false,
    };
    describe(item);
    records.push(item);
    return item;
  }
  function renderRow(item, index) {
    const { from, to, key } = item;
    const row = document.createElement('div');
    row.item = item;
    row.className = 'column-grid column-row';
    row.setAttribute('role', 'group');
    row.setAttribute('aria-label', 'Column ' + (index + 1) + ' of ' + results.length);
    const cell = (side, name) => `<label><span>${side === 'source' ? 'Source' : 'Target'} column</span>
      <input aria-label="${side === 'source' ? 'Source' : 'Target'} column" name="${side}_column" value="${safe(name)}" role="combobox" aria-autocomplete="list" aria-expanded="false" aria-controls="catalog-choices" data-choices="${el.id}-${side}-columns" autocomplete="off" placeholder="Column">
      <small></small></label>`;
    row.innerHTML = `<label class="key-cell"><input aria-label="Key column" type="checkbox" name="key" ${key ? 'checked' : ''}><span>Key</span></label>
      ${cell('source', from)}${icon('arrow')}${cell('target', to)}
      <label><span>Masking</span><select name="mask" aria-label="Masking">${options(masks, item.mask)}</select></label>
      <button type="button" class="icon" aria-label="Remove column" title="Remove column mapping">${icon('close')}</button>`;
    const src = column(row, 'source'),
      dst = column(row, 'target');
    function showTypes() {
      src.nextElementSibling.textContent = item.left || '';
      dst.nextElementSibling.textContent =
        (item.warning ? '⚠ ' : '') + (item.right || (state.target.length && item.to ? 'New column' : ''));
      dst.nextElementSibling.title = item.warning
        ? 'Review type conversion from ' + item.left + ' to ' + item.right
        : dst.nextElementSibling.textContent;
      row.classList.toggle('type-warning', item.warning);
    }
    showTypes();
    if (!bulk.hidden) {
      const box = document.createElement('input');
      box.type = 'checkbox';
      box.className = 'bulk-cell';
      box.setAttribute('aria-label', 'Select ' + item.from);
      box.checked = selected.has(item);
      box.onchange = () => {
        if (box.checked) selected.add(item);
        else selected.delete(item);
        updateSelection();
      };
      row.append(box);
    }
    row.oninput = ({ target: input }) => {
      if (!input.name) return;
      state.edited = item.edited = true;
      if (input === dst) item.customTarget = !!dst.value;
      if (input === src && !item.customTarget)
        dst.value = matching(state.target, src.value)?.name || src.value;
      item.from = src.value;
      item.to = dst.value;
      item.key = row.querySelector('[name=key]').checked;
      item.mask = row.querySelector('[name=mask]').value;
      describe(item);
      if (input.hasAttribute('aria-invalid')) {
        input.removeAttribute('aria-invalid');
        $('formError').textContent = '';
      }
      showTypes();
    };
    row.onchange = (event) => {
      if (event.target.name) summary(false, true);
    };
    row.querySelector('button').onclick = () => {
      records.splice(records.indexOf(item), 1);
      state.edited = true;
      if (!only.parentElement.hidden && state.source.length) only.checked = true;
      if (!records.length) {
        resetFilters();
        setBulk(false);
      } else summary();
    };
    return row;
  }
  state.records = records;
  state.invalid = (item, field, message) => {
    const expanded = $('mappings').querySelector('.expanded');
    if (expanded && expanded !== el) expanded.querySelector('.expand-map').click();
    resetFilters();
    summary();
    const row = grid.reveal(records.indexOf(item));
    const input = column(row, field);
    input.focus();
    input.setAttribute('aria-invalid', 'true');
    throw Error(message);
  };
  function clearRows() {
    records.length = 0;
    resetFilters();
    setBulk(false);
  }

  // Offline edits must retain key order, aliases and advanced per-mask options.
  const renamed = Object.entries(old.column_renames || {});
  const inverse = new Map(renamed.map(([src, dst]) => [dst, src]));
  const originalSource = (name) => inverse.get(name) || name;
  const maskByName = new Map((old.masking_rules || []).map((mask) => [mask.column, mask]));
  const keys = old.key_columns || [];
  const present = new Set(renamed.map(([src]) => src));
  const sourceKeys = sqlEngine(dbEngine('source'));
  for (const key of keys) present.add(sourceKeys ? key : originalSource(key));
  for (const name of old.mapped_columns || []) present.add(originalSource(name));
  for (const mask of old.masking_rules || []) present.add(originalSource(mask.column));
  for (const src of present) {
    const dest = Object.hasOwn(old.column_renames || {}, src) ? old.column_renames[src] : src;
    addRow(src, dest, keys.includes(sourceKeys ? src : dest), maskByName.get(dest));
  }

  function autoMap(explicit = false) {
    const sources = records.map((item) => item.from.trim());
    const already = new Set(sources);
    if (sqlEngine(dbEngine('source'))) {
      for (const name of sources) {
        const actual = matching(state.source, name);
        if (actual) already.add(actual.name);
      }
    }
    for (const col of state.source) {
      if (already.has(col.name)) continue;
      if (!explicit && (state.edited || (only.checked && old.mapped_columns?.length))) continue;
      const dest = matching(state.target, col.name)?.name || col.name;
      addRow(
        col.name,
        dest,
        !!col.key_position && (!old.source_name || state.newSource || explicit),
        null,
        true,
      );
    }
    for (const item of records) {
      if (!item.customTarget && item.from) item.to = matching(state.target, item.from)?.name || item.from;
      describe(item);
    }
    if (explicit) state.edited = true;
    summary();
  }
  find('.auto-map').onclick = () => autoMap(true);
  find('.add-column').onclick = () => {
    state.edited = true;
    resetFilters();
    addRow().edited = true;
    summary();
    column(grid.reveal(records.length - 1), 'source').focus();
  };
  only.onchange = () => {
    state.edited = true;
  };
  function syncName() {
    if (!followName || document.activeElement === target.table) return;
    const names = target.tables.items || [];
    const name = matching(names, source.table.value)?.name || source.table.value;
    if (target.table.value !== name) {
      target.table.value = name;
      load('target');
    }
  }
  async function load(side) {
    const controls = sides[side],
      id = form[side].value,
      db = workspace.databases[id];
    const { schema, table, schemas, tables, columns, status } = controls;
    const version = ++controls.version;
    controls.loading = false;
    const active = () =>
      dialogState === base && el.isConnected && $('drawer').open && controls.version === version;
    controls.scope = null;
    state[side] = [];
    for (const item of records) describe(item);
    setList(columns, []);
    summary();
    if (!can('catalog.read') || !sqlEngine(db.engine) && db.engine !== 'mongodb') {
      status.textContent = 'Manual entry';
      return;
    }
    if (!savedConnections.has(db)) {
      status.textContent = 'Save this connection to browse its catalog.';
      return;
    }
    controls.loading = !!table.value;
    status.textContent = 'Loading catalog…';
    try {
      const namespaces = await catalog(id);
      if (!active()) return;
      setList(schemas, namespaces);
      const preferred = { postgres: 'public', mssql: 'dbo', oracle: db.username, mongodb: db.database }[
        db.engine
      ];
      const fallback =
        matching(namespaces, preferred)?.name || (namespaces.length === 1 ? namespaces[0].name : '');
      const scope = schema.value || (controls.manualSchema ? '' : fallback);
      controls.scope = scope;
      if (!scope) {
        status.textContent = namespaces.length + ' schemas';
        return;
      }
      if (!old[side + '_name'] || controls.switched) schema.value = scope;
      else if (!schema.value) schema.placeholder = scope + ' (default)';
      const names = await catalog(id, scope);
      if (!active()) return;
      setList(tables, names);
      if (side === 'target') syncName();
      if (!active()) return;
      if (!table.value) {
        status.textContent = names.length + ' tables / collections';
        return;
      }
      const items = await catalog(id, scope, table.value);
      if (!active()) return;
      state[side] = items;
      setList(columns, items);
      const keyCount = items.filter((c) => c.key_position).length;
      status.textContent = items.length
        ? items.length +
          (items.length === 1 ? ' column' : ' columns') +
          ' · ' +
          keyCount +
          (keyCount === 1 ? ' key field' : ' key fields')
        : side === 'target'
          ? 'No existing columns. Enter target names manually.'
          : 'No visible columns. Enter names manually.';
      autoMap();
    } catch (error) {
      if (active()) status.textContent = error.message + ' Manual entry is available.';
    } finally {
      if (active()) controls.loading = false;
    }
  }
  state.pending = () => source.loading || target.loading;
  state.reload = (side) => {
    const c = sides[side];
    c.schema.value = '';
    c.manualSchema = false;
    c.switched = true;
    if (side === 'target') state.targetChanged = true;
    setList(c.schemas, []);
    setList(c.tables, []);
    if (side === 'source') {
      c.table.value = '';
      if (followName) {
        target.table.value = '';
        load('target');
      }
      clearRows();
      state.newSource = true;
      state.edited = false;
      only.checked = false;
      state.lastSource = '';
    }
    load(side);
  };
  for (const side of ['source', 'target']) {
    const c = sides[side];
    const changeTable = () => {
      if (side === 'source') {
        if (c.table.value !== state.lastSource) {
          clearRows();
          state.edited = false;
          state.newSource = true;
          only.checked = false;
        }
        state.lastSource = c.table.value;
        syncName();
      } else {
        followName = !c.table.value;
        state.targetChanged = true;
      }
      load(side);
    };
    c.schema.onchange = () => {
      c.manualSchema = true;
      setList(c.tables, []);
      if (side === 'source') {
        c.table.value = '';
        changeTable();
      } else {
        state.targetChanged = true;
        load(side);
      }
    };
    c.table.onchange = changeTable;
    for (const input of [c.schema, c.table]) {
      input.oninput = () => {
        c.version++;
        c.loading = false;
        if (input === target.table) followName = !input.value;
      };
    }
  }
  state.lastSource = source.table.value;
  load('source');
  load('target');
}

function readMapping(el) {
  const state = dialogState.maps.get(el);
  if (state.pending()) throw Error('Loading columns. Wait for the catalog to finish, then apply changes.');
  const { old, records, only } = state;
  const val = (name) => el.querySelector('[name=' + name + ']').value.trim();
  const mapping = {
    ...old,
    source_namespace: val('source_namespace') || null,
    source_name: val('source_name'),
    target_namespace: val('target_namespace') || null,
    target_name: val('target_name'),
    schema_evolution: el.querySelector('[name=evolve]').checked,
  };
  if (old.source_name && !state.newSource && !state.edited && !state.targetChanged) return mapping;
  const names = new Set(),
    targets = new Set(),
    renames = [],
    rules = [],
    keys = [];
  for (const row of records) {
    const from = row.from.trim(),
      to = row.to.trim() || from;
    if (!from && !to && !row.mask && !row.key) continue;
    if (!from) state.invalid(row, 'source', 'Choose a source column for every mapping.');
    if (names.has(from) || targets.has(to))
      state.invalid(
        row,
        names.has(from) ? 'source' : 'target',
        'Each source and target column must be unique.',
      );
    names.add(from);
    targets.add(to);
    if (from !== to) renames.push([from, to]);
    if (row.key) keys.push(sqlEngine(dbEngine('source')) ? from : to);
    const strategy = row.mask;
    if (strategy)
      rules.push({
        ...(row.originalMask?.strategy === strategy ? row.originalMask : {}),
        column: to,
        strategy,
      });
  }
  if (only.checked && !targets.size) throw Error('Select at least one column to copy.');
  const original = new Map(
    (state.newSource ? [] : old.key_columns || []).map((name, index) => [name, index]),
  );
  const rank = (k) => original.get(k) ?? original.size + (matching(state.source, k)?.key_position || 10000);
  keys.sort((a, b) => rank(a) - rank(b));
  return {
    ...mapping,
    key_columns: keys,
    column_renames: Object.fromEntries(renames),
    mapped_columns: [...targets],
    drop_unmapped_columns: only.checked,
    masking_rules: rules,
  };
}
