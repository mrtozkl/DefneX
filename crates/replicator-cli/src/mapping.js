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

function matching(items, name) {
  if (!name) return;
  const exact = items.find((i) => i.name === name);
  if (exact) return exact;
  const similar = items.filter((i) => i.name.toLowerCase() === name.toLowerCase());
  if (similar.length === 1) return similar[0];
}

function setList(list, items) {
  list.replaceChildren(...items.map((i) => new Option(i.data_type || i.name, i.name)));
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
  function highlight(index) {
    if (active >= 0) popup.children[active]?.setAttribute('aria-selected', 'false');
    active = index;
    const option = popup.children[active];
    option.setAttribute('aria-selected', 'true');
    owner.setAttribute('aria-activedescendant', option.id);
    option.scrollIntoView({ block: 'nearest' });
  }
  function show(input, filter = '') {
    close();
    const list = $(input.dataset.choices);
    const term = filter.toLowerCase();
    const matches = Array.from(list.options).filter((o) => o.value.toLowerCase().includes(term));
    if (!matches.length) return;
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
    popup.replaceChildren(
      ...matches.map((item, i) => {
        const option = document.createElement('div');
        option.setAttribute('role', 'option');
        option.id = 'catalog-option-' + i;
        option.dataset.value = item.value;
        option.textContent = item.value;
        if (item.label !== item.value) {
          const detail = document.createElement('small');
          detail.textContent = item.label;
          option.append(detail);
        }
        return option;
      }),
    );
    popup.hidden = false;
    popup.scrollTop = 0;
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
      const size = popup.children.length;
      highlight(event.key === 'ArrowDown' ? (active + 1) % size : active <= 0 ? size - 1 : active - 1);
    } else if (owner && event.key === 'Enter') {
      event.preventDefault();
      if (active >= 0 || popup.children.length === 1) choose(popup.children[Math.max(0, active)]);
      else input.blur();
    } else if (owner && event.key === 'Escape') {
      event.preventDefault();
      close();
    }
  });
  popup.onmousedown = (event) => event.preventDefault();
  popup.onclick = (event) => {
    const option = event.target.closest('[role=option]');
    if (option) choose(option);
  };
  root.addEventListener('focusout', close);
  $('drawer').addEventListener(
    'close',
    () => {
      $('fields').onscroll = null;
      close();
    },
    { once: true },
  );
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
    <div class="map-tools"><strong>Column mapping</strong><span class="column-count"></span>
    <span class="grow"></span><button type="button" class="auto-map">${icon('refresh')}Auto-map</button></div>
    <div class="column-grid column-labels" aria-hidden="true"><span>Key</span><span>Source column</span><span></span><span>Target column</span><span>Masking</span></div>
    <div class="column-rows"></div>
    <p class="map-empty">Choose a source table to load columns, or add a column manually.</p>
    <div class="map-tools"><button type="button" class="add-column">${icon('plus')}Add column</button>
    <span class="grow"></span>${check('Schema evolution', 'evolve', m.schema_evolution)}</div>
    <div class="map-tools map-footer">${check('Only copy listed columns', 'only', m.drop_unmapped_columns)}
    <span class="grow"></span><button type="button" class="plain" data-action="removeMap">Remove mapping</button></div></fieldset>`;
}

function initMapping(el, old = {}) {
  const form = $('editor').elements;
  const find = (selector) => el.querySelector(selector);
  const rows = find('.column-rows');
  const only = find('[name=only]');
  const list = (side) =>
    Array.from(rows.children, (row) => row.querySelector('[name=' + side + '_column]').value.trim());
  const base = dialogState;
  const state = { old, rows, only, edited: false, source: [], target: [] };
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
  function summary() {
    const count = rows.childElementCount;
    find('.column-count').textContent = count || '';
    find('.map-empty').hidden = !!count;
    find('.column-labels').hidden = !count;
    find('.auto-map').disabled = !state.source.length;
    only.parentElement.hidden = !sqlEngine(dbEngine('target'));
    for (const side of [source, target]) {
      const label = side.schema.parentElement;
      label.firstChild.textContent =
        (side === source ? 'Source' : 'Target') +
        (dbEngine(side === source ? 'source' : 'target') === 'mongodb' ? ' database' : ' schema');
    }
  }
  function describe(row) {
    const src = column(row, 'source'),
      dst = column(row, 'target');
    const left = matching(state.source, src.value),
      right = matching(state.target, dst.value);
    const show = (input, type) => {
      input.nextElementSibling.textContent = type || '';
    };
    show(src, left?.data_type);
    show(dst, right?.data_type || (state.target.length && dst.value ? 'New column' : ''));
  }
  function addRow(from = '', to = from, key = false, mask = null, automatic = false) {
    const row = document.createElement('div');
    row.className = 'column-grid column-row';
    const cell = (side, name) => `<label><span>${side === 'source' ? 'Source' : 'Target'} column</span>
      <input aria-label="${side === 'source' ? 'Source' : 'Target'} column" name="${side}_column" value="${safe(name)}" role="combobox" aria-autocomplete="list" aria-expanded="false" aria-controls="catalog-choices" data-choices="${el.id}-${side}-columns" autocomplete="off" placeholder="Column">
      <small></small></label>`;
    row.innerHTML = `<label class="key-cell"><input aria-label="Key column" type="checkbox" name="key" ${key ? 'checked' : ''}><span>Key</span></label>
      ${cell('source', from)}${icon('arrow')}${cell('target', to)}
      <label><span>Masking</span><select name="mask" aria-label="Masking">${options(masks, mask?.strategy || '')}</select></label>
      <button type="button" class="icon" aria-label="Remove column" title="Remove column mapping">${icon('close')}</button>`;
    row.originalMask = mask;
    row.customTarget = !automatic && !!to;
    const src = column(row, 'source'),
      dst = column(row, 'target');
    row.oninput = (event) => {
      state.edited = true;
      if (event.target === dst) row.customTarget = !!dst.value;
      if (event.target === src && !row.customTarget)
        dst.value = matching(state.target, src.value)?.name || src.value;
      if (event.target === src || event.target === dst) describe(row);
    };
    row.querySelector('button').onclick = () => {
      row.remove();
      state.edited = true;
      if (!only.parentElement.hidden && state.source.length) only.checked = true;
      summary();
    };
    rows.append(row);
    describe(row);
    return row;
  }

  // Offline edits must retain key order, aliases and advanced per-mask options.
  const renamed = Object.entries(old.column_renames || {});
  const originalSource = (name) => renamed.find(([, dest]) => dest === name)?.[0] || name;
  const keys = old.key_columns || [];
  const present = new Set(renamed.map(([src]) => src));
  const sourceKeys = sqlEngine(dbEngine('source'));
  for (const key of keys) present.add(sourceKeys ? key : originalSource(key));
  for (const name of old.mapped_columns || []) present.add(originalSource(name));
  for (const mask of old.masking_rules || []) present.add(originalSource(mask.column));
  for (const src of present) {
    const dest = Object.hasOwn(old.column_renames || {}, src) ? old.column_renames[src] : src;
    addRow(
      src,
      dest,
      keys.includes(sourceKeys ? src : dest),
      old.masking_rules?.find((m) => m.column === dest),
    );
  }

  function autoMap(explicit = false) {
    const sources = list('source');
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
    for (const row of rows.children) {
      const src = column(row, 'source'),
        dst = column(row, 'target');
      if (!row.customTarget && src.value) dst.value = matching(state.target, src.value)?.name || src.value;
      describe(row);
    }
    if (explicit) state.edited = true;
    summary();
  }
  find('.auto-map').onclick = () => autoMap(true);
  find('.add-column').onclick = () => {
    state.edited = true;
    const row = addRow();
    summary();
    column(row, 'source').focus();
  };
  only.onchange = () => {
    state.edited = true;
  };
  function syncName() {
    if (!followName || document.activeElement === target.table) return;
    const names = Array.from(target.tables.options, (o) => ({ name: o.value }));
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
    state[side] = [];
    setList(columns, []);
    summary();
    if (!sqlEngine(db.engine) && db.engine !== 'mongodb') {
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
      rows.replaceChildren();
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
          rows.replaceChildren();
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
  const { old, rows, only } = state;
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
  for (const row of rows.children) {
    const get = (name) => row.querySelector('[name=' + name + ']');
    const from = get('source_column').value.trim(),
      to = get('target_column').value.trim() || from;
    if (!from && !to && !get('mask').value && !get('key').checked) continue;
    if (!from) throw Error('Choose a source column for every mapping.');
    if (names.has(from) || targets.has(to)) throw Error('Each source and target column must be unique.');
    names.add(from);
    targets.add(to);
    if (from !== to) renames.push([from, to]);
    if (get('key').checked) keys.push(sqlEngine(dbEngine('source')) ? from : to);
    const strategy = get('mask').value;
    if (strategy)
      rules.push({
        ...(row.originalMask?.strategy === strategy ? row.originalMask : {}),
        column: to,
        strategy,
      });
  }
  if (only.checked && !targets.size) throw Error('Select at least one column to copy.');
  const original = state.newSource ? [] : old.key_columns || [];
  const rank = (k) =>
    original.includes(k)
      ? original.indexOf(k)
      : original.length + (matching(state.source, k)?.key_position || 10000);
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
