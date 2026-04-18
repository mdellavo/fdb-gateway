'use strict';

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

const $ = id => document.getElementById(id);

/** Encode a UTF-8 string to base64 (proto3 JSON bytes format). */
function strToBase64(s) {
  return btoa(unescape(encodeURIComponent(s)));
}

/** Decode base64 to UTF-8 string, falling back to hex if binary. */
function base64ToStr(b64) {
  try {
    const bin = atob(b64);
    const bytes = Uint8Array.from(bin, c => c.charCodeAt(0));
    // If all printable ASCII, show as string; otherwise hex.
    const isPrintable = bytes.every(b => b >= 0x20 && b < 0x7f);
    if (isPrintable) return '"' + new TextDecoder().decode(bytes) + '"';
    return '0x' + Array.from(bytes).map(b => b.toString(16).padStart(2,'0')).join('');
  } catch {
    return b64;
  }
}

/** Recursively decode base64 byte fields in a response object for display. */
function decodeBytes(obj, depth = 0) {
  if (depth > 10 || obj === null || typeof obj !== 'object') return obj;
  if (Array.isArray(obj)) return obj.map(v => decodeBytes(v, depth + 1));
  const out = {};
  for (const [k, v] of Object.entries(obj)) {
    if (typeof v === 'string' && /^[A-Za-z0-9+/]+=*$/.test(v) && v.length > 0) {
      // Heuristic: field name hints at bytes
      const byteFields = ['packed','value','versionstamp','mapper','param'];
      if (byteFields.includes(k)) {
        out[k] = base64ToStr(v) + ' (base64: ' + v + ')';
        continue;
      }
    }
    out[k] = decodeBytes(v, depth + 1);
  }
  return out;
}

function syntaxHighlight(json) {
  return json
    .replace(/("(\\u[a-zA-Z0-9]{4}|\\[^u]|[^\\"])*"(\s*:)?|\b(true|false|null)\b|-?\d+(?:\.\d*)?(?:[eE][+-]?\d+)?)/g, match => {
      if (/^"/.test(match)) {
        if (/:$/.test(match)) return `<span class="json-key">${match}</span>`;
        return `<span class="json-str">${match}</span>`;
      }
      if (/true|false/.test(match)) return `<span class="json-bool">${match}</span>`;
      if (/null/.test(match))       return `<span class="json-null">${match}</span>`;
      return `<span class="json-num">${match}</span>`;
    });
}

function renderJSON(obj) {
  return syntaxHighlight(JSON.stringify(obj, null, 2));
}

function setBadge(type, text) {
  const b = $('status-badge');
  b.className = 'badge ' + type;
  b.textContent = text;
}

function setOutput(html, badgeType, badgeText) {
  $('result-output').innerHTML = html;
  setBadge(badgeType, badgeText);
}

// ---------------------------------------------------------------------------
// Key / value helpers
// ---------------------------------------------------------------------------

/** Build a Key object from a user-entered plain-text string. */
function keyObj(text) {
  return { packed: strToBase64(text) };
}

// ---------------------------------------------------------------------------
// Operation definitions
// ---------------------------------------------------------------------------

const OPS = [
  // ---- Ping ------------------------------------------------------------------
  {
    name: 'Ping',
    label: 'Ping',
    fields: () => `
      <div class="field-group">
        <label>Timestamp <span class="sub-label">(sent_at — seconds, auto-filled)</span></label>
        <input id="f-sent-at" type="number" step="0.001" value="${(performance.now()/1000).toFixed(3)}">
      </div>`,
    build: () => ({ sentAt: parseFloat($('f-sent-at').value || 0) }),
    streaming: false,
  },

  // ---- Transaction lifecycle ------------------------------------------------
  {
    name: 'BeginTransaction',
    label: 'Begin Transaction',
    fields: () => `
      <div class="field-group">
        <label>Tenant Name <span class="sub-label">(leave empty for root keyspace)</span></label>
        <input id="f-tenant" type="text" placeholder="">
      </div>`,
    build: () => ({ tenantName: $('f-tenant').value }),
    streaming: false,
  },
  {
    name: 'Commit',
    label: 'Commit',
    fields: () => txIdField(),
    build: () => ({ transactionId: $('f-txid').value }),
    streaming: false,
  },
  {
    name: 'Rollback',
    label: 'Rollback',
    fields: () => txIdField(),
    build: () => ({ transactionId: $('f-txid').value }),
    streaming: false,
  },
  {
    name: 'GetReadVersion',
    label: 'Get Read Version',
    fields: () => txIdField(),
    build: () => ({ transactionId: $('f-txid').value }),
    streaming: false,
  },
  {
    name: 'SetReadVersion',
    label: 'Set Read Version',
    fields: () => txIdField() + `
      <div class="field-group">
        <label>Version</label>
        <input id="f-version" type="number" placeholder="e.g. 1234567890">
      </div>`,
    build: () => ({ transactionId: $('f-txid').value, version: parseInt($('f-version').value, 10) }),
    streaming: false,
  },

  // ---- Data operations -------------------------------------------------------
  {
    name: 'Get',
    label: 'Get',
    fields: () => txIdField() + `
      <div class="field-group">
        <label>Keys <span class="sub-label">(one plain-text key per line)</span></label>
        <textarea id="f-keys" placeholder="mykey&#10;another/key"></textarea>
      </div>
      <div class="field-group">` + snapshotField() + `</div>`,
    build: () => ({
      transactionId: $('f-txid').value,
      keys: linesOf('f-keys').map(k => keyObj(k)),
      snapshot: $('f-snapshot').checked,
    }),
    streaming: false,
  },
  {
    name: 'Set',
    label: 'Set',
    fields: () => txIdField() + `
      <div class="field-group">
        <label>Entries <span class="sub-label">(one "key=value" per line)</span></label>
        <textarea id="f-entries" placeholder="mykey=hello&#10;counter=0"></textarea>
      </div>`,
    build: () => ({
      transactionId: $('f-txid').value,
      entries: linesOf('f-entries').map(line => {
        const eq = line.indexOf('=');
        const k = eq >= 0 ? line.slice(0, eq) : line;
        const v = eq >= 0 ? line.slice(eq + 1) : '';
        return { key: keyObj(k), value: strToBase64(v) };
      }),
    }),
    streaming: false,
  },
  {
    name: 'Delete',
    label: 'Delete',
    fields: () => txIdField() + `
      <div class="field-group">
        <label>Keys <span class="sub-label">(one per line)</span></label>
        <textarea id="f-keys" placeholder="mykey"></textarea>
      </div>`,
    build: () => ({
      transactionId: $('f-txid').value,
      keys: linesOf('f-keys').map(k => keyObj(k)),
    }),
    streaming: false,
  },
  {
    name: 'ClearRange',
    label: 'Clear Range',
    fields: () => txIdField() + rangeFields(),
    build: () => ({
      transactionId: $('f-txid').value,
      low: keyObj($('f-low').value),
      high: keyObj($('f-high').value),
    }),
    streaming: false,
  },
  {
    name: 'Mutate',
    label: 'Mutate',
    fields: () => txIdField() + `
      <div class="field-group">
        <label>Mutation Type</label>
        <select id="f-mutation-type">
          <option value="ADD">ADD (8-byte little-endian int)</option>
          <option value="BIT_AND">BIT_AND</option>
          <option value="BIT_OR">BIT_OR</option>
          <option value="BIT_XOR">BIT_XOR</option>
          <option value="APPEND_IF_FITS">APPEND_IF_FITS</option>
          <option value="MAX">MAX</option>
          <option value="MIN">MIN</option>
          <option value="BYTE_MIN">BYTE_MIN</option>
          <option value="BYTE_MAX">BYTE_MAX</option>
          <option value="COMPARE_AND_CLEAR">COMPARE_AND_CLEAR</option>
        </select>
      </div>
      <div class="field-group">
        <label>Key</label>
        <input id="f-mut-key" type="text" placeholder="counter">
      </div>
      <div class="field-group">
        <label>Param <span class="sub-label">(plain text, encoded as bytes)</span></label>
        <input id="f-mut-param" type="text" placeholder="operand value">
      </div>`,
    build: () => ({
      transactionId: $('f-txid').value,
      mutationType: $('f-mutation-type').value,
      key: keyObj($('f-mut-key').value),
      param: strToBase64($('f-mut-param').value),
    }),
    streaming: false,
  },

  // ---- Streaming -------------------------------------------------------------
  {
    name: 'GetRange',
    label: 'Get Range (streaming)',
    fields: () => txIdField() + rangeFields() + `
      <div class="field-inline">
        <div class="field-group">
          <label>Limit <span class="sub-label">(0 = none)</span></label>
          <input id="f-limit" type="number" value="0" min="0">
        </div>
        <div class="field-group">
          <label>Page Size <span class="sub-label">(0 = default)</span></label>
          <input id="f-page-size" type="number" value="0" min="0">
        </div>
      </div>
      <div class="field-group">` + snapshotField() + `</div>
      <label class="checkbox-row">
        <input id="f-descending" type="checkbox">
        <span>Descending</span>
      </label>`,
    build: () => ({
      transactionId: $('f-txid').value,
      low: keyObj($('f-low').value),
      high: keyObj($('f-high').value),
      limit: parseInt($('f-limit').value, 10) || 0,
      pageSize: parseInt($('f-page-size').value, 10) || 0,
      descending: $('f-descending').checked,
      snapshot: $('f-snapshot').checked,
    }),
    streaming: true,
  },
  {
    name: 'Watch',
    label: 'Watch (streaming)',
    fields: () => `
      <div class="field-group">
        <label>Key <span class="sub-label">(plain text)</span></label>
        <input id="f-watch-key" type="text" placeholder="mykey">
      </div>
      <div class="field-group">
        <label>Tenant Name <span class="sub-label">(leave empty for root)</span></label>
        <input id="f-watch-tenant" type="text" placeholder="">
      </div>`,
    build: () => ({
      key: keyObj($('f-watch-key').value),
      tenantName: $('f-watch-tenant').value,
    }),
    streaming: true,
  },

  // ---- Pipeline --------------------------------------------------------------
  {
    name: 'ExecutePipeline',
    label: 'Execute Pipeline',
    fields: () => `
      <div class="field-group">
        <label>Tenant Name <span class="sub-label">(leave empty for root)</span></label>
        <input id="f-pipeline-tenant" type="text" placeholder="">
      </div>
      <div class="field-group">
        <label>Commands JSON <span class="sub-label">(array of command objects)</span></label>
        <textarea id="f-pipeline" style="min-height:140px" placeholder='[
  {"set": {"entries": [{"key": {"packed": "<base64>"}, "value": "<base64>"}]}},
  {"get": {"keys": [{"packed": "<base64>"}]}}
]'></textarea>
      </div>`,
    build: () => {
      let commands;
      try { commands = JSON.parse($('f-pipeline').value || '[]'); }
      catch (e) { throw new Error('Invalid JSON in commands: ' + e.message); }
      return { tenantName: $('f-pipeline-tenant').value, commands };
    },
    streaming: false,
  },
];

// ---------------------------------------------------------------------------
// Shared field fragment helpers
// ---------------------------------------------------------------------------

function txIdField() {
  return `
    <div class="field-group">
      <label>Transaction ID</label>
      <input id="f-txid" type="text" placeholder="paste transaction_id here">
    </div>`;
}

function rangeFields() {
  return `
    <div class="field-inline">
      <div class="field-group">
        <label>Low key <span class="sub-label">(inclusive)</span></label>
        <input id="f-low" type="text" placeholder="">
      </div>
      <div class="field-group">
        <label>High key <span class="sub-label">(exclusive)</span></label>
        <input id="f-high" type="text" placeholder="\xff (end)">
      </div>
    </div>`;
}

function snapshotField() {
  return `
    <label class="checkbox-row">
      <input id="f-snapshot" type="checkbox">
      <span>Snapshot read (skip conflict tracking)</span>
    </label>`;
}

function linesOf(id) {
  return $( id).value.split('\n').map(l => l.trim()).filter(Boolean);
}

// ---------------------------------------------------------------------------
// Populate op dropdown
// ---------------------------------------------------------------------------

const opSelect = $('op-select');
const categories = [
  { label: 'Utility',              ops: ['Ping'] },
  { label: 'Transaction Lifecycle',ops: ['BeginTransaction','Commit','Rollback','GetReadVersion','SetReadVersion'] },
  { label: 'Data Operations',      ops: ['Get','Set','Delete','ClearRange','Mutate'] },
  { label: 'Streaming',            ops: ['GetRange','Watch'] },
  { label: 'Pipeline',             ops: ['ExecutePipeline'] },
];

for (const cat of categories) {
  const grp = document.createElement('optgroup');
  grp.label = cat.label;
  for (const name of cat.ops) {
    const op = OPS.find(o => o.name === name);
    if (!op) continue;
    const opt = document.createElement('option');
    opt.value = name;
    opt.textContent = op.label;
    grp.appendChild(opt);
  }
  opSelect.appendChild(grp);
}

// ---------------------------------------------------------------------------
// Render fields on selection change
// ---------------------------------------------------------------------------

function currentOp() {
  return OPS.find(o => o.name === opSelect.value);
}

function renderFields() {
  const op = currentOp();
  const container = $('fields-container');
  if (!op) { container.innerHTML = ''; return; }
  container.innerHTML = `<div class="section-divider"></div>` + op.fields();
}

opSelect.addEventListener('change', renderFields);
renderFields();

// ---------------------------------------------------------------------------
// Active SSE connection (cancel on new send)
// ---------------------------------------------------------------------------

let activeAbort = null;

function cancelStream() {
  if (activeAbort) { activeAbort.abort(); activeAbort = null; }
}

// ---------------------------------------------------------------------------
// Send
// ---------------------------------------------------------------------------

$('send-btn').addEventListener('click', async () => {
  const op = currentOp();
  if (!op) return;

  cancelStream();

  const base = $('server-url').value.replace(/\/$/, '');
  const url  = `${base}/fdb_gateway.v1.FdbGateway/${op.name}`;
  const jwt  = $('jwt-token').value.trim();

  let body;
  try { body = op.build(); }
  catch (e) {
    setOutput(`<span class="json-str">${e.message}</span>`, 'err', 'BUILD ERROR');
    return;
  }

  const headers = { 'Content-Type': 'application/json' };
  if (jwt) headers['Authorization'] = 'Bearer ' + jwt;

  if (op.streaming) {
    await sendStreaming(url, headers, body);
  } else {
    await sendUnary(url, headers, body);
  }
});

async function sendUnary(url, headers, body) {
  $('result-output').innerHTML = '<span class="placeholder">Waiting…</span>';
  setBadge('hidden', '');

  let resp;
  try {
    resp = await fetch(url, { method: 'POST', headers, body: JSON.stringify(body) });
  } catch (e) {
    setOutput(`<span class="json-str">Network error: ${e.message}</span>`, 'err', 'NETWORK ERROR');
    return;
  }

  let json;
  try { json = await resp.json(); }
  catch { json = { _raw: await resp.text() }; }

  const decoded = decodeBytes(json);
  const html = renderJSON(decoded);
  const ok = resp.ok;
  setOutput(html, ok ? 'ok' : 'err', `HTTP ${resp.status}`);
}

async function sendStreaming(url, headers, body) {
  $('result-output').innerHTML = '';
  setBadge('stream', 'STREAMING');

  activeAbort = new AbortController();
  const signal = activeAbort.signal;

  let resp;
  try {
    resp = await fetch(url, {
      method: 'POST',
      headers: { ...headers, 'Accept': 'text/event-stream' },
      body: JSON.stringify(body),
      signal,
    });
  } catch (e) {
    if (e.name === 'AbortError') return;
    setOutput(`<span class="json-str">Network error: ${e.message}</span>`, 'err', 'NETWORK ERROR');
    return;
  }

  if (!resp.ok) {
    let errJson;
    try { errJson = await resp.json(); } catch { errJson = { status: resp.status }; }
    setOutput(renderJSON(decodeBytes(errJson)), 'err', `HTTP ${resp.status}`);
    return;
  }

  const reader = resp.body.getReader();
  const decoder = new TextDecoder();
  let buf = '';
  let eventCount = 0;

  const output = $('result-output');

  const flushEvent = (eventType, dataLines) => {
    const raw = dataLines.join('\n');
    eventCount++;
    const div = document.createElement('div');
    div.className = 'sse-event' + (eventType === 'error' ? ' error' : '');

    const meta = document.createElement('div');
    meta.className = 'sse-meta';
    meta.textContent = `event #${eventCount}` + (eventType && eventType !== 'message' ? ` · type: ${eventType}` : '');
    div.appendChild(meta);

    const pre = document.createElement('pre');
    pre.style.margin = '0';
    try {
      const parsed = JSON.parse(raw);
      pre.innerHTML = renderJSON(decodeBytes(parsed));
    } catch {
      pre.textContent = raw;
    }
    div.appendChild(pre);
    output.appendChild(div);
    output.scrollTop = output.scrollHeight;
  };

  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      buf += decoder.decode(value, { stream: true });

      let lines = buf.split('\n');
      buf = lines.pop(); // incomplete last line

      let currentType = 'message';
      let dataLines = [];

      for (const line of lines) {
        if (line === '') {
          // Dispatch event
          if (dataLines.length > 0) flushEvent(currentType, dataLines);
          currentType = 'message';
          dataLines = [];
        } else if (line.startsWith('event:')) {
          currentType = line.slice(6).trim();
        } else if (line.startsWith('data:')) {
          dataLines.push(line.slice(5).trimStart());
        }
      }
    }
  } catch (e) {
    if (e.name !== 'AbortError') {
      const div = document.createElement('div');
      div.className = 'sse-event error';
      div.textContent = 'Stream error: ' + e.message;
      output.appendChild(div);
    }
  }

  if (eventCount === 0) {
    output.innerHTML = '<span class="placeholder">Stream closed with no events.</span>';
  }
  setBadge('ok', `DONE · ${eventCount} event${eventCount !== 1 ? 's' : ''}`);
  activeAbort = null;
}

// ---------------------------------------------------------------------------
// Clear
// ---------------------------------------------------------------------------

$('clear-btn').addEventListener('click', () => {
  cancelStream();
  $('result-output').innerHTML = '<span class="placeholder">Response will appear here&hellip;</span>';
  setBadge('hidden', '');
});

// ---------------------------------------------------------------------------
// Copy
// ---------------------------------------------------------------------------

$('copy-btn').addEventListener('click', () => {
  const text = $('result-output').innerText;
  navigator.clipboard.writeText(text).catch(() => {});
});
