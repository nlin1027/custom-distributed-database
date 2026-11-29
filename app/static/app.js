// Dashboard for the Raft KV cluster. Plain JavaScript, no build step.
//
// Every POLL_MS it asks the app server (app/cluster.go) for every node's state
// and for any new events, and redraws. The buttons call the same server to
// stop and start nodes, and to send GET / PUT / DELETE to a node's real HTTP
// handler (internal/kvserver/http.go).
'use strict';

const POLL_MS = 200;
// electionTimeoutMax in internal/raft/election.go: a full timer bar is this long.
const ELECTION_TIMEOUT_MAX_MS = 600;
const LOG_COLUMNS = 24; // the Logs grid shows this many of the newest indexes
const MAX_HISTORY = 30;

const state = {
  startedAt: null, // when the app server started; changes if it restarts
  nodes: [],       // the latest /api/cluster "nodes"
  polledAt: 0,     // performance.now() when they arrived
  lastEventId: 0,  // newest event we have, so each poll only fetches new ones
  events: [],      // oldest first
  history: [],     // requests sent from this page, newest first
};

let nextKey = 1; // for "Write 5 keys at once"

const $ = (id) => document.getElementById(id);

function esc(value) {
  return String(value).replace(/[&<>"']/g, (c) =>
    ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c]);
}

// setHTML only touches the DOM when the HTML actually changed. Otherwise
// redrawing 5 times a second would keep killing tooltips and text selection.
const shownHTML = new WeakMap();
function setHTML(el, html) {
  if (shownHTML.get(el) !== html) {
    el.innerHTML = html;
    shownHTML.set(el, html);
  }
}

// The node that leads the newest term. (An old leader that has not yet heard
// about a newer term may still think it leads an older one.)
function currentLeader() {
  let best = null;
  for (const n of state.nodes) {
    if (n.up && n.info.status.role === 'leader' &&
        (!best || n.info.status.term > best.info.status.term)) {
      best = n;
    }
  }
  return best;
}

// ---------------------------------------------------------------- polling

async function getJSON(url) {
  const res = await fetch(url);
  if (!res.ok) throw new Error(`${url}: ${res.status}`);
  return res.json();
}

async function poll() {
  try {
    const [cluster, events] = await Promise.all([
      getJSON('/api/cluster'),
      getJSON('/api/events?after=' + state.lastEventId),
    ]);
    state.nodes = cluster.nodes;
    state.polledAt = performance.now();
    if (cluster.startedAt !== state.startedAt) {
      // A new app server (or the first poll): its event IDs start again at 1,
      // so drop what we have and fetch everything on the next poll.
      state.startedAt = cluster.startedAt;
      state.events = [];
      state.lastEventId = 0;
    } else {
      for (const e of events) {
        state.events.push(e);
        state.lastEventId = e.id;
      }
    }
    state.events.splice(0, Math.max(0, state.events.length - 200));
    $('offline').hidden = true;
    render();
  } catch (err) {
    $('offline').hidden = false;
  }
  setTimeout(poll, POLL_MS);
}

function render() {
  renderSummary();
  renderNodes();
  renderLogs();
  renderMaps();
  renderEvents();
  renderTargets();
}

// ---------------------------------------------------------------- summary

function renderSummary() {
  const total = state.nodes.length;
  const up = state.nodes.filter((n) => n.up).length;
  const majority = Math.floor(total / 2) + 1;
  const leader = currentLeader();

  let html = leader
    ? `Leader: <strong>node ${leader.id}</strong> in term <strong>${leader.info.status.term}</strong>`
    : '<strong>No leader</strong> right now: an election is due or in progress';
  html += ` · ${up} of ${total} nodes running`;
  if (up < majority) {
    html += ` · <strong>no majority</strong> (needs ${majority}): nothing can commit, and no one can win an election`;
  }
  setHTML($('summary'), html);
  $('stop-leader').disabled = !leader;
  $('start-all').disabled = up === total;
}

// ---------------------------------------------------------------- node cards

// The cards are built once and then updated in place, so their buttons stay
// the same elements and a click is never lost to a redraw.
function buildNodeCards() {
  $('nodes').innerHTML = state.nodes.map((n) => `
    <article class="node" id="node-${n.id}">
      <div class="node-head">
        <h3>Node ${n.id}</h3>
        <span class="role"></span>
      </div>
      <dl>
        <dt>Term</dt><dd data-field="term"></dd>
        <dt>Voted for</dt><dd data-field="votedFor"></dd>
        <dt>Leader</dt><dd data-field="leader"></dd>
        <dt>Last log index</dt><dd data-field="lastLogIndex"></dd>
        <dt>Commit index</dt><dd data-field="commitIndex"></dd>
        <dt>Last applied</dt><dd data-field="lastApplied"></dd>
      </dl>
      <div class="timer">
        <div class="timer-label"></div>
        <div class="bar"><div class="fill"></div></div>
      </div>
      <ul class="peers"></ul>
      <button class="toggle" data-node="${n.id}"></button>
    </article>`).join('');
}

function renderNodes() {
  if ($('nodes').children.length !== state.nodes.length) buildNodeCards();

  for (const n of state.nodes) {
    const card = $('node-' + n.id);
    const set = (field, value) => { card.querySelector(`[data-field="${field}"]`).textContent = value; };
    const label = card.querySelector('.timer-label');
    const toggle = card.querySelector('.toggle');

    if (!n.up) {
      card.dataset.role = 'down';
      card.querySelector('.role').textContent = 'stopped';
      for (const f of ['term', 'votedFor', 'leader', 'lastLogIndex', 'commitIndex', 'lastApplied']) set(f, '–');
      label.textContent = 'Not running. Everything it had in memory is gone (nothing is saved to disk until stage 5).';
      setHTML(card.querySelector('.peers'), '');
      toggle.textContent = 'Start';
      continue;
    }

    const s = n.info.status;
    card.dataset.role = s.role;
    card.querySelector('.role').textContent = s.role;
    set('term', s.term);
    set('votedFor', s.votedFor < 0 ? 'nobody yet' : `node ${s.votedFor}`);
    set('leader', s.role === 'leader' ? 'itself' : s.leader < 0 ? 'unknown' : `node ${s.leader}`);
    set('lastLogIndex', s.lastLogIndex);
    set('commitIndex', s.commitIndex);
    set('lastApplied', s.lastApplied);
    toggle.textContent = 'Stop';

    if (s.role === 'leader') {
      label.textContent = 'No election timer: it sends every follower a heartbeat every 50 ms.';
    } else if (s.role === 'candidate') {
      label.textContent = `Asking for votes. If it has no majority in ${s.electionTimerMs} ms, it tries again in a new term.`;
    } else {
      label.textContent = `Starts an election in ${s.electionTimerMs} ms unless a heartbeat comes first.`;
    }

    // A leader's view of each follower: matchIndex (highest entry known to be
    // stored there) and nextIndex (what it will send next).
    let peers = '';
    if (s.role === 'leader') {
      peers = s.matchIndex.map((match, i) => i === n.id ? '' :
        `<li><span>node ${i}</span><span>has up to ${match} · next ${s.nextIndex[i]}</span></li>`).join('');
    }
    setHTML(card.querySelector('.peers'), peers);
  }
}

// The timer bars move every animation frame, between polls, counting down
// from the value of the last poll. Heartbeats really come every 50 ms, more
// often than the page polls, so while a leader is alive the bar is only ever
// a sample: it jumps back up at each poll, at a new random length.
function animateTimers() {
  const elapsed = performance.now() - state.polledAt;
  for (const n of state.nodes) {
    const card = $('node-' + n.id);
    if (!card) continue;
    let fraction = 0;
    if (n.up && n.info.status.role !== 'leader') {
      fraction = Math.max(0, n.info.status.electionTimerMs - elapsed) / ELECTION_TIMEOUT_MAX_MS;
    }
    card.querySelector('.fill').style.width = `${(Math.min(1, fraction) * 100).toFixed(1)}%`;
  }
  requestAnimationFrame(animateTimers);
}

$('nodes').addEventListener('click', async (ev) => {
  const button = ev.target.closest('.toggle');
  if (!button) return;
  const id = Number(button.dataset.node);
  const node = state.nodes.find((n) => n.id === id);
  button.disabled = true;
  await post(`/api/nodes/${id}/${node && node.up ? 'stop' : 'start'}`);
  button.disabled = false;
});

// ---------------------------------------------------------------- logs

function shortOp(op) {
  if (!op) return 'no-op';
  if (op.kind === 'put') return `${op.key}=${op.value}`;
  if (op.kind === 'delete') return `del ${op.key}`;
  return `get ${op.key}`;
}

function describeEntry(entry, committed) {
  const op = entry.op;
  let what;
  if (!op) what = `no-op (a new leader appends one when it wins term ${entry.term})`;
  else if (op.kind === 'put') what = `PUT ${op.key} = ${op.value}`;
  else what = `${op.kind.toUpperCase()} ${op.key}`;
  return `Index ${entry.index}, term ${entry.term}: ${what}. ${committed ? 'Committed.' : 'Not committed yet.'}`;
}

function renderLogs() {
  const longest = Math.max(0, ...state.nodes.map((n) => (n.up ? n.info.log.length : 0)));
  if (longest === 0) {
    setHTML($('logs'), '<p class="hint">No entries yet.</p>');
    return;
  }
  const first = Math.max(1, longest - LOG_COLUMNS + 1);
  const indexes = [];
  for (let i = first; i <= longest; i++) indexes.push(i);

  let html = '';
  if (first > 1) html += `<p class="hint">Showing the newest ${indexes.length} indexes, ${first} to ${longest}.</p>`;
  html += '<table class="log-grid"><thead><tr><th></th>';
  html += indexes.map((i) => `<th>${i}</th>`).join('');
  html += '</tr></thead><tbody>';

  for (const n of state.nodes) {
    html += `<tr><th class="row-label">Node ${n.id}</th>`;
    if (!n.up) {
      html += `<td colspan="${indexes.length}" class="row-down">stopped</td></tr>`;
      continue;
    }
    const { log, status } = n.info;
    for (const i of indexes) {
      const entry = log[i - 1];
      if (!entry) {
        html += '<td><div class="cell empty"></div></td>';
        continue;
      }
      const committed = i <= status.commitIndex;
      const hue = Math.round((entry.term * 137.508) % 360); // spread terms around the color wheel
      html += `<td><div class="cell${committed ? '' : ' pending'}" style="--h:${hue}"` +
        ` title="${esc(describeEntry(entry, committed))}">` +
        `<b>${entry.term}</b><span>${esc(shortOp(entry.op))}</span></div></td>`;
    }
    html += '</tr>';
  }
  html += '</tbody></table>';
  setHTML($('logs'), html);
}

// ---------------------------------------------------------------- maps

function sameMap(a, b) {
  const ka = Object.keys(a);
  return ka.length === Object.keys(b).length && ka.every((k) => k in b && a[k] === b[k]);
}

function renderMaps() {
  const leader = currentLeader();
  setHTML($('maps'), state.nodes.map((n) => {
    if (!n.up) return `<div class="map"><h3>Node ${n.id}</h3><div class="note">stopped</div></div>`;
    const map = n.info.map;
    const keys = Object.keys(map).sort();
    let note = `${keys.length} key${keys.length === 1 ? '' : 's'}`;
    let cls = '';
    if (leader && n.id !== leader.id && !sameMap(map, leader.info.map)) {
      note += ' · differs from the leader (still catching up?)';
      cls = ' behind';
    }
    const rows = keys.map((k) => `<tr><td>${esc(k)}</td><td>${esc(map[k])}</td></tr>`).join('');
    return `<div class="map"><h3>Node ${n.id}</h3><div class="note${cls}">${note}</div><table>${rows}</table></div>`;
  }).join(''));
}

// ---------------------------------------------------------------- events

function formatTime(iso) {
  const d = new Date(iso);
  const pad = (v, w = 2) => String(v).padStart(w, '0');
  return `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}.${pad(d.getMilliseconds(), 3)}`;
}

// Turns the messages Raft and the app log (see app/events.go) into sentences.
function describeEvent(e) {
  const a = e.attrs;
  switch (e.msg) {
    case 'raft: starting election':
      return { kind: 'election', text: `Node ${a.node} timed out and started an election for term ${a.term}` };
    case 'raft: won election':
      return { kind: 'won', text: `Node ${a.node} won the election for term ${a.term} and is now the leader` };
    case 'raft: stepping down':
      return { kind: '', text: `Node ${a.node} saw term ${a.term} and stepped down to follower (it was ${a.was})` };
    case 'app: stopped node':
      return { kind: 'app', text: `You stopped node ${a.node}` };
    case 'app: started node':
      return { kind: 'app', text: `You started node ${a.node}. It comes back empty, in term 0` };
    case 'app: dashboard ready':
      return { kind: 'app', text: `Started a cluster of ${a.nodes} nodes` };
    default:
      return { kind: '', text: `${e.msg} ${Object.entries(a).map(([k, v]) => `${k}=${v}`).join(' ')}` };
  }
}

function renderEvents() {
  const html = state.events.slice(-150).reverse().map((e) => {
    const { kind, text } = describeEvent(e);
    return `<li class="${kind}"><time>${formatTime(e.time)}</time><span>${esc(text)}</span></li>`;
  }).join('');
  setHTML($('events'), html || '<li>No events yet.</li>');
}

// ---------------------------------------------------------------- client

function renderTargets() {
  const select = $('target');
  if (select.options.length === state.nodes.length + 1) return;
  select.innerHTML = '<option value="auto">the leader</option>' +
    state.nodes.map((n) => `<option value="${n.id}">node ${n.id}</option>`).join('');
}

// explain turns a node's HTTP answer into what it means for the client.
function explain(status, body) {
  if (status === 204) return { outcome: 'ok', result: '204 done', why: 'Committed on a majority, then applied.' };
  if (status === 200) return { outcome: 'ok', result: `200 "${body}"`, why: 'The read went through the log too, so it saw every write that finished before it.' };
  if (status === 404) return { outcome: 'ok', result: '404 not found', why: 'No such key. The read still went through the log.' };
  if (body.includes('not the leader')) {
    return { outcome: 'warn', result: '503 not the leader', why: 'Only the leader takes requests, so this one never reached the log. (Stage 4 adds a hint saying who the leader is.)' };
  }
  if (body.includes('leader changed')) {
    return { outcome: 'warn', result: '503 leader changed', why: 'A newer leader put a different entry at this index. This request definitely did not happen, so retrying is safe.' };
  }
  if (body.includes('deadline exceeded')) {
    return { outcome: 'bad', result: 'timed out', why: 'No majority stored it within 3 s. It is still in the leader\'s log and MAY commit later, once a majority is back. A timeout does not mean it failed.' };
  }
  if (body.includes('stopped')) return { outcome: 'bad', result: `${status} stopped`, why: 'That node is not running.' };
  return { outcome: 'bad', result: status ? `${status} error` : 'no answer', why: body };
}

async function send(method, key, value, target) {
  const leader = currentLeader();
  const node = target === 'auto' ? (leader ? leader.id : null) : Number(target);
  const item = { method, key, value, node, outcome: 'pending', result: 'waiting…', why: '' };
  state.history.unshift(item);
  state.history.length = Math.min(state.history.length, MAX_HISTORY);

  if (node === null) {
    Object.assign(item, { outcome: 'bad', result: 'not sent', why: 'There is no leader right now. An election is due or in progress, so try again in a moment.' });
    renderHistory();
    return;
  }
  renderHistory();

  const started = performance.now();
  let status = 0;
  let body = '';
  try {
    const res = await fetch(`/api/nodes/${node}/kv/${encodeURIComponent(key)}`, {
      method,
      body: method === 'PUT' ? value : undefined,
    });
    status = res.status;
    body = (await res.text()).trim();
  } catch (err) {
    body = String(err);
  }
  Object.assign(item, explain(status, body), { ms: Math.round(performance.now() - started) });
  renderHistory();
}

function renderHistory() {
  setHTML($('history'), state.history.map((h) => {
    const what = h.method === 'PUT' ? `PUT ${h.key} = ${h.value}` : `${h.method} ${h.key}`;
    const to = h.node === null ? 'no leader' : `node ${h.node}`;
    const ms = h.ms === undefined ? '' : ` · ${h.ms} ms`;
    return `<li class="${h.outcome}">` +
      `<div class="what"><span><code>${esc(what)}</code> → ${to}</span><span class="meta">${esc(h.result)}${ms}</span></div>` +
      (h.why ? `<div class="why">${esc(h.why)}</div>` : '') +
      '</li>';
  }).join(''));
}

$('client').addEventListener('submit', (ev) => {
  ev.preventDefault();
  const key = $('key').value.trim();
  if (key) send($('op').value, key, $('value').value, $('target').value);
});

$('op').addEventListener('change', () => {
  $('value-label').hidden = $('op').value !== 'PUT';
});

$('write-five').addEventListener('click', () => {
  for (let i = 0; i < 5; i++) {
    const n = nextKey++;
    send('PUT', `key${n}`, `value${n}`, $('target').value);
  }
});

$('clear-history').addEventListener('click', () => {
  state.history = [];
  renderHistory();
});

// ---------------------------------------------------------------- cluster actions

async function post(url) {
  try {
    const res = await fetch(url, { method: 'POST' });
    if (!res.ok) alert(await res.text());
  } catch (err) {
    alert(String(err));
  }
}

$('stop-leader').addEventListener('click', () => {
  const leader = currentLeader();
  if (leader) post(`/api/nodes/${leader.id}/stop`);
});

$('start-all').addEventListener('click', () => {
  for (const n of state.nodes) {
    if (!n.up) post(`/api/nodes/${n.id}/start`);
  }
});

poll();
requestAnimationFrame(animateTimers);
