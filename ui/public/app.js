import {
  clearApiLogs,
  createRequest,
  getCoordinatorData,
  getCoordinatorHealth,
  getCoordinatorReady,
  getMatchingHealth,
  getMatchingReady,
  getMqQueues,
  getNodes,
  getRequest,
  getRequestHealth,
  getRequestReady,
  getResource,
  getRoute,
  getShards,
  listRequests,
  listResources,
  matchRequest,
  registerResource,
  subscribeApiLogs,
  updateRequestStatus,
  updateResourceStatus,
} from '/api.js';

const TYPES = ['water', 'food', 'medicine', 'transportation', 'shelter'];
const CITIES = [
  { name: 'Bengaluru', lat: 12.97, lon: 77.59 },
  { name: 'Mysuru', lat: 12.30, lon: 76.64 },
  { name: 'Chennai', lat: 13.08, lon: 80.27 },
];

// Matches REQUEST_TRANSITIONS defined in common/util.py.
const REQUEST_TRANSITIONS = {
  PENDING: ['CANCELLED'],
  UNMATCHED: ['PENDING', 'CANCELLED'],
  MATCHED: ['IN_PROGRESS', 'COMPLETED', 'CANCELLED', 'PENDING'],
  IN_PROGRESS: ['COMPLETED', 'CANCELLED'],
  COMPLETED: [],
  CANCELLED: [],
};

const ALL_REQUEST_STATUSES = ['PENDING', 'MATCHED', 'IN_PROGRESS', 'COMPLETED', 'UNMATCHED', 'CANCELLED'];

const state = {
  activeTab: 'requests',
  pollIntervalMs: 2000,
  pollTimer: null,
  refreshInFlight: false,
  lastUpdated: null,

  reqFilterStatus: '',
  reqFilterType: '',
  resFilterStatus: '',
  resFilterType: '',

  requests: [],
  resources: [],
  unavailableShardsFromHeaders: [],
  nodesData: null,
  shardsData: null,
  health: {
    reqHealth: null,
    reqReady: null,
    matchHealth: null,
    matchReady: null,
    coordHealth: null,
    coordReady: null,
  },
  mqQueues: null,

  prevNodesSnapshot: new Map(),
  changedNodeIds: new Set(),
  timelineEvents: [],

  locMode: { req: 'name', res: 'name' },
  consoleExpanded: false,
  modal: null,

  burst: {
    running: false,
    stopRequested: false,
    ids: [],
    count: 0,
    submitMs: 0,
    autoResources: true,
    startedAt: 0,
    settled: false,
    docs: [],
    errors: 0,
  },
};

// ------------------------------------------------------------------ Helpers
function escapeHtml(str) {
  return String(str ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

function shortId(id) {
  if (!id) return '-';
  const s = String(id);
  return s.length > 10 ? `${s.slice(0, 8)}…` : s;
}

function formatLocation(loc) {
  if (!loc) return '-';
  if (typeof loc === 'string') return loc;
  const parts = [];
  if (loc.name) parts.push(loc.name);
  if (loc.lat !== undefined && loc.lon !== undefined) {
    parts.push(`(${Number(loc.lat).toFixed(2)}, ${Number(loc.lon).toFixed(2)})`);
  }
  return parts.join(' ') || JSON.stringify(loc);
}

function formatTime(iso) {
  if (!iso) return '-';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return String(iso);
  return d.toLocaleTimeString([], { hour12: false, hour: '2-digit', minute: '2-digit', second: '2-digit' });
}

function statusBadge(status) {
  const s = String(status || 'UNKNOWN').toUpperCase();
  const map = {
    PENDING: 'bg-amber-50 text-amber-800 border-amber-200',
    MATCHED: 'bg-blue-50 text-blue-800 border-blue-200',
    IN_PROGRESS: 'bg-indigo-50 text-indigo-800 border-indigo-200',
    COMPLETED: 'bg-emerald-50 text-emerald-800 border-emerald-200',
    UNMATCHED: 'bg-rose-50 text-rose-800 border-rose-200',
    CANCELLED: 'bg-slate-100 text-slate-600 border-slate-200',
    AVAILABLE: 'bg-emerald-50 text-emerald-800 border-emerald-200',
    ASSIGNED: 'bg-blue-50 text-blue-800 border-blue-200',
    UNAVAILABLE: 'bg-slate-100 text-slate-600 border-slate-200',
    ALIVE: 'bg-emerald-50 text-emerald-800 border-emerald-200',
    SYNCING: 'bg-amber-50 text-amber-800 border-amber-200',
    JOINING: 'bg-sky-50 text-sky-800 border-sky-200',
    DEAD: 'bg-rose-50 text-rose-800 border-rose-200',
  };
  const cls = map[s] || 'bg-slate-100 text-slate-700 border-slate-200';
  return `<span class="inline-flex items-center px-2 py-0.5 rounded border text-[11px] font-medium font-mono-code ${cls}">${escapeHtml(s)}</span>`;
}

async function runPool(items, concurrency, fn) {
  const results = new Array(items.length);
  let idx = 0;
  const workers = Array.from({ length: Math.min(concurrency, items.length) }, async () => {
    while (true) {
      const i = idx++;
      if (i >= items.length) break;
      results[i] = await fn(items[i], i);
    }
  });
  await Promise.all(workers);
  return results;
}

function showToast(message, variant = 'info') {
  const container = document.getElementById('toast-container');
  const colors = {
    info: 'bg-slate-900 text-white border-slate-800',
    success: 'bg-emerald-900 text-white border-emerald-800',
    warn: 'bg-amber-900 text-white border-amber-800',
    error: 'bg-rose-900 text-white border-rose-800',
  };
  const el = document.createElement('div');
  el.className = `pointer-events-auto rounded-lg border px-3.5 py-2.5 text-xs shadow-lg transition ${colors[variant] || colors.info}`;
  el.innerHTML = `<div class="flex items-start justify-between gap-2"><span>${escapeHtml(message)}</span></div>`;
  container.appendChild(el);
  setTimeout(() => {
    el.classList.add('opacity-0');
    setTimeout(() => el.remove(), 250);
  }, 3800);
}

function addTimelineEvent(kind, message) {
  state.timelineEvents.unshift({
    ts: new Date().toLocaleTimeString([], { hour12: false }),
    kind,
    message,
  });
  if (state.timelineEvents.length > 80) {
    state.timelineEvents.length = 80;
  }
}

// ------------------------------------------------------------------ Location Form Helpers
function setLocationMode(target, mode) {
  state.locMode[target] = mode;
  const nameBtn = document.getElementById(`${target}-loc-mode-name`);
  const geoBtn = document.getElementById(`${target}-loc-mode-geo`);
  const nameWrap = document.getElementById(`${target}-loc-name-wrap`);
  const geoWrap = document.getElementById(`${target}-loc-geo-wrap`);
  const activeCls = ['bg-white', 'text-slate-900', 'shadow-sm'];
  const inactiveCls = ['text-slate-600'];

  if (mode === 'geo') {
    nameBtn.classList.remove(...activeCls);
    nameBtn.classList.add(...inactiveCls);
    geoBtn.classList.add(...activeCls);
    geoBtn.classList.remove(...inactiveCls);
    nameWrap.classList.add('hidden');
    geoWrap.classList.remove('hidden');
  } else {
    geoBtn.classList.remove(...activeCls);
    geoBtn.classList.add(...inactiveCls);
    nameBtn.classList.add(...activeCls);
    nameBtn.classList.remove(...inactiveCls);
    geoWrap.classList.add('hidden');
    nameWrap.classList.remove('hidden');
  }
}

function readLocationPayload(target) {
  if (state.locMode[target] === 'geo') {
    const lat = Number(document.getElementById(`${target}-loc-lat`).value);
    const lon = Number(document.getElementById(`${target}-loc-lon`).value);
    const label = document.getElementById(`${target}-loc-geo-name`).value.trim();
    const obj = { lat, lon };
    if (label) obj.name = label;
    return obj;
  }
  return document.getElementById(`${target}-loc-name`).value.trim();
}

// ------------------------------------------------------------------ Refresh & Topology Diff
function processTopologyDiff(nodesData, shardsData) {
  const nodes = nodesData?.nodes || [];
  const activeMap = new Map();
  if (shardsData?.shards) {
    for (const sh of shardsData.shards) {
      for (const n of sh.nodes || []) {
        if (n.stats && typeof n.stats.active === 'boolean') {
          activeMap.set(n.node_id, n.stats.active);
        }
      }
    }
  }

  state.changedNodeIds.clear();
  const isInitial = state.prevNodesSnapshot.size === 0;
  const nextSnap = new Map();

  for (const n of nodes) {
    const cur = {
      state: n.state,
      role: n.role,
      boot_id: n.boot_id,
      active: activeMap.has(n.node_id) ? activeMap.get(n.node_id) : null,
    };
    nextSnap.set(n.node_id, cur);

    const prev = state.prevNodesSnapshot.get(n.node_id);
    if (!isInitial && prev) {
      if (prev.state !== cur.state) {
        state.changedNodeIds.add(n.node_id);
        addTimelineEvent(
          cur.state === 'dead' ? 'error' : cur.state === 'alive' ? 'ok' : 'warn',
          `Shard ${n.shard} · ${n.node_id}: state ${prev.state} -> ${cur.state}`
        );
      }
      if (prev.boot_id && cur.boot_id && prev.boot_id !== cur.boot_id) {
        state.changedNodeIds.add(n.node_id);
        addTimelineEvent(
          'info',
          `Shard ${n.shard} · ${n.node_id}: new incarnation boot_id ${prev.boot_id} -> ${cur.boot_id}`
        );
      }
      if (prev.role !== cur.role && cur.state === 'alive') {
        state.changedNodeIds.add(n.node_id);
        addTimelineEvent(
          'info',
          `Shard ${n.shard} · ${n.node_id}: role promoted ${prev.role} -> ${cur.role}`
        );
      }
      if (prev.active !== null && cur.active !== null && prev.active !== cur.active) {
        addTimelineEvent(
          cur.active ? 'ok' : 'warn',
          `Shard ${n.shard} · ${n.node_id}: read-gating ${cur.active ? 'ACTIVE (reads enabled)' : 'INACTIVE (503 gated)'}`
        );
      }
    } else if (isInitial) {
      // One summary event is seeded on initial load.
    }
  }

  if (isInitial && nodes.length > 0) {
    const alive = nodes.filter((n) => n.state === 'alive').length;
    addTimelineEvent('info', `Observed initial topology: ${alive}/${nodes.length} storage nodes alive across ${nodesData.shard_count} shards.`);
  }

  state.prevNodesSnapshot = nextSnap;
}

async function refreshAll({ isPoll = true } = {}) {
  if (state.refreshInFlight) return;
  state.refreshInFlight = true;

  try {
    const reqFilters = {};
    if (state.reqFilterStatus) reqFilters.status = state.reqFilterStatus;
    if (state.reqFilterType) reqFilters.type = state.reqFilterType;

    const resFilters = {};
    if (state.resFilterStatus) resFilters.status = state.resFilterStatus;
    if (state.resFilterType) resFilters.type = state.resFilterType;

    const [
      reqsRes,
      ressRes,
      nodesRes,
      shardsRes,
      reqHealthRes,
      reqReadyRes,
      matchHealthRes,
      matchReadyRes,
      coordHealthRes,
      coordReadyRes,
      mqRes,
    ] = await Promise.all([
      listRequests(reqFilters, { isPoll }),
      listResources(resFilters, { isPoll }),
      getNodes({ isPoll }),
      getShards({ isPoll }),
      getRequestHealth({ isPoll }),
      getRequestReady({ isPoll }),
      getMatchingHealth({ isPoll }),
      getMatchingReady({ isPoll }),
      getCoordinatorHealth({ isPoll }),
      getCoordinatorReady({ isPoll }),
      getMqQueues({ isPoll }),
    ]);

    const unavailSet = new Set();
    if (reqsRes.ok && Array.isArray(reqsRes.data)) {
      state.requests = reqsRes.data;
    }
    if (reqsRes.unavailableShards) {
      reqsRes.unavailableShards.forEach((s) => unavailSet.add(s));
    }

    if (ressRes.ok && Array.isArray(ressRes.data)) {
      state.resources = ressRes.data;
    }
    if (ressRes.unavailableShards) {
      ressRes.unavailableShards.forEach((s) => unavailSet.add(s));
    }

    if (nodesRes.ok && nodesRes.data) state.nodesData = nodesRes.data;
    if (shardsRes.ok && shardsRes.data) state.shardsData = shardsRes.data;

    if (state.shardsData?.shards) {
      for (const sh of state.shardsData.shards) {
        const hasAlive = (sh.nodes || []).some((n) => n.state === 'alive');
        if (!hasAlive) unavailSet.add(sh.shard);
      }
    }
    state.unavailableShardsFromHeaders = Array.from(unavailSet).sort((a, b) => a - b);

    state.health = {
      reqHealth: reqHealthRes,
      reqReady: reqReadyRes,
      matchHealth: matchHealthRes,
      matchReady: matchReadyRes,
      coordHealth: coordHealthRes,
      coordReady: coordReadyRes,
    };
    state.mqQueues = mqRes;

    processTopologyDiff(state.nodesData, state.shardsData);
    state.lastUpdated = new Date();
    renderAll();
  } finally {
    state.refreshInFlight = false;
  }
}

// ------------------------------------------------------------------ Renderers
function renderHeader() {
  document.getElementById('last-updated').textContent = state.lastUpdated
    ? state.lastUpdated.toLocaleTimeString([], { hour12: false })
    : 'Never';
  document.getElementById('tab-count-requests').textContent = String(state.requests.length);
  document.getElementById('tab-count-resources').textContent = String(state.resources.length);

  const pills = [];
  const { reqHealth, matchHealth, coordHealth } = state.health;

  const mkPill = (label, ok, detail, tone = null, title = '') => {
    const t = tone || (ok ? 'emerald' : 'rose');
    const cls = {
      emerald: 'bg-emerald-50 text-emerald-800 border-emerald-200',
      amber: 'bg-amber-50 text-amber-800 border-amber-200',
      rose: 'bg-rose-50 text-rose-800 border-rose-200',
      slate: 'bg-slate-100 text-slate-600 border-slate-200',
    }[t];
    const dot = {
      emerald: 'bg-emerald-500',
      amber: 'bg-amber-500',
      rose: 'bg-rose-500',
      slate: 'bg-slate-400',
    }[t];
    const titleAttr = title ? ` title="${escapeHtml(title)}"` : '';
    return `<span${titleAttr} class="inline-flex items-center gap-1.5 px-2.5 py-1 rounded-md border ${cls}">
      <span class="w-1.5 h-1.5 rounded-full ${dot}"></span>
      <span class="font-medium">${escapeHtml(label)}</span>
      ${detail ? `<span class="font-mono-code text-[11px] opacity-80">${escapeHtml(detail)}</span>` : ''}
    </span>`;
  };

  pills.push(
    mkPill(
      'Request Svc',
      reqHealth?.ok,
      reqHealth?.ok ? reqHealth.data?.pod || 'ok' : `HTTP ${reqHealth?.status ?? 0}`
    )
  );

  const mqConn = matchHealth?.data?.mq_connected;
  pills.push(
    mkPill(
      'Matching Svc',
      matchHealth?.ok && mqConn,
      matchHealth?.ok ? `${matchHealth.data?.pod || 'ok'} · MQ:${mqConn ? 'on' : 'off'}` : `HTTP ${matchHealth?.status ?? 0}`,
      matchHealth?.ok ? (mqConn ? 'emerald' : 'amber') : 'rose'
    )
  );

  pills.push(
    mkPill('Coordinator', coordHealth?.ok, coordHealth?.ok ? 'ok' : `HTTP ${coordHealth?.status ?? 0}`)
  );

  const nodes = state.nodesData?.nodes || [];
  const aliveNodes = nodes.filter((n) => n.state === 'alive').length;
  const totalNodes = nodes.length;
  const storageTone = totalNodes === 0 ? 'rose' : aliveNodes === totalNodes ? 'emerald' : aliveNodes > 0 ? 'amber' : 'rose';
  pills.push(mkPill('Storage', aliveNodes > 0, `${aliveNodes}/${totalNodes || 6} alive`, storageTone));

  if (state.mqQueues?.ok && Array.isArray(state.mqQueues.data)) {
    const byName = new Map(state.mqQueues.data.map((q) => [q.name, q]));
    const work = byName.get('requests.match')?.messages ?? 0;
    const retry = byName.get('requests.match.retry')?.messages ?? 0;
    const dlq = byName.get('requests.match.dlq')?.messages ?? 0;
    const mqTone = matchHealth?.ok && mqConn === false ? 'amber' : 'emerald';
    pills.push(mkPill('RabbitMQ', mqTone === 'emerald', `work:${work} retry:${retry} dlq:${dlq}`, mqTone));
    if (dlq > 0) {
      pills.push(
        mkPill(
          'DLQ',
          false,
          `${dlq} unmatched`,
          'amber',
          'Unmatched requests moved to requests.match.dlq after max retries (RabbitMQ broker is healthy)'
        )
      );
    }
  } else {
    const mqStatus = state.mqQueues?.status;
    const mqTone = mqStatus === 401 || mqStatus === 403 ? 'slate' : 'rose';
    const mqDetail = mqStatus ? `HTTP ${mqStatus}` : 'mgmt unreachable';
    pills.push(mkPill('RabbitMQ', false, mqDetail, mqTone));
  }

  document.getElementById('header-service-pills').innerHTML = pills.join('');

  const clusterDot = document.getElementById('tab-cluster-dot');
  clusterDot.className = `w-2 h-2 rounded-full ${
    storageTone === 'emerald' ? 'bg-emerald-500' : storageTone === 'amber' ? 'bg-amber-500' : 'bg-rose-500'
  }`;

  const banner = document.getElementById('degraded-banner');
  if (state.unavailableShardsFromHeaders.length > 0) {
    banner.classList.remove('hidden');
    document.getElementById('degraded-banner-text').textContent =
      `Storage shard(s) [${state.unavailableShardsFromHeaders.join(', ')}] have no live replicas (X-Unavailable-Shards). Partial reads from surviving shards continue.`;
  } else {
    banner.classList.add('hidden');
  }
}

function renderRequestsTab() {
  const counts = {
    total: state.requests.length,
    PENDING: 0,
    MATCHED: 0,
    IN_PROGRESS: 0,
    COMPLETED: 0,
    UNMATCHED: 0,
    CANCELLED: 0,
  };
  for (const r of state.requests) {
    const st = String(r.status || '').toUpperCase();
    if (st in counts) counts[st]++;
  }
  const availRes = state.resources.filter((r) => r.status === 'AVAILABLE' && r.availability).length;

  const kpis = [
    { label: 'Total Requests', val: counts.total, cls: 'text-slate-900' },
    { label: 'PENDING', val: counts.PENDING, cls: 'text-amber-700' },
    { label: 'MATCHED', val: counts.MATCHED, cls: 'text-blue-700' },
    { label: 'IN_PROGRESS', val: counts.IN_PROGRESS, cls: 'text-indigo-700' },
    { label: 'COMPLETED', val: counts.COMPLETED, cls: 'text-emerald-700' },
    { label: 'UNMATCHED / CANC', val: `${counts.UNMATCHED} / ${counts.CANCELLED}`, cls: 'text-rose-700' },
    { label: 'Available Resources', val: availRes, cls: 'text-emerald-700' },
  ];
  document.getElementById('requests-kpis').innerHTML = kpis
    .map(
      (k) => `<div class="bg-white border border-slate-200 rounded-lg px-3 py-2.5 shadow-sm">
        <div class="text-[11px] font-medium text-slate-500">${escapeHtml(k.label)}</div>
        <div class="text-lg font-semibold font-mono-code mt-0.5 ${k.cls}">${escapeHtml(k.val)}</div>
      </div>`
    )
    .join('');

  const tbody = document.getElementById('requests-table-body');
  if (state.requests.length === 0) {
    tbody.innerHTML = `<tr><td colspan="9" class="px-4 py-8 text-center text-slate-400">No emergency requests match the current filter. Create one above or run a Burst Demo.</td></tr>`;
    return;
  }

  const rows = [...state.requests].reverse().map((req) => {
    const id = req.id || req.requestId;
    const st = String(req.status || '').toUpperCase();
    const transitions = REQUEST_TRANSITIONS[st] || [];
    const transLabels = {
      IN_PROGRESS: 'Start',
      COMPLETED: 'Complete',
      CANCELLED: 'Cancel',
      PENDING: 'Re-queue',
    };

    const actionBtns = transitions
      .map(
        (t) => `<button type="button" data-action="req-status" data-id="${escapeHtml(id)}" data-status="${escapeHtml(t)}"
          class="px-2 py-0.5 rounded border border-slate-200 hover:bg-slate-100 text-slate-700 text-[11px] font-medium">
          ${escapeHtml(transLabels[t] || t)}
        </button>`
      )
      .join('');

    const canMatch = st === 'PENDING' || st === 'UNMATCHED' || st === 'MATCHED';
    const matchBtn = canMatch
      ? `<button type="button" data-action="req-match" data-id="${escapeHtml(id)}"
          class="px-2 py-0.5 rounded bg-blue-50 hover:bg-blue-100 border border-blue-200 text-blue-700 text-[11px] font-medium">
          Match
        </button>`
      : '';

    const assignedCell = req.assigned_resource
      ? `<button type="button" data-action="view-resource" data-id="${escapeHtml(req.assigned_resource)}"
          class="font-mono-code text-blue-600 hover:underline">${escapeHtml(shortId(req.assigned_resource))}</button>`
      : '<span class="text-slate-400">-</span>';

    const matcherCell = req.matched_by
      ? `<div class="font-mono-code text-[11px] text-slate-700">${escapeHtml(shortId(req.matched_by))}</div>
         ${req.match_distance_km !== undefined ? `<div class="text-[10px] text-slate-400">${escapeHtml(req.match_distance_km)} km</div>` : ''}`
      : '<span class="text-slate-400">-</span>';

    return `<tr class="hover:bg-slate-50/70">
      <td class="px-3.5 py-2.5 whitespace-nowrap">
        <button type="button" data-action="view-request" data-id="${escapeHtml(id)}"
          class="font-mono-code text-slate-900 hover:text-blue-600 font-medium underline decoration-slate-300">${escapeHtml(shortId(id))}</button>
        <button type="button" data-action="copy" data-text="${escapeHtml(id)}" title="Copy UUID"
          class="ml-1 text-[10px] text-slate-400 hover:text-slate-700">copy</button>
      </td>
      <td class="px-3.5 py-2.5 whitespace-nowrap font-medium text-slate-800">${escapeHtml(req.type)}</td>
      <td class="px-3.5 py-2.5 whitespace-nowrap text-slate-700">${escapeHtml(formatLocation(req.location))}</td>
      <td class="px-3.5 py-2.5 max-w-[200px] truncate text-slate-600" title="${escapeHtml(req.details || '')}">${escapeHtml(req.details || '-')}</td>
      <td class="px-3.5 py-2.5 whitespace-nowrap">${statusBadge(st)}</td>
      <td class="px-3.5 py-2.5 whitespace-nowrap">${assignedCell}</td>
      <td class="px-3.5 py-2.5 whitespace-nowrap">${matcherCell}</td>
      <td class="px-3.5 py-2.5 whitespace-nowrap font-mono-code text-slate-500">${escapeHtml(formatTime(req.created_at || req.createdAt))}</td>
      <td class="px-3.5 py-2.5 whitespace-nowrap text-right">
        <div class="inline-flex flex-wrap justify-end gap-1">
          ${matchBtn}
          ${actionBtns}
          <button type="button" data-action="route-key" data-key="req:${escapeHtml(id)}"
            class="px-2 py-0.5 rounded border border-slate-200 hover:bg-slate-100 text-slate-600 text-[11px]">Route</button>
        </div>
      </td>
    </tr>`;
  });
  tbody.innerHTML = rows.join('');
}

function renderBurstTelemetry() {
  const el = document.getElementById('burst-telemetry');
  const b = state.burst;
  if (!b.ids.length && !b.running) {
    el.classList.add('hidden');
    return;
  }
  el.classList.remove('hidden');

  const counts = {};
  const matchers = {};
  const assigned = [];
  for (const d of b.docs) {
    const st = d.status || 'UNKNOWN';
    counts[st] = (counts[st] || 0) + 1;
    if (d.matched_by) {
      matchers[d.matched_by] = (matchers[d.matched_by] || 0) + 1;
    }
    if (st === 'MATCHED' && d.assigned_resource) {
      assigned.push(d.assigned_resource);
    }
  }
  const doneCount = b.docs.filter((d) => d.status && d.status !== 'PENDING').length;
  const pct = b.ids.length ? Math.round((doneCount / b.ids.length) * 100) : 0;
  const uniqueAssigned = new Set(assigned).size;
  const elapsed = ((Date.now() - b.startedAt) / 1000).toFixed(1);

  const statusChips = Object.entries(counts)
    .map(([k, v]) => `<span class="px-2 py-0.5 rounded bg-slate-100 border border-slate-200 font-mono-code">${escapeHtml(k)}: <strong>${v}</strong></span>`)
    .join(' ');

  const matcherChips = Object.entries(matchers)
    .map(([pod, v]) => `<span class="px-2 py-0.5 rounded bg-indigo-50 border border-indigo-200 text-indigo-800 font-mono-code">${escapeHtml(pod)}: <strong>${v}</strong></span>`)
    .join(' ');

  el.innerHTML = `
    <div class="flex flex-wrap items-center justify-between gap-2">
      <div class="font-medium text-slate-800">
        Submitted <strong>${b.ids.length}</strong>/${b.count} requests in <span class="font-mono-code">${b.submitMs} ms</span>
        <span class="text-slate-500 font-normal">(HTTP returned before matching · t=${elapsed}s)</span>
      </div>
      <span class="font-mono-code ${b.settled ? 'text-emerald-700 font-semibold' : 'text-blue-700'}">
        ${b.running ? 'Tracking async queue…' : b.settled ? 'Settled' : 'Stopped'} (${pct}%)
      </span>
    </div>
    <div class="w-full h-2 bg-slate-100 rounded-full overflow-hidden">
      <div class="h-full bg-blue-600 transition-all duration-300" style="width: ${pct}%"></div>
    </div>
    <div class="flex flex-wrap gap-1.5">${statusChips || '<span class="text-slate-400">Waiting for status polls…</span>'}</div>
    ${matcherChips ? `<div class="flex flex-wrap items-center gap-1.5"><span class="text-slate-500">Matched by workers:</span>${matcherChips}</div>` : ''}
    <div class="text-[11px] ${uniqueAssigned === assigned.length ? 'text-emerald-700' : 'text-rose-700 font-semibold'}">
      Distinct resources assigned: <span class="font-mono-code">${uniqueAssigned} / ${assigned.length}</span>
      ${uniqueAssigned === assigned.length ? '(Zero double-assignments)' : '(DOUBLE ASSIGNMENT DETECTED!)'}
    </div>
  `;
}

function renderResourcesTab() {
  const counts = { total: state.resources.length, AVAILABLE: 0, ASSIGNED: 0, UNAVAILABLE: 0 };
  for (const r of state.resources) {
    const st = String(r.status || '').toUpperCase();
    if (st in counts) counts[st]++;
  }
  const cards = [
    { label: 'Total Resources', val: counts.total, cls: 'text-slate-900' },
    { label: 'AVAILABLE', val: counts.AVAILABLE, cls: 'text-emerald-700' },
    { label: 'ASSIGNED (Locked)', val: counts.ASSIGNED, cls: 'text-blue-700' },
    { label: 'UNAVAILABLE', val: counts.UNAVAILABLE, cls: 'text-slate-600' },
  ];
  document.getElementById('resources-summary').innerHTML = cards
    .map(
      (c) => `<div class="rounded-md border border-slate-200 bg-slate-50 px-3 py-2">
        <div class="text-[11px] text-slate-500">${escapeHtml(c.label)}</div>
        <div class="text-lg font-semibold font-mono-code mt-0.5 ${c.cls}">${escapeHtml(c.val)}</div>
      </div>`
    )
    .join('');

  const tbody = document.getElementById('resources-table-body');
  if (state.resources.length === 0) {
    tbody.innerHTML = `<tr><td colspan="9" class="px-4 py-8 text-center text-slate-400">No resources match the current filter. Register a resource or volunteer on the left.</td></tr>`;
    return;
  }

  const rows = [...state.resources].reverse().map((res) => {
    const id = res.id || res.resourceId;
    const st = String(res.status || '').toUpperCase();
    const assignedCell = res.assigned_request
      ? `<button type="button" data-action="view-request" data-id="${escapeHtml(res.assigned_request)}"
          class="font-mono-code text-blue-600 hover:underline">${escapeHtml(shortId(res.assigned_request))}</button>`
      : '<span class="text-slate-400">-</span>';

    let actionHtml = '';
    if (st === 'AVAILABLE') {
      actionHtml = `<button type="button" data-action="res-status" data-id="${escapeHtml(id)}" data-status="UNAVAILABLE"
        class="px-2 py-0.5 rounded border border-slate-200 hover:bg-slate-100 text-slate-700 text-[11px] font-medium">Set Unavailable</button>`;
    } else if (st === 'UNAVAILABLE') {
      actionHtml = `<button type="button" data-action="res-status" data-id="${escapeHtml(id)}" data-status="AVAILABLE"
        class="px-2 py-0.5 rounded border border-emerald-200 bg-emerald-50 hover:bg-emerald-100 text-emerald-800 text-[11px] font-medium">Set Available</button>`;
    } else if (st === 'ASSIGNED') {
      actionHtml = `<button type="button" data-action="res-status" data-id="${escapeHtml(id)}" data-status="AVAILABLE"
        title="Triggers expected 409 Conflict from CAS lock"
        class="px-2 py-0.5 rounded border border-amber-200 bg-amber-50 hover:bg-amber-100 text-amber-800 text-[11px] font-medium">Test 409 Lock</button>`;
    }

    return `<tr class="hover:bg-slate-50/70">
      <td class="px-3.5 py-2.5 whitespace-nowrap">
        <button type="button" data-action="view-resource" data-id="${escapeHtml(id)}"
          class="font-mono-code text-slate-900 hover:text-blue-600 font-medium underline decoration-slate-300">${escapeHtml(shortId(id))}</button>
        <button type="button" data-action="copy" data-text="${escapeHtml(id)}"
          class="ml-1 text-[10px] text-slate-400 hover:text-slate-700">copy</button>
      </td>
      <td class="px-3.5 py-2.5 whitespace-nowrap text-slate-800 font-medium">${escapeHtml(res.name || '-')}</td>
      <td class="px-3.5 py-2.5 whitespace-nowrap text-slate-700">${escapeHtml(res.type)}</td>
      <td class="px-3.5 py-2.5 whitespace-nowrap text-slate-700">${escapeHtml(formatLocation(res.location))}</td>
      <td class="px-3.5 py-2.5 whitespace-nowrap font-mono-code ${res.availability ? 'text-emerald-700' : 'text-slate-500'}">${res.availability ? 'true' : 'false'}</td>
      <td class="px-3.5 py-2.5 whitespace-nowrap">${statusBadge(st)}</td>
      <td class="px-3.5 py-2.5 whitespace-nowrap">${assignedCell}</td>
      <td class="px-3.5 py-2.5 whitespace-nowrap font-mono-code text-slate-500">${escapeHtml(formatTime(res.created_at || res.createdAt))}</td>
      <td class="px-3.5 py-2.5 whitespace-nowrap text-right">
        <div class="inline-flex gap-1">
          ${actionHtml}
          <button type="button" data-action="route-key" data-key="res:${escapeHtml(id)}"
            class="px-2 py-0.5 rounded border border-slate-200 hover:bg-slate-100 text-slate-600 text-[11px]">Route</button>
        </div>
      </td>
    </tr>`;
  });
  tbody.innerHTML = rows.join('');
}

function renderClusterTab() {
  const nodesById = new Map((state.nodesData?.nodes || []).map((n) => [n.node_id, n]));
  const shards = state.shardsData?.shards || [];
  const grid = document.getElementById('shards-grid');

  if (shards.length === 0) {
    grid.innerHTML = `<div class="col-span-3 p-6 text-center text-xs text-rose-600 bg-rose-50 border border-rose-200 rounded-lg">Coordinator unreachable — unable to load shard topology.</div>`;
  } else {
    grid.innerHTML = shards
      .map((sh) => {
        const shNodes = sh.nodes || [];
        const aliveCount = shNodes.filter((n) => n.state === 'alive').length;
        const shBadge =
          aliveCount === shNodes.length && shNodes.length > 0
            ? '<span class="px-2 py-0.5 rounded bg-emerald-50 text-emerald-800 border border-emerald-200 text-[11px] font-medium">Healthy</span>'
            : aliveCount > 0
            ? '<span class="px-2 py-0.5 rounded bg-amber-50 text-amber-800 border border-amber-200 text-[11px] font-medium">Degraded · Failover</span>'
            : '<span class="px-2 py-0.5 rounded bg-rose-50 text-rose-800 border border-rose-200 text-[11px] font-medium">Unavailable</span>';

        const aliveWithStats = shNodes.filter((n) => n.state === 'alive' && n.stats);
        let parityHtml = '';
        if (aliveWithStats.length >= 2) {
          const totals = new Set(aliveWithStats.map((n) => n.stats.total));
          const vers = new Set(aliveWithStats.map((n) => n.stats.max_version));
          if (totals.size === 1 && vers.size === 1) {
            parityHtml = '<span class="text-[11px] font-medium text-emerald-700">Replicas In Sync</span>';
          } else {
            parityHtml = '<span class="text-[11px] font-medium text-amber-700">Syncing / Read-Repair</span>';
          }
        } else if (aliveWithStats.length === 1) {
          parityHtml = '<span class="text-[11px] font-medium text-amber-700">Single Live Replica</span>';
        } else {
          parityHtml = '<span class="text-[11px] font-medium text-rose-700">No Active Replicas</span>';
        }

        const nodeCards = shNodes
          .map((sn) => {
            const meta = nodesById.get(sn.node_id) || {};
            const stats = sn.stats;
            const role = meta.role || 'replica';
            const hbAge = meta.heartbeat_age_s ?? '-';
            const hbPct = typeof meta.heartbeat_age_s === 'number' ? Math.min(100, Math.round((meta.heartbeat_age_s / 4) * 100)) : 100;
            const hbBarColor = hbPct >= 85 ? 'bg-rose-500' : hbPct >= 50 ? 'bg-amber-500' : 'bg-emerald-500';
            const changedCls = state.changedNodeIds.has(sn.node_id) ? 'node-changed' : '';

            const roleBadge =
              role === 'primary' && sn.state === 'alive'
                ? '<span class="px-1.5 py-0.5 rounded bg-slate-900 text-white text-[10px] font-semibold uppercase">PRIMARY</span>'
                : '<span class="px-1.5 py-0.5 rounded bg-slate-100 text-slate-600 border border-slate-200 text-[10px] font-semibold uppercase">REPLICA</span>';

            const gatingBadge = stats
              ? stats.active
                ? '<span class="text-[10px] font-mono-code text-emerald-700">Reads Active</span>'
                : '<span class="text-[10px] font-mono-code text-amber-700 font-semibold">Read-Gated (503)</span>'
              : '<span class="text-[10px] font-mono-code text-rose-600">Offline</span>';

            return `<div class="p-3 rounded-md border border-slate-200 bg-slate-50/60 space-y-2 ${changedCls}">
              <div class="flex items-center justify-between gap-2">
                <div class="flex items-center gap-1.5">
                  <span class="font-mono-code text-xs font-semibold text-slate-900">${escapeHtml(sn.node_id)}</span>
                  ${roleBadge}
                </div>
                ${statusBadge(sn.state)}
              </div>

              <div class="flex items-center justify-between text-[11px] text-slate-500">
                <span>boot: <code class="font-mono-code text-slate-700">${escapeHtml(meta.boot_id || stats?.boot_id?.slice(0, 8) || '-')}</code></span>
                ${gatingBadge}
              </div>

              <div>
                <div class="flex justify-between text-[10px] text-slate-500 mb-0.5">
                  <span>Heartbeat age</span>
                  <span class="font-mono-code">${escapeHtml(hbAge)}s / 4.0s</span>
                </div>
                <div class="w-full h-1.5 bg-slate-200 rounded-full overflow-hidden">
                  <div class="h-full ${hbBarColor}" style="width: ${hbPct}%"></div>
                </div>
              </div>

              <div class="grid grid-cols-4 gap-1 pt-1 border-t border-slate-200/80 text-center">
                <div>
                  <div class="text-[10px] text-slate-400">Req</div>
                  <div class="font-mono-code text-xs font-semibold text-slate-800">${stats ? stats.requests : '-'}</div>
                </div>
                <div>
                  <div class="text-[10px] text-slate-400">Res</div>
                  <div class="font-mono-code text-xs font-semibold text-slate-800">${stats ? stats.resources : '-'}</div>
                </div>
                <div>
                  <div class="text-[10px] text-slate-400">Total</div>
                  <div class="font-mono-code text-xs font-semibold text-slate-800">${stats ? stats.total : '-'}</div>
                </div>
                <div>
                  <div class="text-[10px] text-slate-400">MaxVer</div>
                  <div class="font-mono-code text-[11px] text-slate-700 truncate" title="${stats ? stats.max_version : ''}">
                    ${stats ? String(stats.max_version).slice(-6) : '-'}
                  </div>
                </div>
              </div>
            </div>`;
          })
          .join('');

        return `<div class="border border-slate-200 rounded-lg p-3.5 bg-white space-y-3">
          <div class="flex items-center justify-between">
            <div class="flex items-center gap-2">
              <span class="text-sm font-semibold text-slate-900">Shard ${sh.shard}</span>
              ${shBadge}
            </div>
            ${parityHtml}
          </div>
          <div class="space-y-2.5">${nodeCards || '<div class="text-xs text-slate-400">No nodes registered</div>'}</div>
        </div>`;
      })
      .join('');
  }

  // Distribution bars
  const shardTotals = shards.map((sh) => {
    const liveStats = (sh.nodes || []).map((n) => n.stats).filter(Boolean);
    const maxTotal = liveStats.reduce((m, s) => Math.max(m, s.total || 0), 0);
    const maxReq = liveStats.reduce((m, s) => Math.max(m, s.requests || 0), 0);
    const maxRes = liveStats.reduce((m, s) => Math.max(m, s.resources || 0), 0);
    return { shard: sh.shard, total: maxTotal, req: maxReq, res: maxRes };
  });
  const grandTotal = shardTotals.reduce((a, b) => a + b.total, 0);
  document.getElementById('distribution-bars').innerHTML = shardTotals.length
    ? shardTotals
        .map((st) => {
          const pct = grandTotal ? Math.round((st.total / grandTotal) * 100) : 0;
          return `<div class="space-y-1 text-xs">
            <div class="flex justify-between">
              <span class="font-medium text-slate-800">Shard ${st.shard}</span>
              <span class="font-mono-code text-slate-600">${st.total} keys (${pct}%) · req:${st.req} res:${st.res}</span>
            </div>
            <div class="w-full h-2.5 bg-slate-100 rounded-full overflow-hidden">
              <div class="h-full bg-slate-800 transition-all duration-300" style="width: ${pct}%"></div>
            </div>
          </div>`;
        })
        .join('')
    : '<div class="text-xs text-slate-400">No shard statistics available.</div>';

  // Services Health List
  const { reqHealth, reqReady, matchHealth, matchReady, coordHealth, coordReady } = state.health;
  const svcRows = [
    {
      name: 'request-service',
      h: reqHealth,
      r: reqReady,
      extra: reqHealth?.data?.pod ? `pod: ${reqHealth.data.pod}` : '',
    },
    {
      name: 'matching-service',
      h: matchHealth,
      r: matchReady,
      extra: matchHealth?.data
        ? `pod: ${matchHealth.data.pod || '-'} · mq_connected: ${matchHealth.data.mq_connected}`
        : '',
    },
    {
      name: 'coordinator',
      h: coordHealth,
      r: coordReady,
      extra: `shards: ${state.nodesData?.shard_count ?? 3}`,
    },
  ];
  document.getElementById('services-health-list').innerHTML = svcRows
    .map(
      (s) => `<div class="flex items-center justify-between p-2.5 rounded-md border border-slate-200 bg-slate-50">
        <div>
          <div class="font-mono-code font-semibold text-slate-900">${escapeHtml(s.name)}</div>
          <div class="text-[11px] text-slate-500 font-mono-code">${escapeHtml(s.extra || '-')}</div>
        </div>
        <div class="flex items-center gap-1.5">
          <span class="px-2 py-0.5 rounded border text-[11px] font-mono-code ${
            s.h?.ok ? 'bg-emerald-50 text-emerald-800 border-emerald-200' : 'bg-rose-50 text-rose-800 border-rose-200'
          }">health: ${s.h?.ok ? '200' : s.h?.status ?? 0}</span>
          <span class="px-2 py-0.5 rounded border text-[11px] font-mono-code ${
            s.r?.ok ? 'bg-emerald-50 text-emerald-800 border-emerald-200' : 'bg-amber-50 text-amber-800 border-amber-200'
          }">ready: ${s.r?.ok ? '200' : s.r?.status ?? 0}</span>
        </div>
      </div>`
    )
    .join('');

  // RabbitMQ Queues
  const mqEl = document.getElementById('mq-queues-panel');
  if (state.mqQueues?.ok && Array.isArray(state.mqQueues.data)) {
    const priority = ['requests.match', 'requests.match.retry', 'requests.match.dlq'];
    const sorted = [...state.mqQueues.data].sort((a, b) => {
      const ia = priority.indexOf(a.name);
      const ib = priority.indexOf(b.name);
      if (ia !== -1 && ib !== -1) return ia - ib;
      if (ia !== -1) return -1;
      if (ib !== -1) return 1;
      return String(a.name).localeCompare(String(b.name));
    });
    if (sorted.length === 0) {
      mqEl.innerHTML = `<div class="p-3 rounded border border-slate-200 bg-slate-50 text-slate-500">No queues declared yet. Queues appear once request-service or matching-service connects.</div>`;
    } else {
      mqEl.innerHTML = `<div class="overflow-x-auto border border-slate-200 rounded-md">
        <table class="min-w-full divide-y divide-slate-200 text-xs">
          <thead class="bg-slate-50 text-[10px] uppercase text-slate-500">
            <tr>
              <th class="px-3 py-2 text-left font-semibold">Queue</th>
              <th class="px-3 py-2 text-right font-semibold">Ready</th>
              <th class="px-3 py-2 text-right font-semibold">Unacked</th>
              <th class="px-3 py-2 text-right font-semibold">Total</th>
              <th class="px-3 py-2 text-right font-semibold">Consumers</th>
              <th class="px-3 py-2 text-right font-semibold">State</th>
            </tr>
          </thead>
          <tbody class="divide-y divide-slate-100 bg-white">
            ${sorted
              .map(
                (q) => `<tr>
                  <td class="px-3 py-2 font-mono-code font-medium text-slate-900">${escapeHtml(q.name)}</td>
                  <td class="px-3 py-2 text-right font-mono-code">${q.messages_ready ?? 0}</td>
                  <td class="px-3 py-2 text-right font-mono-code">${q.messages_unacknowledged ?? 0}</td>
                  <td class="px-3 py-2 text-right font-mono-code font-semibold">${q.messages ?? 0}</td>
                  <td class="px-3 py-2 text-right font-mono-code">${q.consumers ?? 0}</td>
                  <td class="px-3 py-2 text-right font-mono-code ${q.state === 'running' ? 'text-emerald-700' : 'text-amber-700'}">${escapeHtml(q.state || '-')}</td>
                </tr>`
              )
              .join('')}
          </tbody>
        </table>
      </div>`;
    }
  } else {
    mqEl.innerHTML = `<div class="p-3 rounded border border-slate-200 bg-slate-50 text-slate-600">
      RabbitMQ Management API unavailable (HTTP ${state.mqQueues?.status ?? 0}). Queue telemetry activates automatically when RabbitMQ management port 15672 is reachable.
    </div>`;
  }

  // Timeline
  const tl = document.getElementById('topology-timeline');
  tl.innerHTML = state.timelineEvents.length
    ? state.timelineEvents
        .map((ev) => {
          const badgeCls = {
            ok: 'text-emerald-700',
            warn: 'text-amber-700',
            error: 'text-rose-700',
            info: 'text-slate-600',
          }[ev.kind] || 'text-slate-600';
          return `<div class="py-1.5 flex items-baseline gap-2.5">
            <span class="font-mono-code text-[11px] text-slate-400 shrink-0">${escapeHtml(ev.ts)}</span>
            <span class="${badgeCls} font-medium">${escapeHtml(ev.message)}</span>
          </div>`;
        })
        .join('')
    : '<div class="py-3 text-slate-400">Observing cluster state…</div>';
}

function renderApiConsole(allLogs) {
  const hidePolls = document.getElementById('console-hide-polls').checked;
  const filter = document.getElementById('console-filter').value;

  const filtered = allLogs.filter((l) => {
    if (hidePolls && l.isPoll) return false;
    if (filter === '2xx') return l.status >= 200 && l.status < 300;
    if (filter === '4xx') return l.status >= 400 && l.status < 500;
    if (filter === '5xx') return l.status === 0 || l.status >= 500;
    return true;
  });

  document.getElementById('console-count').textContent = String(filtered.length);

  const latestNonPoll = allLogs.find((l) => !l.isPoll) || allLogs[0];
  document.getElementById('console-latest').textContent = latestNonPoll
    ? `${latestNonPoll.method} ${latestNonPoll.displayPath} -> ${latestNonPoll.status || 'ERR'} (${latestNonPoll.durationMs}ms)`
    : 'No calls yet';

  const container = document.getElementById('console-entries');
  if (filtered.length === 0) {
    container.innerHTML = `<div class="py-4 text-center text-slate-400">No API calls matching current filter. Trigger an action above or uncheck "Hide auto-poll requests".</div>`;
    return;
  }

  container.innerHTML = filtered
    .slice(0, 60)
    .map((l) => {
      const statusCls =
        l.status >= 200 && l.status < 300
          ? 'bg-emerald-50 text-emerald-800 border-emerald-200'
          : l.status >= 400 && l.status < 500
          ? 'bg-amber-50 text-amber-800 border-amber-200'
          : 'bg-rose-50 text-rose-800 border-rose-200';
      const unavailTag = l.unavailableShards
        ? `<span class="px-1.5 py-0.5 rounded bg-amber-100 text-amber-900 font-mono-code text-[10px]">X-Unavailable-Shards: ${escapeHtml(l.unavailableShards.join(','))}</span>`
        : '';
      const reqJson = l.requestBody ? JSON.stringify(l.requestBody, null, 2) : null;
      const resJson = l.responseBody ? JSON.stringify(l.responseBody, null, 2) : null;

      return `<details class="bg-white border border-slate-200 rounded-md px-3 py-1.5">
        <summary class="cursor-pointer flex flex-wrap items-center justify-between gap-2 list-none">
          <div class="flex flex-wrap items-center gap-2 font-mono-code text-[11px]">
            <span class="text-slate-400">${escapeHtml(l.ts.slice(11, 19))}</span>
            <span class="px-1.5 py-0.5 rounded bg-slate-100 text-slate-800 font-semibold">${escapeHtml(l.method)}</span>
            <span class="text-slate-900">${escapeHtml(l.displayPath)}</span>
            <span class="text-slate-400 text-[10px]">[${escapeHtml(l.serviceLabel)}]</span>
            ${unavailTag}
          </div>
          <div class="flex items-center gap-2 font-mono-code text-[11px]">
            <span class="text-slate-400">${l.durationMs}ms</span>
            <span class="px-1.5 py-0.5 rounded border font-semibold ${statusCls}">${l.status || 'ERR'}</span>
          </div>
        </summary>
        <div class="mt-2 pt-2 border-t border-slate-100 grid grid-cols-1 md:grid-cols-2 gap-2">
          ${
            reqJson
              ? `<div>
                  <div class="text-[10px] font-semibold uppercase text-slate-400 mb-1">Request JSON</div>
                  <pre class="p-2 rounded bg-slate-50 border border-slate-200 font-mono-code text-[11px] overflow-x-auto max-h-40">${escapeHtml(reqJson)}</pre>
                </div>`
              : ''
          }
          <div class="${reqJson ? '' : 'md:col-span-2'}">
            <div class="text-[10px] font-semibold uppercase text-slate-400 mb-1">Response JSON</div>
            <pre class="p-2 rounded bg-slate-50 border border-slate-200 font-mono-code text-[11px] overflow-x-auto max-h-40">${escapeHtml(resJson || '(empty)')}</pre>
          </div>
        </div>
      </details>`;
    })
    .join('');
}

function renderAll() {
  renderHeader();
  renderRequestsTab();
  renderBurstTelemetry();
  renderResourcesTab();
  renderClusterTab();
}

// ------------------------------------------------------------------ Modal & Inspectors
function openDetailModal(kind, data) {
  state.modal = { kind, data };
  const modal = document.getElementById('detail-modal');
  const title = document.getElementById('modal-title');
  const body = document.getElementById('modal-body');

  const id = data.id || data.requestId || data.resourceId;
  const key = kind === 'request' ? `req:${id}` : `res:${id}`;
  title.textContent = `${kind === 'request' ? 'Emergency Request' : 'Resource / Volunteer'} — ${id}`;

  let controlsHtml = '';
  if (kind === 'request') {
    const st = String(data.status || '').toUpperCase();
    const transitions = REQUEST_TRANSITIONS[st] || [];
    controlsHtml = `
      <div class="p-3 rounded-md bg-slate-50 border border-slate-200 space-y-2.5">
        <div class="flex flex-wrap items-center justify-between gap-2">
          <span class="font-semibold text-slate-800">Actions &amp; State Machine Tester</span>
          <div class="flex flex-wrap gap-1.5">
            <button type="button" data-modal-action="match" data-id="${escapeHtml(id)}"
              class="px-2.5 py-1 rounded bg-blue-600 hover:bg-blue-700 text-white font-medium">POST /match/{id}</button>
            <button type="button" data-modal-action="route" data-key="${escapeHtml(key)}"
              class="px-2.5 py-1 rounded border border-slate-300 bg-white hover:bg-slate-100 text-slate-700 font-medium">Inspect Route</button>
          </div>
        </div>
        <div class="flex flex-wrap items-center gap-1.5">
          <span class="text-slate-500">Valid transitions:</span>
          ${
            transitions.length
              ? transitions
                  .map(
                    (t) => `<button type="button" data-modal-action="req-status" data-id="${escapeHtml(id)}" data-status="${escapeHtml(t)}"
                      class="px-2 py-0.5 rounded border border-slate-300 bg-white hover:bg-slate-100 font-mono-code">${escapeHtml(t)}</button>`
                  )
                  .join('')
              : '<span class="text-slate-400">None (terminal status)</span>'
          }
        </div>
        <div class="flex flex-wrap items-center gap-2 pt-1 border-t border-slate-200">
          <span class="text-slate-500">Test any status (<code class="font-mono-code">PUT /status</code>):</span>
          <select id="modal-custom-req-status" class="rounded border border-slate-300 bg-white px-2 py-1 text-xs font-mono-code">
            ${ALL_REQUEST_STATUSES.map((s) => `<option value="${s}">${s}</option>`).join('')}
          </select>
          <button type="button" id="modal-custom-req-status-btn" data-id="${escapeHtml(id)}"
            class="px-2.5 py-1 rounded border border-slate-300 bg-white hover:bg-slate-100 font-medium">Send PUT</button>
        </div>
      </div>
    `;
  } else {
    controlsHtml = `
      <div class="p-3 rounded-md bg-slate-50 border border-slate-200 flex flex-wrap items-center justify-between gap-2">
        <div class="flex flex-wrap items-center gap-2">
          <button type="button" data-modal-action="res-status" data-id="${escapeHtml(id)}" data-status="AVAILABLE"
            class="px-2.5 py-1 rounded border border-emerald-300 bg-emerald-50 hover:bg-emerald-100 text-emerald-800 font-medium">Set AVAILABLE</button>
          <button type="button" data-modal-action="res-status" data-id="${escapeHtml(id)}" data-status="UNAVAILABLE"
            class="px-2.5 py-1 rounded border border-slate-300 bg-white hover:bg-slate-100 text-slate-700 font-medium">Set UNAVAILABLE</button>
        </div>
        <button type="button" data-modal-action="route" data-key="${escapeHtml(key)}"
          class="px-2.5 py-1 rounded border border-slate-300 bg-white hover:bg-slate-100 text-slate-700 font-medium">Inspect Route</button>
      </div>
    `;
  }

  body.innerHTML = `
    <div class="flex flex-wrap items-center gap-2">
      ${statusBadge(data.status)}
      <span class="font-mono-code text-slate-600">key: ${escapeHtml(key)}</span>
    </div>
    ${controlsHtml}
    <div>
      <div class="text-[10px] font-semibold uppercase text-slate-400 mb-1">Full Backend JSON Document</div>
      <pre class="p-3 rounded-md bg-slate-50 border border-slate-200 font-mono-code text-[11px] overflow-x-auto">${escapeHtml(JSON.stringify(data, null, 2))}</pre>
    </div>
  `;
  modal.classList.remove('hidden');
}

function closeModal() {
  state.modal = null;
  document.getElementById('detail-modal').classList.add('hidden');
}

async function inspectRouteAndData(key) {
  const cleanKey = key.trim();
  if (!cleanKey) return;
  document.getElementById('route-key-input').value = cleanKey;
  switchTab('cluster');

  const out = document.getElementById('route-inspect-result');
  out.innerHTML = '<div class="text-slate-500">Querying Coordinator route &amp; quorum read…</div>';

  const [routeRes, dataRes] = await Promise.all([getRoute(cleanKey), getCoordinatorData(cleanKey)]);
  if (!routeRes.ok) {
    out.innerHTML = `<div class="text-rose-700">GET /admin/route failed (HTTP ${routeRes.status}): ${escapeHtml(JSON.stringify(routeRes.data))}</div>`;
    return;
  }

  const r = routeRes.data;
  const nodePills = (r.nodes || [])
    .map((n) => `<span class="inline-flex items-center gap-1 mr-1.5">${escapeHtml(n.node_id)} ${statusBadge(n.state)}</span>`)
    .join('');

  let dataHtml = '';
  if (dataRes.ok && dataRes.data) {
    dataHtml = `
      <div class="mt-2 pt-2 border-t border-slate-200 space-y-1.5">
        <div class="flex flex-wrap items-center gap-3 font-mono-code text-[11px] text-slate-700">
          <span>Quorum Read: <strong class="text-emerald-700">200 OK</strong></span>
          <span>version: <strong>${escapeHtml(dataRes.data.version)}</strong></span>
          <span>shard: <strong>${escapeHtml(dataRes.data.shard)}</strong></span>
          <span>answered by: <strong>${escapeHtml(dataRes.data.node || '-')}</strong></span>
        </div>
        <pre class="p-2 rounded bg-white border border-slate-200 font-mono-code text-[11px] overflow-x-auto max-h-48">${escapeHtml(JSON.stringify(dataRes.data.value, null, 2))}</pre>
      </div>
    `;
  } else {
    dataHtml = `<div class="mt-2 pt-2 border-t border-slate-200 text-amber-800 font-mono-code text-[11px]">
      Coordinator /internal/data/${escapeHtml(cleanKey)} -> HTTP ${dataRes.status}: ${escapeHtml(dataRes.data?.detail || 'not found')}
    </div>`;
  }

  out.innerHTML = `
    <div class="space-y-1.5">
      <div class="flex flex-wrap items-center gap-3">
        <span>Key: <code class="font-mono-code font-semibold text-slate-900">${escapeHtml(r.key)}</code></span>
        <span class="px-2 py-0.5 rounded bg-slate-900 text-white font-mono-code text-[11px]">Shard ${escapeHtml(r.hash_mod)}</span>
      </div>
      <div class="flex flex-wrap items-center gap-1 pt-0.5"><span class="text-slate-500 mr-1">Replicas:</span>${nodePills || '-'}</div>
      ${dataHtml}
    </div>
  `;
}

// ------------------------------------------------------------------ Burst Demo
async function startBurstDemo(e) {
  e.preventDefault();
  if (state.burst.running) return;

  const count = Math.max(1, Math.min(100, Number(document.getElementById('burst-count').value) || 12));
  const type = document.getElementById('burst-type').value;
  const strategy = document.getElementById('burst-loc-strategy').value;
  const autoResources = document.getElementById('burst-auto-resources').checked;

  const locFor = (i) => {
    if (strategy === 'round_robin') return CITIES[i % CITIES.length];
    return CITIES.find((c) => c.name === strategy) || strategy;
  };

  state.burst = {
    running: true,
    stopRequested: false,
    ids: [],
    count,
    submitMs: 0,
    autoResources,
    startedAt: Date.now(),
    settled: false,
    docs: [],
    errors: 0,
  };
  document.getElementById('burst-submit-btn').disabled = true;
  document.getElementById('burst-stop-btn').disabled = false;
  renderBurstTelemetry();

  try {
    if (autoResources) {
      showToast(`Registering ${count} matching ${type} resources…`, 'info');
      await runPool(Array.from({ length: count }, (_, i) => i), 8, (i) =>
        registerResource({ type, location: locFor(i), availability: true, name: `Burst-${type}-${i + 1}` })
      );
    }

    const t0 = performance.now();
    const indices = Array.from({ length: count }, (_, i) => i);
    const reqResults = await runPool(indices, 10, (i) =>
      createRequest({ type, location: locFor(i), details: `Burst demo #${i + 1}` })
    );
    state.burst.submitMs = Math.round(performance.now() - t0);
    state.burst.startedAt = Date.now();

    const ids = [];
    for (const r of reqResults) {
      if (r.data?.id) ids.push(r.data.id);
      else state.burst.errors++;
    }
    state.burst.ids = ids;
    renderBurstTelemetry();
    showToast(`Burst submitted ${ids.length} requests in ${state.burst.submitMs}ms`, 'success');

    // Requests are tracked until none remain PENDING or 60s elapses.
    const idSet = new Set(ids);
    while (!state.burst.stopRequested && Date.now() - state.burst.startedAt < 60000) {
      const [listRes] = await Promise.all([listRequests({}, { isPoll: true }), getMqQueues({ isPoll: true })]);
      if (listRes.ok && Array.isArray(listRes.data)) {
        const subset = listRes.data.filter((d) => idSet.has(d.id));
        state.burst.docs = subset;
        const pending = subset.filter((d) => d.status === 'PENDING').length;
        renderBurstTelemetry();
        if (subset.length >= ids.length && pending === 0) {
          state.burst.settled = true;
          break;
        }
      }
      await new Promise((res) => setTimeout(res, 1100));
    }
  } finally {
    state.burst.running = false;
    document.getElementById('burst-submit-btn').disabled = false;
    document.getElementById('burst-stop-btn').disabled = true;
    renderBurstTelemetry();
    await refreshAll({ isPoll: true });
  }
}

// ------------------------------------------------------------------ Tab & Polling
function switchTab(tab) {
  state.activeTab = tab;
  for (const name of ['requests', 'resources', 'cluster']) {
    const panel = document.getElementById(`panel-${name}`);
    const btn = document.querySelector(`.tab-btn[data-tab="${name}"]`);
    if (name === tab) {
      panel.classList.remove('hidden');
      btn.classList.add('border-slate-900', 'text-slate-900', 'bg-slate-50');
      btn.classList.remove('border-transparent', 'text-slate-500');
    } else {
      panel.classList.add('hidden');
      btn.classList.remove('border-slate-900', 'text-slate-900', 'bg-slate-50');
      btn.classList.add('border-transparent', 'text-slate-500');
    }
  }
}

function restartPollingTimer() {
  if (state.pollTimer) {
    clearInterval(state.pollTimer);
    state.pollTimer = null;
  }
  const dot = document.getElementById('poll-indicator');
  if (state.pollIntervalMs > 0) {
    dot.classList.remove('bg-slate-400');
    dot.classList.add('bg-emerald-500', 'pulse-dot');
    state.pollTimer = setInterval(() => refreshAll({ isPoll: true }), state.pollIntervalMs);
  } else {
    dot.classList.remove('bg-emerald-500', 'pulse-dot');
    dot.classList.add('bg-slate-400');
  }
}

// ------------------------------------------------------------------ Actions & Wiring
async function handleRequestStatusChange(id, targetStatus) {
  const res = await updateRequestStatus(id, targetStatus);
  if (res.ok) {
    showToast(`Request ${shortId(id)} -> ${res.data.status}`, 'success');
    await refreshAll({ isPoll: true });
    if (state.modal?.kind === 'request' && (state.modal.data.id === id || state.modal.data.requestId === id)) {
      openDetailModal('request', res.data);
    }
  } else {
    showToast(`HTTP ${res.status}: ${res.data?.detail || 'Update failed'}`, res.status === 409 ? 'warn' : 'error');
  }
}

async function handleManualMatch(id) {
  const res = await matchRequest(id);
  if (res.ok) {
    const d = res.data;
    if (d.result === 'matched') {
      showToast(`Matched ${shortId(id)} -> ${shortId(d.resource?.id)} (${d.distance_km} km)`, 'success');
    } else {
      showToast(`Match result: ${d.result}`, 'info');
    }
    await refreshAll({ isPoll: true });
    if (state.modal?.kind === 'request' && d.request) {
      openDetailModal('request', d.request);
    }
  } else {
    showToast(`HTTP ${res.status}: ${res.data?.detail || 'No match available'}`, res.status === 409 ? 'warn' : 'error');
  }
}

async function handleResourceStatusChange(id, targetStatus) {
  const res = await updateResourceStatus(id, targetStatus);
  if (res.ok) {
    showToast(`Resource ${shortId(id)} -> ${res.data.status}`, 'success');
    await refreshAll({ isPoll: true });
    if (state.modal?.kind === 'resource' && (state.modal.data.id === id || state.modal.data.resourceId === id)) {
      openDetailModal('resource', res.data);
    }
  } else {
    showToast(`HTTP ${res.status}: ${res.data?.detail || 'Update failed'}`, res.status === 409 ? 'warn' : 'error');
  }
}

function wireEvents() {
  // Tabs
  document.querySelectorAll('.tab-btn').forEach((btn) => {
    btn.addEventListener('click', () => switchTab(btn.dataset.tab));
  });
  document.getElementById('degraded-goto-cluster').addEventListener('click', () => switchTab('cluster'));

  // Refresh controls
  document.getElementById('poll-interval').addEventListener('change', (e) => {
    state.pollIntervalMs = Number(e.target.value);
    restartPollingTimer();
  });
  document.getElementById('refresh-now-btn').addEventListener('click', () => refreshAll({ isPoll: false }));

  // Location mode toggles & presets
  document.querySelectorAll('[data-loc-target]').forEach((btn) => {
    btn.addEventListener('click', () => setLocationMode(btn.dataset.locTarget, btn.dataset.mode));
  });
  document.querySelectorAll('.city-preset').forEach((btn) => {
    btn.addEventListener('click', () => {
      const t = btn.dataset.target;
      document.getElementById(`${t}-loc-name`).value = btn.dataset.name;
      document.getElementById(`${t}-loc-lat`).value = btn.dataset.lat;
      document.getElementById(`${t}-loc-lon`).value = btn.dataset.lon;
      document.getElementById(`${t}-loc-geo-name`).value = btn.dataset.name;
    });
  });

  // Create Request
  document.getElementById('create-request-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    const partialBox = document.getElementById('req-partial-save-box');
    partialBox.classList.add('hidden');

    const payload = {
      type: document.getElementById('req-type').value,
      location: readLocationPayload('req'),
      details: document.getElementById('req-details').value.trim(),
    };
    const res = await createRequest(payload);
    if (res.ok) {
      showToast(`Request ${shortId(res.data.id)} created (201)`, 'success');
      await refreshAll({ isPoll: true });
    } else if (res.status === 503 && res.data?.id) {
      partialBox.classList.remove('hidden');
      document.getElementById('req-partial-save-msg').textContent =
        `Saved request ${res.data.id} in sharded storage (${res.data.detail})`;
      document.getElementById('req-partial-match-btn').onclick = () => handleManualMatch(res.data.id);
      document.getElementById('req-partial-view-btn').onclick = async () => {
        const g = await getRequest(res.data.id);
        if (g.ok) openDetailModal('request', g.data);
      };
      showToast('HTTP 503: Stored in shard, RabbitMQ unavailable', 'warn');
      await refreshAll({ isPoll: true });
    } else {
      showToast(`HTTP ${res.status}: ${JSON.stringify(res.data?.detail || res.data)}`, 'error');
    }
  });

  // Burst Demo
  document.querySelectorAll('.burst-preset').forEach((btn) => {
    btn.addEventListener('click', () => {
      document.getElementById('burst-count').value = btn.dataset.burstN;
    });
  });
  document.getElementById('burst-form').addEventListener('submit', startBurstDemo);
  document.getElementById('burst-stop-btn').addEventListener('click', () => {
    state.burst.stopRequested = true;
  });

  // Lookup Request by ID
  document.getElementById('lookup-request-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    const id = document.getElementById('lookup-request-id').value.trim();
    if (!id) return;
    const res = await getRequest(id);
    if (res.ok) openDetailModal('request', res.data);
    else showToast(`HTTP ${res.status}: ${res.data?.detail || 'Lookup failed'}`, res.status === 404 ? 'warn' : 'error');
  });

  // Filters
  document.getElementById('filter-req-status').addEventListener('change', (e) => {
    state.reqFilterStatus = e.target.value;
    refreshAll({ isPoll: false });
  });
  document.getElementById('filter-req-type').addEventListener('change', (e) => {
    state.reqFilterType = e.target.value;
    refreshAll({ isPoll: false });
  });
  document.getElementById('filter-res-status').addEventListener('change', (e) => {
    state.resFilterStatus = e.target.value;
    refreshAll({ isPoll: false });
  });
  document.getElementById('filter-res-type').addEventListener('change', (e) => {
    state.resFilterType = e.target.value;
    refreshAll({ isPoll: false });
  });

  // Register Resource
  document.getElementById('create-resource-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    const payload = {
      type: document.getElementById('res-type').value,
      location: readLocationPayload('res'),
      availability: document.getElementById('res-availability').checked,
    };
    const name = document.getElementById('res-name').value.trim();
    if (name) payload.name = name;

    const res = await registerResource(payload);
    if (res.ok) {
      showToast(`Resource ${shortId(res.data.id)} registered (201)`, 'success');
      await refreshAll({ isPoll: true });
    } else {
      showToast(`HTTP ${res.status}: ${JSON.stringify(res.data?.detail || res.data)}`, 'error');
    }
  });

  // Lookup Resource by ID
  document.getElementById('lookup-resource-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    const id = document.getElementById('lookup-resource-id').value.trim();
    if (!id) return;
    const res = await getResource(id);
    if (res.ok) openDetailModal('resource', res.data);
    else showToast(`HTTP ${res.status}: ${res.data?.detail || 'Lookup failed'}`, res.status === 404 ? 'warn' : 'error');
  });

  // Delegated table clicks (Requests & Resources)
  document.addEventListener('click', async (e) => {
    const btn = e.target.closest('[data-action]');
    if (!btn) return;
    const action = btn.dataset.action;
    if (action === 'copy') {
      await navigator.clipboard?.writeText(btn.dataset.text || '');
      showToast(`Copied ${shortId(btn.dataset.text)}`, 'info');
    } else if (action === 'view-request') {
      const res = await getRequest(btn.dataset.id);
      if (res.ok) openDetailModal('request', res.data);
      else showToast(`HTTP ${res.status}: ${res.data?.detail || 'Not found'}`, 'error');
    } else if (action === 'view-resource') {
      const res = await getResource(btn.dataset.id);
      if (res.ok) openDetailModal('resource', res.data);
      else showToast(`HTTP ${res.status}: ${res.data?.detail || 'Not found'}`, 'error');
    } else if (action === 'req-status') {
      await handleRequestStatusChange(btn.dataset.id, btn.dataset.status);
    } else if (action === 'req-match') {
      await handleManualMatch(btn.dataset.id);
    } else if (action === 'res-status') {
      await handleResourceStatusChange(btn.dataset.id, btn.dataset.status);
    } else if (action === 'route-key') {
      await inspectRouteAndData(btn.dataset.key);
    }
  });

  // Modal actions
  document.getElementById('modal-close-btn').addEventListener('click', closeModal);
  document.getElementById('detail-modal').addEventListener('click', (e) => {
    if (e.target.id === 'detail-modal') closeModal();
  });
  document.getElementById('modal-body').addEventListener('click', async (e) => {
    const customBtn = e.target.closest('#modal-custom-req-status-btn');
    if (customBtn) {
      const status = document.getElementById('modal-custom-req-status').value;
      await handleRequestStatusChange(customBtn.dataset.id, status);
      return;
    }
    const btn = e.target.closest('[data-modal-action]');
    if (!btn) return;
    const act = btn.dataset.modalAction;
    if (act === 'match') await handleManualMatch(btn.dataset.id);
    else if (act === 'req-status') await handleRequestStatusChange(btn.dataset.id, btn.dataset.status);
    else if (act === 'res-status') await handleResourceStatusChange(btn.dataset.id, btn.dataset.status);
    else if (act === 'route') {
      closeModal();
      await inspectRouteAndData(btn.dataset.key);
    }
  });

  // Cluster helpers: Route inspector, Seed, Verify, LB Probe, Timeline clear
  document.getElementById('route-inspect-form').addEventListener('submit', (e) => {
    e.preventDefault();
    inspectRouteAndData(document.getElementById('route-key-input').value);
  });
  document.getElementById('route-fill-req').addEventListener('click', () => {
    const last = state.requests[state.requests.length - 1];
    if (!last) return showToast('No requests available yet', 'warn');
    inspectRouteAndData(`req:${last.id}`);
  });
  document.getElementById('route-fill-res').addEventListener('click', () => {
    const last = state.resources[state.resources.length - 1];
    if (!last) return showToast('No resources available yet', 'warn');
    inspectRouteAndData(`res:${last.id}`);
  });

  document.getElementById('seed-demo-btn').addEventListener('click', async () => {
    const out = document.getElementById('cluster-helper-output');
    out.classList.remove('hidden');
    out.textContent = 'Seeding 15 resources + 15 requests across 5 types & 3 cities…';
    const indices = Array.from({ length: 15 }, (_, i) => i);
    const resCreated = await runPool(indices, 6, (i) =>
      registerResource({ type: TYPES[i % TYPES.length], location: CITIES[i % CITIES.length], availability: true, name: `Seed-${i + 1}` })
    );
    const reqCreated = await runPool(indices, 6, (i) =>
      createRequest({ type: TYPES[i % TYPES.length], location: CITIES[i % CITIES.length], details: `Seeded request #${i + 1}` })
    );
    const okRes = resCreated.filter((r) => r.ok).length;
    const okReq = reqCreated.filter((r) => r.ok || r.status === 503).length;
    out.textContent = `Seeded ${okRes}/15 resources and ${okReq}/15 requests. Check Shard Key Distribution above.`;
    showToast(`Seeded ${okRes} resources + ${okReq} requests`, 'success');
    await refreshAll({ isPoll: true });
  });

  document.getElementById('verify-keys-btn').addEventListener('click', async () => {
    const out = document.getElementById('cluster-helper-output');
    out.classList.remove('hidden');
    const checks = [
      ...state.requests.map((r) => ({ kind: 'req', id: r.id })),
      ...state.resources.map((r) => ({ kind: 'res', id: r.id })),
    ];
    if (checks.length === 0) {
      out.textContent = 'No visible requests or resources loaded to verify.';
      return;
    }
    out.textContent = `Verifying ${checks.length} keys via GET /requests/{id} & GET /resources/{id}…`;
    const results = await runPool(checks, 8, (c) => (c.kind === 'req' ? getRequest(c.id) : getResource(c.id)));
    const okCount = results.filter((r) => r.ok).length;
    const failed = results.filter((r) => !r.ok);
    out.textContent =
      failed.length === 0
        ? `VERIFIED: ${okCount}/${checks.length} keys readable (100% available across shards/replicas).`
        : `PARTIAL: ${okCount}/${checks.length} readable (${failed.length} failed, e.g. HTTP ${failed[0].status}).`;
  });

  document.getElementById('lb-probe-btn').addEventListener('click', async () => {
    const box = document.getElementById('lb-probe-result');
    box.classList.remove('hidden');
    box.textContent = 'Probing 8x /api/health and 8x /ops/matching/health…';
    const [reqHits, matchHits] = await Promise.all([
      Promise.all(Array.from({ length: 8 }, () => getRequestHealth())),
      Promise.all(Array.from({ length: 8 }, () => getMatchingHealth())),
    ]);
    const tally = (arr) => {
      const m = {};
      for (const r of arr) {
        const k = r.ok ? r.data?.pod || 'ok' : `HTTP-${r.status}`;
        m[k] = (m[k] || 0) + 1;
      }
      return Object.entries(m)
        .map(([k, v]) => `${k}: ${v}`)
        .join(', ');
    };
    box.innerHTML = `
      <div><strong>request-service (8&times;):</strong> <span class="font-mono-code">${escapeHtml(tally(reqHits))}</span></div>
      <div><strong>matching-service (8&times;):</strong> <span class="font-mono-code">${escapeHtml(tally(matchHits))}</span></div>
    `;
  });

  document.getElementById('clear-timeline-btn').addEventListener('click', () => {
    state.timelineEvents = [];
    renderClusterTab();
  });

  // Console Drawer
  document.getElementById('console-toggle-bar').addEventListener('click', () => {
    state.consoleExpanded = !state.consoleExpanded;
    document.getElementById('console-drawer').classList.toggle('hidden', !state.consoleExpanded);
    document.getElementById('console-toggle-btn').textContent = state.consoleExpanded ? 'Collapse \u2193' : 'Expand \u2191';
  });
  document.getElementById('console-hide-polls').addEventListener('change', () => renderApiConsoleFromSub());
  document.getElementById('console-filter').addEventListener('change', () => renderApiConsoleFromSub());
  document.getElementById('console-clear-btn').addEventListener('click', () => clearApiLogs());
}

let latestLogsRef = [];
function renderApiConsoleFromSub() {
  renderApiConsole(latestLogsRef);
}

subscribeApiLogs((entries) => {
  latestLogsRef = entries;
  renderApiConsole(entries);
});

wireEvents();
restartPollingTimer();
refreshAll({ isPoll: false });
