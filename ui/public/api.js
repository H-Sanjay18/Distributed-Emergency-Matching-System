// API client + live request/response activity logger

const MAX_LOGS = 200;
const logs = [];
const listeners = new Set();
let logSeq = 0;

function encodeKeyPath(key) {
  return encodeURIComponent(String(key ?? '')).replace(/%3A/gi, ':');
}

function notifyLogs() {
  for (const fn of listeners) {
    try {
      fn(logs);
    } catch {
      // Subscriber UI errors are ignored.
    }
  }
}

export function subscribeApiLogs(fn) {
  listeners.add(fn);
  fn(logs);
  return () => listeners.delete(fn);
}

export function getApiLogs() {
  return logs;
}

export function clearApiLogs() {
  logs.length = 0;
  notifyLogs();
}

export async function apiFetch(
  path,
  {
    method = 'GET',
    body = null,
    query = null,
    isPoll = false,
    displayPath = null,
    serviceLabel = 'request-service',
  } = {}
) {
  let url = path;
  let queryStr = '';
  if (query && typeof query === 'object') {
    const params = new URLSearchParams();
    for (const [k, v] of Object.entries(query)) {
      if (v !== undefined && v !== null && String(v).trim() !== '') {
        params.set(k, String(v).trim());
      }
    }
    const qs = params.toString();
    if (qs) {
      url += (url.includes('?') ? '&' : '?') + qs;
      queryStr = '?' + qs;
    }
  }

  const headers = {};
  const init = { method, headers };
  if (body !== null && body !== undefined) {
    headers['Content-Type'] = 'application/json';
    init.body = JSON.stringify(body);
  }

  const startedAt = performance.now();
  let status = 0;
  let ok = false;
  let data = null;
  let unavailableShards = null;
  let errorMessage = null;

  try {
    const res = await fetch(url, init);
    status = res.status;
    ok = res.ok;
    const unavailHdr = res.headers.get('X-Unavailable-Shards');
    if (unavailHdr) {
      unavailableShards = unavailHdr
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean)
        .map(Number);
    }

    const rawText = await res.text();
    if (rawText) {
      try {
        data = JSON.parse(rawText);
      } catch {
        data = { raw: rawText };
      }
    }
  } catch (err) {
    errorMessage = err?.message || 'Network error';
    data = { detail: errorMessage };
  }

  const durationMs = Math.round(performance.now() - startedAt);
  const entry = {
    id: ++logSeq,
    ts: new Date().toISOString(),
    method,
    path: url,
    displayPath: (displayPath || path) + queryStr,
    serviceLabel,
    status,
    ok,
    durationMs,
    isPoll,
    unavailableShards,
    requestBody: body,
    responseBody: data,
    errorMessage,
  };

  logs.unshift(entry);
  if (logs.length > MAX_LOGS) {
    logs.length = MAX_LOGS;
  }
  notifyLogs();

  return {
    ok,
    status,
    data,
    durationMs,
    unavailableShards,
    errorMessage,
  };
}

// ------------------------------------------------------------------ Requests
export function createRequest(payload, opts = {}) {
  return apiFetch('/api/requests', {
    method: 'POST',
    body: payload,
    displayPath: '/requests',
    serviceLabel: 'request-service',
    ...opts,
  });
}

export function getRequest(id, opts = {}) {
  return apiFetch(`/api/requests/${encodeURIComponent(id)}`, {
    method: 'GET',
    displayPath: `/requests/${id}`,
    serviceLabel: 'request-service',
    ...opts,
  });
}

export function listRequests(filters = {}, opts = {}) {
  return apiFetch('/api/requests', {
    method: 'GET',
    query: filters,
    displayPath: '/requests',
    serviceLabel: 'request-service',
    ...opts,
  });
}

export function updateRequestStatus(id, status, opts = {}) {
  return apiFetch(`/api/requests/${encodeURIComponent(id)}/status`, {
    method: 'PUT',
    body: { status },
    displayPath: `/requests/${id}/status`,
    serviceLabel: 'request-service',
    ...opts,
  });
}

export function matchRequest(id, opts = {}) {
  return apiFetch(`/api/match/${encodeURIComponent(id)}`, {
    method: 'POST',
    displayPath: `/match/${id}`,
    serviceLabel: 'request-service -> matching-service',
    ...opts,
  });
}

// ------------------------------------------------------------------ Resources
export function registerResource(payload, opts = {}) {
  return apiFetch('/api/resources', {
    method: 'POST',
    body: payload,
    displayPath: '/resources',
    serviceLabel: 'request-service',
    ...opts,
  });
}

export function getResource(id, opts = {}) {
  return apiFetch(`/api/resources/${encodeURIComponent(id)}`, {
    method: 'GET',
    displayPath: `/resources/${id}`,
    serviceLabel: 'request-service',
    ...opts,
  });
}

export function listResources(filters = {}, opts = {}) {
  return apiFetch('/api/resources', {
    method: 'GET',
    query: filters,
    displayPath: '/resources',
    serviceLabel: 'request-service',
    ...opts,
  });
}

export function updateResourceStatus(id, status, opts = {}) {
  return apiFetch(`/api/resources/${encodeURIComponent(id)}/status`, {
    method: 'PUT',
    body: { status },
    displayPath: `/resources/${id}/status`,
    serviceLabel: 'request-service',
    ...opts,
  });
}

// ------------------------------------------------------------------ Admin / Coordinator
export function getNodes(opts = {}) {
  return apiFetch('/api/admin/nodes', {
    method: 'GET',
    displayPath: '/admin/nodes',
    serviceLabel: 'request-service -> coordinator',
    ...opts,
  });
}

export function getShards(opts = {}) {
  return apiFetch('/api/admin/shards', {
    method: 'GET',
    displayPath: '/admin/shards',
    serviceLabel: 'request-service -> coordinator',
    ...opts,
  });
}

export function getRoute(key, opts = {}) {
  const k = encodeKeyPath(key);
  return apiFetch(`/api/admin/route/${k}`, {
    method: 'GET',
    displayPath: `/admin/route/${key}`,
    serviceLabel: 'request-service -> coordinator',
    ...opts,
  });
}

export function getCoordinatorData(key, opts = {}) {
  const k = encodeKeyPath(key);
  return apiFetch(`/ops/coordinator/data/${k}`, {
    method: 'GET',
    displayPath: `/internal/data/${key}`,
    serviceLabel: 'coordinator',
    ...opts,
  });
}

// ------------------------------------------------------------------ Health & RabbitMQ Ops
export function getRequestHealth(opts = {}) {
  return apiFetch('/api/health', {
    method: 'GET',
    displayPath: '/health',
    serviceLabel: 'request-service',
    ...opts,
  });
}

export function getRequestReady(opts = {}) {
  return apiFetch('/api/ready', {
    method: 'GET',
    displayPath: '/ready',
    serviceLabel: 'request-service',
    ...opts,
  });
}

export function getMatchingHealth(opts = {}) {
  return apiFetch('/ops/matching/health', {
    method: 'GET',
    displayPath: '/health',
    serviceLabel: 'matching-service',
    ...opts,
  });
}

export function getMatchingReady(opts = {}) {
  return apiFetch('/ops/matching/ready', {
    method: 'GET',
    displayPath: '/ready',
    serviceLabel: 'matching-service',
    ...opts,
  });
}

export function getCoordinatorHealth(opts = {}) {
  return apiFetch('/ops/coordinator/health', {
    method: 'GET',
    displayPath: '/health',
    serviceLabel: 'coordinator',
    ...opts,
  });
}

export function getCoordinatorReady(opts = {}) {
  return apiFetch('/ops/coordinator/ready', {
    method: 'GET',
    displayPath: '/ready',
    serviceLabel: 'coordinator',
    ...opts,
  });
}

export function getMqQueues(opts = {}) {
  return apiFetch('/ops/mq/queues', {
    method: 'GET',
    displayPath: '/api/queues',
    serviceLabel: 'rabbitmq-mgmt',
    ...opts,
  });
}
