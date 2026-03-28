import http from 'k6/http';
import { check, sleep } from 'k6';

/**
 * Vanilla k6 → Hugi Loki push (JSON only).
 *
 * Hugi: POST /loki/api/v1/push, body `{ "streams": [...] }`, tenant from
 * `X-Scope-Orgid` (see src/ingest/http.rs). Each stream is a fixed label set
 * + many [timestamp_ns, line] pairs (see src/model.rs).
 *
 * Design: one (tenant, job) identity does not shuffle labels each request.
 * Each VU has a stable tenant and job; optional extra streams use slots
 * (vu, slot) → deterministic labels, same on every iteration (unlike xk6-loki’s
 * cartesian product of label values — see grafana/xk6-loki#labels).
 */

const BASE_URL = __ENV.HUGI_URL || 'http://localhost:8084';
const PUSH_PATH = '/loki/api/v1/push';

// Pool of tenants: VU i always uses TENANTS[i % TENANTS.length]
const TENANTS = (__ENV.HUGI_TENANTS || 'fake').split(',').map((s) => s.trim()).filter(Boolean);

// If set, every stream uses this job (stable across all VUs). Otherwise `${prefix}-vu{n}` per VU.
const FIXED_JOB = (__ENV.HUGI_JOB || '').trim();
const JOB_PREFIX = __ENV.HUGI_JOB_PREFIX || 'hugi-loadtest';

// How many distinct streams in one push (each slot has frozen labels for that VU)
const STREAMS_PER_PUSH = Number(__ENV.STREAMS_PER_PUSH || 10);

// Log lines per stream in one push
const LINES_PER_STREAM = Number(__ENV.LINES_PER_STREAM || 20);

// Approximate raw line size (logfmt-ish); increase to stress body size
const LINE_MIN_BYTES = Number(__ENV.LINE_MIN_BYTES || 200);
const LINE_MAX_BYTES = Number(__ENV.LINE_MAX_BYTES || 2048);

export const options = {
  vus: Number(__ENV.VUS || 1),
  iterations: Number(__ENV.ITERATIONS || 100),
};

/** Nanosecond timestamp string (Loki format). Monotonic-ish per call. */
function lokiTimestampNs(vu, iter, lineIndex) {
  const base = Date.now() * 1e6;
  const jitter = vu * 1_000_000 + iter * 10_000 + lineIndex;
  return String(Math.floor(base + jitter));
}

function tenantForVu(vu) {
  return TENANTS[(vu - 1) % TENANTS.length] || 'fake';
}

/**
 * Stable label set for this VU and stream slot — identical on every iteration.
 * `job` is stable per VU; other dimensions are indexed from fixed arrays.
 */
function stableStreamLabels(vu, streamSlot) {
  const clusters = ['k3d', 'minikube'];
  const namespaces = ['loki-prod', 'loki-dev'];
  const containers = [
    'distributor',
    'ingester',
    'querier',
    'query-frontend',
    'query-scheduler',
    'index-gateway',
    'compactor',
  ];
  const h = vu * 1_000 + streamSlot;
  return {
    job: FIXED_JOB || `${JOB_PREFIX}-vu${vu}`,
    format: 'logfmt',
    os: 'linux',
    cluster: clusters[h % clusters.length],
    namespace: namespaces[Math.floor(h / 3) % namespaces.length],
    container: containers[h % containers.length],
    instance: `k6-vu${vu}-slot${streamSlot}`,
  };
}

function randomInt(min, max) {
  return min + Math.floor(Math.random() * (max - min + 1));
}

/** logfmt-like line; length between LINE_MIN_BYTES and LINE_MAX_BYTES */
function makeLogLine(vu, iter, streamSlot, lineIndex) {
  const target = randomInt(LINE_MIN_BYTES, LINE_MAX_BYTES);
  const core = `ts=${lokiTimestampNs(vu, iter, lineIndex)} vu=${vu} iter=${iter} slot=${streamSlot} line=${lineIndex} msg=loadtest`;
  const padLen = Math.max(0, target - core.length - 8);
  const padding = 'x'.repeat(padLen);
  return `${core} pad=${padding}`;
}

function buildStreams(vu, iter) {
  const streams = [];
  for (let s = 0; s < STREAMS_PER_PUSH; s++) {
    const stream = stableStreamLabels(vu, s);
    const values = [];
    for (let l = 0; l < LINES_PER_STREAM; l++) {
      values.push([lokiTimestampNs(vu, iter, s * 1000 + l), makeLogLine(vu, iter, s, l)]);
    }
    streams.push({ stream, values });
  }
  return streams;
}

export default function () {
  const vu = __VU;
  const iter = __ITER;
  const tenant = tenantForVu(vu);
  const body = JSON.stringify({ streams: buildStreams(vu, iter) });

  const params = {
    headers: {
      'Content-Type': 'application/json',
      'X-Scope-Orgid': tenant,
    },
    timeout: '30s',
  };

  const res = http.post(`${BASE_URL}${PUSH_PATH}`, body, params);

  check(res, {
    'push 204': (r) => {
      const ok = r.status === 204;
      if (!ok) {
        console.error(`push failed status=${r.status} tenant=${tenant} body_len=${body.length} body_snip=${String(r.body).slice(0, 200)}`);
      }
      return ok;
    },
  });

  sleep(1);
}
