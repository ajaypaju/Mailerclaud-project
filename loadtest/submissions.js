// Load test: 100,000 POST /submissions — 80,000 unique keys + 20,000 duplicates.
//
//   docker run --rm -v "$PWD/loadtest:/scripts" grafana/k6:1.0.0 run \
//     -e BASE_URL=http://host.docker.internal:8088 /scripts/submissions.js
//
// Request layout (i = global iteration number, 0..99,999), in blocks of 5:
//   i % 5 in 0..3  -> a brand-new key          (4 per block x 20,000 blocks = 80,000)
//   i % 5 == 4     -> repeat of a key from the same block (20,000 duplicates)
//
// Because each duplicate is fired only a few iterations after its original,
// with 50 VUs it is often *in flight at the same time* as the original. That
// is deliberate: it exercises the race, not just the sequential replay.

import http from 'k6/http';
import exec from 'k6/execution';
import { Counter } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8088';
const TOTAL = Number(__ENV.TOTAL || 100000);
const VUS = Number(__ENV.VUS || 50);
// Unique per run so re-running doesn't turn everything into duplicates.
const RUN_ID = __ENV.RUN_ID || `run-${Date.now()}`;
const FORMS = 5;

const created = new Counter('submissions_created');      // 201
const duplicates = new Counter('duplicates_returned');   // 200 (existing returned)
const errors = new Counter('request_errors');            // anything else

export const options = {
    scenarios: {
        submissions: {
            executor: 'shared-iterations',
            vus: VUS,
            iterations: TOTAL,
            maxDuration: '30m',
        },
    },
    summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

export function setup() {
    return { runId: RUN_ID };
}

function payloadFor(runId, keyNumber) {
    // Deterministic from keyNumber, so a duplicate is byte-identical to its original.
    return JSON.stringify({
        form_id: `loadtest-form-${keyNumber % FORMS}`,
        idempotency_key: `${runId}-${keyNumber}`,
        email: `user${keyNumber}@example.com`,
        data: { name: `User ${keyNumber}`, message: 'Hello from k6' },
    });
}

export default function (data) {
    const i = exec.scenario.iterationInTest;
    const block = Math.floor(i / 5);
    const slot = i % 5;

    const isDuplicate = slot === 4;
    const keyNumber = isDuplicate
        ? block * 4 + (block % 4)  // one of the 4 keys just sent in this block
        : block * 4 + slot;

    const res = http.post(`${BASE_URL}/submissions`, payloadFor(data.runId, keyNumber), {
        headers: { 'Content-Type': 'application/json', Accept: 'application/json' },
        tags: { kind: isDuplicate ? 'duplicate' : 'unique' },
    });

    if (res.status === 201) {
        created.add(1);
    } else if (res.status === 200) {
        duplicates.add(1);
    } else {
        errors.add(1);
    }
}

export function handleSummary(summary) {
    const m = summary.metrics;
    const count = (name) => (m[name] ? m[name].values.count : 0);
    const seconds = summary.state.testRunDurationMs / 1000;
    const total = count('http_reqs');

    const report = {
        // setup_data, not RUN_ID: every k6 context re-evaluates Date.now(),
        // so only the value returned by setup() matches the keys actually sent.
        run_id: summary.setup_data.runId,
        requests_sent: total,
        created_201: count('submissions_created'),
        duplicates_returned_200: count('duplicates_returned'),
        errors: count('request_errors'),
        duration_s: Number(seconds.toFixed(1)),
        throughput_rps: Number((total / seconds).toFixed(1)),
        latency_ms: {
            p50: Number(m.http_req_duration.values['p(50)'].toFixed(1)),
            p95: Number(m.http_req_duration.values['p(95)'].toFixed(1)),
            p99: Number(m.http_req_duration.values['p(99)'].toFixed(1)),
        },
    };

    const text = `
================ LOAD TEST RESULT ================
run id                 : ${report.run_id}
requests sent          : ${report.requests_sent}
created (201)          : ${report.created_201}      (expected 80000)
duplicates (200)       : ${report.duplicates_returned_200}      (expected 20000)
errors                 : ${report.errors}
duration               : ${report.duration_s}s
throughput             : ${report.throughput_rps} req/s
latency p50/p95/p99    : ${report.latency_ms.p50} / ${report.latency_ms.p95} / ${report.latency_ms.p99} ms
==================================================
Verify what is actually stored:  php artisan loadtest:report ${report.run_id}
`;

    return {
        stdout: text,
        [__ENV.SUMMARY_FILE || '/scripts/results/latest.json']: JSON.stringify(report, null, 2),
    };
}
