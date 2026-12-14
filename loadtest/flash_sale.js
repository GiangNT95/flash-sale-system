// Spec §11 load tests: 1,000 seeded users buy one product at a constant arrival rate.
// Run through loadtest/run.ps1, which creates the product and verifies the result.
import http from "k6/http";
import crypto from "k6/crypto";
import { sleep } from "k6";
import { Counter, Trend } from "k6/metrics";

const BASE = __ENV.BASE || "http://api:8000/api/v1";
const PRODUCT = __ENV.PRODUCT_ID;
const RATE = Number(__ENV.RATE || 500);
const DURATION = __ENV.DURATION || "30s";
const USERS = 1000;
const NAMESPACE = "6f1c1d0e-7a53-4b2f-9b51-3f0a2c9d8e41";

const accepted = new Counter("orders_accepted");
const rejected = new Counter("orders_rejected");
const serverErrors = new Counter("server_errors");
const unresolved = new Counter("unresolved_after_10s");
const rejection = new Trend("rejection_ms", true);

http.setResponseCallback(http.expectedStatuses({ min: 200, max: 499 }));

export const options = {
  scenarios: {
    sale: {
      executor: "constant-arrival-rate",
      rate: RATE,
      timeUnit: "1s",
      duration: DURATION,
      preAllocatedVUs: 200,
      maxVUs: 1000,
    },
  },
  summaryTrendStats: ["avg", "med", "p(95)", "p(99)", "max"],
  thresholds: {
    rejection_ms: ["p(99)<10"],
    "http_req_duration{expected_response:true}": ["p(99)<300"],
    server_errors: ["count==0"],
    // listed only so the summary breaks the errors down
    "server_errors{code:STOCK_NOT_READY}": ["count>=0"],
    "server_errors{code:SERVICE_UNAVAILABLE}": ["count>=0"],
    unresolved_after_10s: ["count==0"],
  },
};

// uuid5(NAMESPACE, "loadtest-user-{i}"), the same ids scripts/seed.py creates.
function userId(i) {
  const name = `loadtest-user-${i}`;
  const hexNs = NAMESPACE.replace(/-/g, "");
  const bytes = new Uint8Array(16 + name.length);
  for (let j = 0; j < 16; j++) bytes[j] = parseInt(hexNs.substr(j * 2, 2), 16);
  for (let j = 0; j < name.length; j++) bytes[16 + j] = name.charCodeAt(j);
  const h = crypto.sha1(bytes.buffer, "hex");
  const variant = ((parseInt(h[16], 16) & 3) | 8).toString(16);
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-5${h.slice(13, 16)}-${variant}${h.slice(17, 20)}-${h.slice(20, 32)}`;
}

const users = Array.from({ length: USERS }, (_, i) => userId(i));

export default function () {
  const user = users[Math.floor(Math.random() * USERS)];
  const params = {
    headers: {
      "Content-Type": "application/json",
      "X-User-Id": user,
      "Idempotency-Key": `${__VU}-${__ITER}-${Date.now()}`,
    },
  };
  const body = JSON.stringify({ product_id: PRODUCT, expected_price: "10.00" });
  const deadline = Date.now() + 10000;

  // Client rules (spec §7): retry the same request on a network error, 503 or in-progress.
  for (;;) {
    const res = http.post(`${BASE}/orders`, body, params);
    const code = res.status >= 400 && res.body ? res.json("code") : null;
    if (res.status >= 500) serverErrors.add(1, { code: String(code) });
    const temporary = res.status === 0 || res.status === 503 || code === "REQUEST_IN_PROGRESS";
    if (!temporary) {
      if (res.status === 202 || res.status === 200) accepted.add(1);
      else {
        rejected.add(1);
        rejection.add(res.timings.duration);
      }
      return;
    }
    if (Date.now() > deadline) {
      unresolved.add(1);
      return;
    }
    sleep(Number(res.headers["Retry-After"] || 1));
  }
}
