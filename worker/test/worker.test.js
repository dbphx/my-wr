// Runs the Worker in workerd, Cloudflare's own runtime, against a fake API.
import assert from "node:assert/strict";
import { generateKeyPairSync, sign } from "node:crypto";
import { createServer } from "node:http";
import { after, before, beforeEach, test } from "node:test";
import { fileURLToPath } from "node:url";
import { readFileSync } from "node:fs";
import { createTestHarness } from "wrangler";
import { position } from "../src/draw.js";

const { publicKey, privateKey } = generateKeyPairSync("ed25519");
const stranger = generateKeyPairSync("ed25519").privateKey;
const b64 = (o) => Buffer.from(JSON.stringify(o)).toString("base64url");
function jwt(claims, key = privateKey, header = { alg: "EdDSA", typ: "JWT" }) {
  const body = `${b64(header)}.${b64(claims)}`;
  return `${body}.${sign(null, Buffer.from(body), key).toString("base64url")}`;
}
const ticket = (no, extra) => ({ ev: "sale", no, sub: "u1", aud: ["wr-ticket"], ...extra });

let worker, api, hits, cursor, down, draw;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

before(async () => {
  api = createServer((req, res) => {
    let body = "";
    req.on("data", (d) => (body += d));
    req.on("end", () => {
      hits.push({ method: req.method, url: req.url, headers: req.headers, body });
      const send = (code, o) => {
        res.writeHead(code, { "content-type": "application/json", "retry-after": "2" });
        res.end(JSON.stringify(o));
      };
      if (down) return send(503, { error: "unavailable" });
      if (!req.url.startsWith("/events/sale")) return send(404, { error: "not_found" });
      if (req.url.endsWith("/status")) return send(200, { state: "open", serving: cursor, gaps: [], draw });
      send(200, { from: "api" });
    });
  });
  await new Promise((r) => api.listen(0, "127.0.0.1", r));
});
after(async () => {
  await worker?.close();
  api.close();
});
beforeEach(async () => {
  hits = [];
  cursor = 100;
  down = false;
  draw = undefined;
  await worker?.close(); // a fresh server forgets every cached cursor
  worker = createTestHarness({
    workers: [{
      configPath: new URL("../wrangler.jsonc", import.meta.url),
      vars: {
        ORIGIN: `http://127.0.0.1:${api.address().port}`,
        TICKET_PUBLIC_KEY: publicKey.export({ format: "der", type: "spki" }).subarray(-32).toString("base64"),
      },
    }],
  });
  await worker.listen();
});

const get = (path) => worker.fetch(path);
const claim = (raw, event = "sale") =>
  worker.fetch(`/events/${event}/claims`, { method: "POST", body: JSON.stringify({ ticket: raw }) });
const claimsAtApi = () => hits.filter((h) => h.url.endsWith("/claims")).length;

test("10,000 polls ask the API about once per second", async () => {
  const start = Date.now();
  let left = 10_000;
  await Promise.all(
    Array.from({ length: 200 }, async () => {
      while (left-- > 0) {
        const r = await get("/events/sale/status");
        assert.equal(r.status, 200);
        assert.equal((await r.json()).serving, 100);
      }
    }),
  );
  const seconds = (Date.now() - start) / 1000;
  console.log(`10000 polls in ${seconds.toFixed(1)}s -> ${hits.length} API calls`);
  assert.ok(hits.length <= Math.floor(seconds) + 1, `${hits.length} API calls in ${seconds}s`);
});

test("the cursor moves on after a second", async () => {
  await (await get("/events/sale/status")).text();
  cursor = 250;
  await sleep(1100);
  await (await get("/events/sale/status")).text(); // may serve the old value while refreshing
  await sleep(200);
  assert.equal((await (await get("/events/sale/status")).json()).serving, 250);
});

test("a long idle period does not leave an old cursor", async () => {
  await (await get("/events/sale/status")).text();
  cursor = 300;
  await sleep(3200);
  assert.equal((await (await get("/events/sale/status")).json()).serving, 300);
});

test("only called tickets reach the API", async () => {
  const early = await claim(jwt(ticket(101)));
  assert.equal(early.status, 409);
  assert.equal(early.headers.get("retry-after"), "2");
  assert.deepEqual(await early.json(), { error: "not_called" });
  assert.equal(claimsAtApi(), 0);
  const ok = await claim(jwt(ticket(100)));
  assert.equal(ok.status, 200);
  assert.deepEqual(await ok.json(), { from: "api" });
  assert.equal(claimsAtApi(), 1);
});

test("bad tickets are stopped at the edge", async () => {
  for (const [name, raw] of Object.entries({
    garbage: "x",
    "not a string": 5,
    "other key": jwt(ticket(1), stranger),
    pass: jwt(ticket(1, { aud: ["wr-pass"] })),
    "other event": jwt(ticket(1, { ev: "other" })),
    "alg none": jwt(ticket(1), privateKey, { alg: "none" }),
    "no number": jwt(ticket(undefined)),
    tampered: jwt(ticket(5000)).replace(/\.[^.]+\./, `.${b64(ticket(1))}.`),
  })) {
    const r = await claim(raw);
    assert.equal(r.status, 401, name);
    await r.text();
  }
  const r = await worker.fetch("/events/sale/claims", { method: "POST", body: "{" });
  assert.equal(r.status, 400);
  await r.text();
  assert.equal(claimsAtApi(), 0);
});

test("an API outage keeps the last cursor and does not multiply requests", async () => {
  await (await get("/events/sale/status")).text();
  down = true;
  await sleep(3200);
  hits = [];
  for (let i = 0; i < 50; i++) {
    const r = await get("/events/sale/status");
    assert.equal(r.status, 200);
    assert.equal((await r.json()).serving, 100);
  }
  assert.ok(hits.length <= 2, `${hits.length} calls during the outage`);
});

test("a cursor never goes back", async () => {
  await (await get("/events/sale/status")).text();
  cursor = 40;
  await sleep(3200);
  assert.equal((await (await get("/events/sale/status")).json()).serving, 100);
});

test("joining is forwarded with only the identity header", async () => {
  const r = await worker.fetch("/events/sale/tickets", {
    method: "POST",
    headers: { Authorization: "Bearer abc", "X-API-Key": "leak", Cookie: "a=b" },
  });
  assert.equal(r.status, 200);
  await r.text();
  assert.equal(hits[0].headers.authorization, "Bearer abc");
  assert.equal(hits[0].headers["x-api-key"], undefined);
  assert.equal(hits[0].headers.cookie, undefined);
});

test("admin, main-system and malformed paths are not exposed", async () => {
  for (const [method, path] of [
    ["POST", "/admin/events"],
    ["POST", "/claims/1/confirm"],
    ["GET", "/metrics"],
    ["GET", "/events/Bad_Id/status"],
    ["GET", "/events/sale/claims"],
  ]) {
    const r = await worker.fetch(path, { method });
    assert.equal(r.status, 404, path);
    await r.text();
  }
  assert.equal(hits.length, 0);
});

test("unknown events are 404", async () => {
  const r = await get("/events/nope/status");
  assert.equal(r.status, 404);
  await r.text();
});

test("a draw gives the same positions as the API", () => {
  const vectors = JSON.parse(readFileSync(new URL("../../internal/store/testdata/draw.json", import.meta.url)));
  assert.ok(vectors.length > 0);
  for (const { seed, to, gaps, no, pos } of vectors) {
    assert.deepEqual(no.map((n) => position(n, { gaps, draw: { done: true, seed, to } })), pos);
  }
});

test("with a draw the position decides, not the number", async () => {
  draw = { done: false, seed: "", to: 0 };
  assert.equal((await claim(jwt(ticket(1)))).status, 409); // nobody has a position yet
  draw = { done: true, seed: "0123456789abcdeffedcba9876543210", to: 1000 };
  await sleep(3200);
  let called = 0;
  for (let no = 1; no <= 1000; no += 10) {
    const expected = position(no, { draw }) <= 100 ? 200 : 409;
    const r = await claim(jwt(ticket(no)));
    assert.equal(r.status, expected, `number ${no}`);
    await r.text();
    called += expected === 200;
  }
  assert.ok(called > 0 && called < 100);
  assert.equal(claimsAtApi(), called);
});
