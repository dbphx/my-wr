// Edge of the waiting room. The queue is two numbers, so all the edge keeps is
// the cursor: the highest number called so far.
//
//   request -> isolate memory -> CursorHolder (one per shard) -> API -> Redis
//
// Isolates answer from memory. CursorHolder is the single place that asks the
// API, so the API sees about one request per second per event, worldwide.
import { DurableObject } from "cloudflare:workers";
import { position } from "./draw.js";

const TTL = 1000; // ms a cursor counts as current
const MAX_STALE = 3000; // ms an isolate may answer from memory while refreshing
const SHARDS = 16; // bounds the objects that made-up event ids can create
const MAX_EVENTS = 1000; // remembered per isolate or shard
const TIMEOUT = 5000;
const MAX_BODY = 8192;

const ROUTE = /^\/events\/([a-z0-9][a-z0-9-]{0,63})\/(tickets|status|claims)$/;
const METHODS = { tickets: "POST", status: "GET", claims: "POST" };

export default {
  async fetch(request, env, ctx) {
    const [, event, action] = ROUTE.exec(new URL(request.url).pathname) ?? [];
    if (!event || request.method !== METHODS[action]) return error(404, "not_found");
    if (action === "status") return status(event, env, ctx);
    if (action === "claims") return claim(event, request, env, ctx);
    return forward(event, action, env, { Authorization: request.headers.get("Authorization") ?? "" });
  },
};

const json = (code, body, headers) => Response.json(body, { status: code, headers: { "Cache-Control": "no-store", ...headers } });
const error = (code, name, retry) => json(code, { error: name }, retry && { "Retry-After": String(retry) });

async function status(event, env, ctx) {
  const s = await current(event, env, ctx);
  return s.code >= 500 ? error(503, "unavailable", 2) : json(s.code, s.body);
}

async function claim(event, request, env, ctx) {
  const raw = await request.text();
  let ticket;
  try {
    if (raw.length > MAX_BODY) throw new Error("too large");
    ticket = JSON.parse(raw).ticket;
  } catch {
    return error(400, "bad_request");
  }
  const no = await ticketNumber(ticket, event, env);
  if (!no) return error(401, "unauthorized");
  const s = await current(event, env, ctx);
  // Without a cursor the API decides; it checks again in any case.
  const place = s.code === 200 && position(no, s.body);
  if (s.code === 200 && (place === null || place > s.body.serving)) return error(409, "not_called", 2);
  return forward(event, "claims", env, { "Content-Type": "application/json" }, JSON.stringify({ ticket }));
}

async function forward(event, action, env, headers, body) {
  try {
    const res = await fetch(`${env.ORIGIN}/events/${event}/${action}`, {
      method: "POST", headers, body, redirect: "manual", signal: AbortSignal.timeout(TIMEOUT),
    });
    const out = new Headers({ "Cache-Control": "no-store" });
    for (const h of ["Content-Type", "Retry-After"]) if (res.headers.has(h)) out.set(h, res.headers.get(h));
    return new Response(res.body, { status: res.status, headers: out });
  } catch {
    return error(503, "unavailable", 2); // repeating a join or claim is safe
  }
}

// --- cursor, isolate side ---

const memory = new Map(); // event -> { code, body, until, refreshing }

function remember(map, key, value) {
  map.delete(key);
  map.set(key, value);
  if (map.size > MAX_EVENTS) map.delete(map.keys().next().value);
  return value;
}

async function current(event, env, ctx) {
  const now = Date.now();
  const known = memory.get(event);
  if (known && now < known.until) return known;
  if (known && now < known.until + MAX_STALE - TTL) {
    // One request refreshes, the rest answer from memory. The mark is a time, not
    // a promise: promises must not be shared between requests, and it lapses by
    // itself if this request is cut off.
    if (now >= known.refreshing) {
      known.refreshing = now + TTL;
      ctx.waitUntil(refresh(event, env));
    }
    return known;
  }
  return refresh(event, env);
}

async function refresh(event, env) {
  const known = memory.get(event);
  try {
    const { ttl, ...s } = await env.CURSOR.getByName(shard(event)).status(event);
    return remember(memory, event, { ...s, until: Date.now() + ttl, refreshing: 0 });
  } catch {
    return known ?? { code: 503 };
  }
}

function shard(event) {
  let h = 0;
  for (let i = 0; i < event.length; i++) h = (h * 31 + event.charCodeAt(i)) >>> 0;
  return `shard-${h % SHARDS}`;
}

// --- cursor, single holder ---

export class CursorHolder extends DurableObject {
  events = new Map(); // event -> { code, body, until }
  asking = new Map(); // event -> promise; one object may share these

  async status(event) {
    let s = this.events.get(event);
    if (!s || Date.now() >= s.until) {
      if (!this.asking.has(event)) {
        this.asking.set(event, this.ask(event, s).finally(() => this.asking.delete(event)));
      }
      s = await this.asking.get(event);
    }
    return { code: s.code, body: s.body, ttl: Math.max(0, s.until - Date.now()) };
  }

  async ask(event, last) {
    const started = Date.now();
    let next;
    try {
      const res = await fetch(`${this.env.ORIGIN}/events/${event}/status`, {
        headers: { "X-WR-Edge": "1" }, redirect: "manual", signal: AbortSignal.timeout(TIMEOUT),
      });
      if (res.status !== 200 && res.status !== 404) throw new Error(`status ${res.status}`);
      next = { code: res.status, body: await res.json(), until: started + TTL };
      if (next.code === 200 && last?.code === 200) {
        // API instances may lag behind each other; people must not see that.
        next.body.serving = Math.max(next.body.serving, last.body.serving);
      }
    } catch {
      // Keep the last answer and wait before asking again, so an outage is not
      // made worse by everyone who is waiting.
      next = { code: last?.code ?? 503, body: last?.body, until: Date.now() + TTL };
    }
    return remember(this.events, event, next);
  }
}

// --- tickets ---

const bytes = (b64) => Uint8Array.from(atob(b64), (c) => c.charCodeAt(0));
const urlBytes = (s) => bytes(s.replaceAll("-", "+").replaceAll("_", "/"));
const parse = (s) => JSON.parse(new TextDecoder().decode(urlBytes(s)));

let key; // imported once per isolate

// Returns the number of a genuine ticket for the event, else 0.
async function ticketNumber(raw, event, env) {
  try {
    const [head, body, signature, extra] = raw.split(".");
    if (extra !== undefined || parse(head).alg !== "EdDSA") return 0;
    key ??= await crypto.subtle.importKey("raw", bytes(env.TICKET_PUBLIC_KEY), { name: "Ed25519" }, false, ["verify"]);
    const signed = new TextEncoder().encode(`${head}.${body}`);
    if (!(await crypto.subtle.verify("Ed25519", key, urlBytes(signature), signed))) return 0;
    const c = parse(body);
    const valid = c.ev === event && [c.aud].flat().includes("wr-ticket") && Number.isSafeInteger(c.no) && c.no > 0;
    return valid ? c.no : 0;
  } catch {
    return 0;
  }
}
