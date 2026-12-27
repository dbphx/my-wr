// Position in the queue after a draw; the same calculation as
// internal/store/draw.go. Has no dependencies, so waiting pages can use it too.

// no is the number inside the ticket, status the answer of GET /events/{id}/status.
// Returns null while the draw is still to come.
export function position(no, { draw, gaps = [] }) {
  if (!draw) return no;
  if (!draw.done) return null;
  if (no < 1 || no > draw.to) return no; // joined after the draw
  let rank = no;
  let count = draw.to;
  const missing = gaps.map((g) => [g.from, Math.min(g.to, draw.to)]).filter(([from, to]) => from < to);
  for (const [from, to] of missing) {
    if (from < no && no <= to) return no;
    if (to < no) rank -= to - from;
    count -= to - from;
  }
  const key = [0, 8, 16, 24].map((i) => parseInt(draw.seed.slice(i, i + 8), 16));
  let out = shuffle(rank - 1, count, key) + 1;
  for (const [from, to] of missing) if (out > from) out += to - from;
  return out;
}

function shuffle(x, n, key) {
  let bits = 4;
  while (2 ** (2 * bits) < n) bits++;
  const half = 2 ** bits;
  do {
    let l = Math.floor(x / half);
    let r = x % half;
    for (let i = 0; i < 8; i++) {
      const f = mix(mix(r ^ key[i % 4]) + Math.imul(i, 0x9e3779b9) + key[(i + 1) % 4]);
      [l, r] = [r, (l ^ (f & (half - 1))) >>> 0];
    }
    x = l * half + r;
  } while (x >= n);
  return x;
}

function mix(x) {
  x = Math.imul(x ^ (x >>> 16), 0x85ebca6b);
  x = Math.imul(x ^ (x >>> 13), 0xc2b2ae35);
  return (x ^ (x >>> 16)) >>> 0;
}
