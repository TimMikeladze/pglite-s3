/**
 * Animated architecture diagrams (SVG + SMIL, so they animate inside <img> on GitHub too).
 *   bun docs/diagrams/build.ts      → docs/diagrams/*.svg
 * Light and dark come from prefers-color-scheme. Every diagram loops; captions say what each
 * step is, so a frame read on its own still makes sense.
 */
import { writeFileSync } from "node:fs";
import { join } from "node:path";

const W = 640;
const X0 = 32;
const X1 = W - 32;
/** Greedy word wrap. */
const wrap = (s: string, max: number) => {
  const out: string[] = [];
  let line = "";
  for (const w of s.split(" ")) {
    if (line && (line + " " + w).length > max) {
      out.push(line);
      line = w;
    } else line = line ? line + " " + w : w;
  }
  if (line) out.push(line);
  return out;
};
const esc = (s: string) => s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
const n4 = (x: number) => String(Math.round(x * 10000) / 10000);

type Pt = [number, number];

class Diagram {
  private body: string[] = [];
  private defs: string[] = [];
  constructor(
    readonly id: string,
    readonly T: number,
    readonly H: number,
    readonly title: string,
    readonly subtitle: string,
    readonly description: string,
  ) {}

  add(s: string) {
    this.body.push(s);
    return this;
  }
  def(s: string) {
    this.defs.push(s);
  }

  // ------------------------------------------------------------------ timing

  /** Piecewise-linear opacity over the loop: [[seconds, value], ...]. */
  op(pts: Pt[]) {
    const T = this.T;
    const p = pts.map(([t, v]) => [Math.min(Math.max(t, 0), T), v] as Pt).sort((a, b) => a[0] - b[0]);
    if (p[0][0] > 0) p.unshift([0, p[0][1]]);
    if (p[p.length - 1][0] < T) p.push([T, p[p.length - 1][1]]);
    return `<animate attributeName="opacity" dur="${T}s" repeatCount="indefinite" calcMode="linear" keyTimes="${p.map(([t]) => n4(t / T)).join(";")}" values="${p.map(([, v]) => v).join(";")}"/>`;
  }
  /** Visible from a to b, fading in and out. */
  win(a: number, b: number, fade = 0.25, peak = 1) {
    const f = Math.min(fade, (b - a) / 2);
    return this.op([[0, 0], [a, 0], [a + f, peak], [b - f, peak], [b, 0]]);
  }
  /** Visible from a until just before the loop restarts. */
  from(a: number, fade = 0.25) {
    return this.win(a, this.T - 0.2, fade);
  }
  /** Visible at the start, gone from a. */
  until(a: number, fade = 0.25) {
    return this.op([[0, 1], [a - fade, 1], [a, 0], [this.T - 0.3, 0], [this.T, 1]]);
  }
  /** A quick flash peaking halfway between a and b. */
  pulse(a: number, b: number, peak = 1) {
    return this.op([[0, 0], [a, 0], [(a + b) / 2, peak], [b, 0]]);
  }
  /** Move along a path (by id) between a and b. */
  move(path: string, a: number, b: number, reverse = false) {
    const T = this.T;
    const kp = reverse ? "1;1;0;0" : "0;0;1;1";
    return `<animateMotion dur="${T}s" repeatCount="indefinite" calcMode="linear" keyPoints="${kp}" keyTimes="0;${n4(a / T)};${n4(b / T)};1"><mpath xlink:href="#${this.id}-${path}"/></animateMotion>`;
  }

  // ------------------------------------------------------------------ shapes

  path(name: string, d: string, cls = "wire", arrow = true) {
    this.add(`<path id="${this.id}-${name}" class="${cls}" d="${d}"${arrow ? ` marker-end="url(#${this.id}-ah)"` : ""}/>`);
  }
  /** A path used only for motion. */
  track(name: string, d: string) {
    this.def(`<path id="${this.id}-${name}" d="${d}"/>`);
  }
  rect(x: number, y: number, w: number, h: number, cls = "box", rx = 10, anim = "", extra = "") {
    const o = anim ? ` opacity="0"` : "";
    this.add(`<rect class="${cls}" x="${x}" y="${y}" width="${w}" height="${h}" rx="${rx}"${o}${extra}>${anim}</rect>`);
  }
  text(x: number, y: number, s: string, cls = "l", anchor: "start" | "middle" | "end" = "start", anim = "") {
    const o = anim ? ` opacity="0"` : "";
    this.add(`<text class="${cls}" x="${x}" y="${y}" text-anchor="${anchor}"${o}>${esc(s)}${anim}</text>`);
  }
  /** Highlight ring around a rectangle. */
  ring(x: number, y: number, w: number, h: number, cls: string, anim: string, rx = 10, pad = 3) {
    this.rect(x - pad, y - pad, w + 2 * pad, h + 2 * pad, cls, rx + pad, anim);
  }
  packet(path: string, a: number, b: number, cls = "req", reverse = false, r = 6.5) {
    this.add(`<circle r="${r}" class="${cls} dot" opacity="0">${this.move(path, a, b, reverse)}${this.op([[0, 0], [a - 0.06, 0], [a, 1], [b, 1], [b + 0.12, 0]])}</circle>`);
  }
  cross(x: number, y: number, anim: string, s = 9) {
    this.add(`<g opacity="0"><path class="badS" d="M${x - s},${y - s} L${x + s},${y + s} M${x + s},${y - s} L${x - s},${y + s}"/>${anim}</g>`);
  }
  /** One-line chip with monospace text. */
  chip(x: number, y: number, w: number, h: number, label: string, cls = "chip", anim = "", tcls = "mono") {
    if (anim) this.add(`<g opacity="0">`);
    this.rect(x, y, w, h, cls, 6);
    this.text(x + w / 2, y + h / 2 + 4.5, label, tcls, "middle");
    if (anim) this.add(`${anim}</g>`);
  }
  /** Step captions [from, to, text], wrapped to at most three lines. */
  captions(steps: [number, number, string][]) {
    const y0 = this.H - 86;
    steps.forEach(([a, b, text], i) => {
      const lines = wrap(text, 70);
      if (lines.length > 3) throw new Error(`${this.id} caption ${i + 1} needs ${lines.length} lines: ${text}`);
      this.add(`<g opacity="0">${this.win(a, b, 0.3)}`);
      this.add(`<circle class="stepdot" cx="${X0 + 11}" cy="${y0 - 5}" r="11"/><text class="stepnum" x="${X0 + 11}" y="${y0 - 0.5}" text-anchor="middle">${i + 1}</text>`);
      lines.forEach((l, j) => this.add(`<text class="cap" x="${X0 + 32}" y="${y0 + j * 21}">${esc(l)}</text>`));
      this.add(`</g>`);
    });
    // loop progress
    this.add(`<line class="track" x1="${X0}" x2="${X1}" y1="${this.H - 14}" y2="${this.H - 14}"/>`);
    this.add(`<line class="prog" x1="${X0}" x2="${X0}" y1="${this.H - 14}" y2="${this.H - 14}"><animate attributeName="x2" dur="${this.T}s" repeatCount="indefinite" values="${X0};${X1}"/></line>`);
  }

  render() {
    const css = `
svg{--bg:#faf9f6;--fg:#1c1c1a;--muted:#6e6c66;--line:#c4c1b8;--box:#ffffff;--store:#f1efe9;--tile:#e7e4dc;--accent:#e8590c;--ok:#2f9e44;--blue:#1971c2;--bad:#e03131;
font-family:ui-sans-serif,system-ui,-apple-system,"Segoe UI",Roboto,"Helvetica Neue",Arial,sans-serif}
@media (prefers-color-scheme:dark){svg{--bg:#141518;--fg:#ececea;--muted:#a3a19b;--line:#4a4d55;--box:#1e2024;--store:#25282e;--tile:#30333a;--accent:#ff8c42;--ok:#51cf66;--blue:#4dabf7;--bad:#ff6b6b}}
.bg{fill:var(--bg)}
.box{fill:var(--box);stroke:var(--line);stroke-width:1.3}
.boxd{fill:none;stroke:var(--line);stroke-width:1.3;stroke-dasharray:5 4}
.store{fill:var(--store);stroke:var(--line);stroke-width:1.3}
.inner{fill:var(--store);stroke:none}
.tile{fill:var(--tile);stroke:none}
.ghost{fill:none;stroke:var(--line);stroke-width:1.3;stroke-dasharray:3 3}
.chip{fill:var(--box);stroke:var(--line);stroke-width:1.2}
.hotF{fill:var(--accent);fill-opacity:.28;stroke:var(--accent);stroke-width:2}
.okF{fill:var(--ok);fill-opacity:.25;stroke:var(--ok);stroke-width:2}
.reqF{fill:var(--blue);fill-opacity:.18;stroke:var(--blue);stroke-width:2}
.badF{fill:var(--bad);fill-opacity:.2;stroke:var(--bad);stroke-width:2}
.hotS{fill:none;stroke:var(--accent);stroke-width:2.4}
.okS{fill:none;stroke:var(--ok);stroke-width:2.4}
.reqS{fill:none;stroke:var(--blue);stroke-width:2.4}
.badS{fill:none;stroke:var(--bad);stroke-width:3.2;stroke-linecap:round}
.wire{fill:none;stroke:var(--line);stroke-width:1.6}
.wired{fill:none;stroke:var(--accent);stroke-width:1.6;stroke-dasharray:5 4}
.ahead{fill:var(--line)}
.dot{stroke:var(--bg);stroke-width:2}
.req{fill:var(--blue)}.ok{fill:var(--ok)}.hot{fill:var(--accent)}.bad{fill:var(--bad)}.fgf{fill:var(--fg)}
.h{font-size:21px;font-weight:700;fill:var(--fg)}
.s{font-size:14px;fill:var(--muted)}
.l{font-size:15px;font-weight:650;fill:var(--fg)}
.lm{font-size:13.5px;font-weight:600;fill:var(--fg)}
.m{font-size:12.5px;fill:var(--muted)}
.mono{font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,"DejaVu Sans Mono",monospace;font-size:12px;fill:var(--fg)}
.monom{font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,"DejaVu Sans Mono",monospace;font-size:11.5px;fill:var(--muted)}
.cap{font-size:14.5px;fill:var(--fg)}
.sm{font-size:12.5px;fill:var(--fg)}
.stepdot{fill:var(--accent)}
.stepnum{font-size:13px;font-weight:700;fill:var(--bg)}
.track{stroke:var(--line);stroke-width:2;stroke-linecap:round;opacity:.5}
.prog{stroke:var(--accent);stroke-width:2;stroke-linecap:round}
`.trim();
    return `<svg xmlns="http://www.w3.org/2000/svg" xmlns:xlink="http://www.w3.org/1999/xlink" viewBox="0 0 ${W} ${this.H}" width="${W}" height="${this.H}" role="img" aria-labelledby="${this.id}-t ${this.id}-d">
<title id="${this.id}-t">${esc(this.title)}</title>
<desc id="${this.id}-d">${esc(this.description)}</desc>
<style>${css}</style>
<defs><marker id="${this.id}-ah" viewBox="0 0 10 10" refX="8.5" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path class="ahead" d="M0,0.5 L10,5 L0,9.5 z"/></marker>${this.defs.join("")}</defs>
<rect class="bg" x="0" y="0" width="${W}" height="${this.H}" rx="16"/>
<text class="h" x="${X0}" y="48">${esc(this.title)}</text>
<text class="s" x="${X0}" y="72">${esc(this.subtitle)}</text>
${this.body.join("\n")}
</svg>
`;
  }
}


// ==================================================================== 1. overview

function overview() {
  const d = new Diagram(
    "ov", 14, 700,
    "How pglite-s3 works",
    "Every customer gets their own Postgres database, saved and backed up",
    "Your app sends a query with a key. A front door checks the key and passes the query to that customer's own database server, where Postgres runs it. The change is saved to durable storage before the answer goes back, so a confirmed write is never lost. A couple of seconds later the new changes are copied to cloud storage as a backup file and the list of backup files is updated. Every customer is separate, and idle ones only cost storage.",
  );
  d.rect(180, 96, 280, 56);
  d.text(320, 120, "Your app", "l", "middle");
  d.text(320, 140, "sends SQL, like to any database", "m", "middle");
  d.path("p1", "M320,152 V194");
  d.rect(180, 196, 280, 56);
  d.text(320, 220, "Front door (Cloudflare Worker)", "l", "middle");
  d.text(320, 240, "checks the key, finds the right database", "m", "middle");
  const xs = [32, 230, 428];
  const names = ["acme", "globex", "initech"];
  d.path("p2a", "M320,252 V276 H122 V298");
  d.path("p2b", "M320,252 V298");
  d.path("p2c", "M320,252 V276 H518 V298");
  xs.forEach((x, i) => {
    d.add(`<g${i ? ` opacity="0.62"` : ""}>`);
    d.rect(x, 300, 180, 170);
    d.text(x + 14, 326, `customer: ${names[i]}`, "l");
    d.text(x + 14, 344, "its own database server", "m");
    ["Postgres", "Fast memory", "Durable storage"].forEach((s, j) => {
      d.rect(x + 12, 358 + j * 34, 156, 28, "inner", 6);
      d.text(x + 24, 377 + j * 34, s, "lm");
    });
    d.add(`</g>`);
  });
  xs.forEach((x, i) => d.path(`p4${"abc"[i]}`, `M${x + 90},470 V508`, "wire"));
  d.rect(X0, 510, 576, 70, "store");
  d.text(48, 538, "Cloud backup (R2 or S3)", "l");
  d.text(48, 558, "a copy of every database", "m");
  const chips: [number, number, string][] = [[286, 76, "file list"], [370, 78, "full copy"], [456, 70, "changes"], [534, 64, "changes"]];
  chips.forEach(([x, w, s]) => d.chip(x, 532, w, 26, s, "chip", "", "sm"));

  d.packet("p1", 0.3, 1.1);
  d.packet("p2a", 1.6, 2.5);
  d.ring(44, 358, 156, 28, "reqS", d.win(2.6, 3.6, 0.15), 6, 2);
  d.ring(44, 392, 156, 28, "reqS", d.win(3.3, 4.2, 0.15), 6, 2);
  d.ring(44, 426, 156, 28, "okS", d.win(3.9, 5.4, 0.15), 6, 2);
  d.packet("p2a", 4.9, 5.7, "ok", true);
  d.packet("p1", 5.75, 6.4, "ok", true);
  d.packet("p4a", 7.0, 8.0, "hot");
  d.ring(534, 532, 64, 26, "hotS", d.win(8.0, 9.4, 0.15), 6, 3);
  d.ring(286, 532, 76, 26, "hotS", d.win(9.0, 10.2, 0.15), 6, 3);
  d.packet("p1", 10.4, 11.0);
  d.packet("p2b", 11.05, 11.7);
  d.ring(242, 358, 156, 28, "reqS", d.win(11.7, 12.4, 0.15), 6, 2);
  d.packet("p2b", 12.4, 13.0, "ok", true);
  d.packet("p1", 13.0, 13.6, "ok", true);
  d.captions([
    [0, 1.5, "Your app sends a query, with a key that says which customer it's for"],
    [1.5, 2.6, "The front door checks the key and passes the query to that customer's own database server"],
    [2.6, 4.9, "Postgres runs the query. Any change is saved to durable storage before the answer goes back, so a confirmed write is never lost"],
    [4.9, 6.8, "The answer goes back to your app. Recently used data stays in fast memory, so the next query is quick"],
    [6.8, 10.3, "A couple of seconds later, the new changes are copied to cloud storage as a backup file, and the file list is updated to include it"],
    [10.3, 14, "Every customer is completely separate: their own database, storage and backups. Idle ones only cost storage"],
  ]);
  return d;
}

// ==================================================================== 2. saving a change

function commitPath() {
  const d = new Diagram(
    "cp", 16, 694,
    "How a change is saved",
    "Inside one customer's database server",
    "Your app asks Postgres to save an order. Postgres first notes the change in its change log, then updates the table, both in memory. Only the change log is saved to durable storage, as one saved block, and then your app gets its confirmation. Updated table blocks wait in memory, so a block changed twice is saved once. Every so often a checkpoint saves them all together, and if the server crashes first, Postgres replays the change log to rebuild them.",
  );
  d.rect(X0, 92, 246, 34, "chip", 17);
  d.text(X0 + 123, 114, "INSERT INTO orders …", "mono", "middle");
  d.add(`<g opacity="0">`);
  d.rect(398, 92, 210, 34, "okF", 17);
  d.text(503, 114, "confirmed to your app", "lm", "middle");
  d.add(`${d.from(7.4)}</g>`);
  d.rect(X0, 146, 576, 112);
  d.text(48, 170, "Postgres", "l");
  d.text(48, 194, "table pages", "m");
  for (let i = 0; i < 6; i++) d.rect(48 + i * 42, 206, 34, 32, "tile", 4);
  d.text(360, 194, "change log (every edit, in order)", "m");
  d.rect(360, 206, 232, 32, "tile", 4);
  d.ring(X0, 146, 576, 112, "reqS", d.win(0.3, 1.9, 0.2), 10, 0);
  d.rect(366, 211, 70, 22, "hotF", 3, d.win(2.1, 6.6, 0.2));
  d.rect(48 + 2 * 42, 206, 34, 32, "hotF", 4, d.win(4.0, 9.8, 0.2));
  d.path("w1", "M150,258 V300", "wire");
  d.path("w2", "M476,258 V300", "wire");
  d.rect(X0, 302, 576, 128);
  d.text(48, 326, "Fast memory", "l");
  d.text(160, 326, "the database file, in 64KB blocks", "m");
  const tile = (c: number, r: number) => [48 + c * 68, 340 + r * 42] as const;
  const label = (c: number, r: number) => (c === 6 && r === 0 ? "log" : c === 7 && r === 1 ? "status" : "table");
  for (let r = 0; r < 2; r++)
    for (let c = 0; c < 8; c++) {
      const [x, y] = tile(c, r);
      d.rect(x, y, 58, 32, "tile", 5);
      d.text(x + 29, y + 20.5, label(c, r), label(c, r) === "table" ? "m" : "lm", "middle");
    }
  const ov = (c: number, r: number, cls: string, anim: string) => {
    const [x, y] = tile(c, r);
    d.rect(x, y, 58, 32, cls, 5, anim);
  };
  d.track("t1", "M476,238 V356");
  d.packet("t1", 2.7, 3.5, "hot");
  ov(6, 0, "hotF", d.win(3.5, 6.9, 0.2));
  ov(6, 0, "okF", d.win(6.8, 15.6, 0.2));
  const dirty: [number, number][] = [[1, 0], [3, 1], [4, 1]];
  d.track("t2", "M132,238 V356");
  d.track("t3", "M132,238 V318 H270 V398");
  d.track("t4", "M132,238 V318 H338 V398");
  d.packet("t2", 8.3, 9.0, "hot");
  d.packet("t3", 8.7, 9.5, "hot");
  d.packet("t4", 9.1, 9.9, "hot");
  dirty.forEach(([c, r], i) => ov(c, r, "hotF", d.win(9.0 + i * 0.4, 13.0, 0.2)));
  d.text(592, 326, "changed twice, saved once", "m", "end", d.win(10.3, 11.5, 0.2));
  d.ring(...tile(1, 0), 58, 32, "hotS", d.pulse(10.3, 11.3), 5, 3);
  ov(7, 1, "hotF", d.win(11.6, 13.0, 0.2));
  [...dirty, [7, 1] as [number, number]].forEach(([c, r]) => ov(c, r, "okF", d.win(12.8, 15.6, 0.2)));
  d.path("w3", "M150,430 V470", "wire");
  d.path("w4", "M476,430 V470", "wire");
  d.rect(X0, 472, 576, 100, "store");
  d.text(48, 496, "Durable storage", "l");
  d.text(182, 496, "survives crashes and restarts", "m");
  d.track("t5", "M485,372 V530");
  d.packet("t5", 5.7, 6.6, "ok");
  d.chip(48, 512, 180, 34, "+1 block: the change log", "okF", d.win(6.6, 15.6, 0.2), "sm");
  d.track("t6", "M150,414 V530");
  d.packet("t6", 12.0, 12.8, "ok");
  d.packet("w4", 12.1, 12.8, "ok");
  d.chip(242, 512, 350, 34, "+4 blocks, all at once: 3 table blocks + status", "okF", d.win(12.8, 15.6, 0.2), "sm");
  d.captions([
    [0, 2.0, "Your app asks Postgres to save a new order"],
    [2.0, 3.9, "Postgres first writes the change into its change log: a running list of every edit, in order. For now it's only in memory"],
    [3.9, 5.5, "It also updates the table itself, again only in memory"],
    [5.5, 8.0, "The change log is saved to durable storage, just one block. Only then does your app hear 'done', so a crash can't lose a confirmed order"],
    [8.0, 11.6, "Updated table blocks wait in memory. If a block changes again before it's saved, it's still saved just once, which keeps costs down"],
    [11.6, 16, "Every so often a checkpoint saves them all together. If the server crashes before that, Postgres replays the change log to rebuild them"],
  ]);
  return d;
}

// ==================================================================== 3. backups

function replication() {
  const d = new Diagram(
    "rp", 17, 662,
    "How backups work",
    "Changes are copied to cloud storage a couple of seconds after they happen",
    "Every time blocks are saved they get an edit number. A backup takes every block numbered since the last backup. If a block changes during the backup, its old version is set aside first, so the backup is a clean snapshot of one moment. The snapshot is uploaded as one new file plus a map of where each block sits inside it. Then the file list is updated, which only succeeds if nobody else changed it. A brand-new server rebuilds from the file list and maps and downloads blocks as they're needed.",
  );
  d.rect(X0, 92, 576, 156);
  d.text(48, 116, "Database blocks on the server", "l");
  d.text(592, 116, "now stamping: #9", "m", "end", d.until(3.0));
  d.text(592, 116, "now stamping: #10", "m", "end", d.from(3.0));
  const vers = [3, 8, 5, 9, 2, 8, 6, 9];
  const tx = (i: number) => 48 + i * 70;
  vers.forEach((v, i) => {
    d.rect(tx(i), 130, 60, 46, "tile", 6);
    if (i === 3) {
      d.text(tx(i) + 30, 158, `#${v}`, "mono", "middle", d.until(6.6, 0.15));
      d.text(tx(i) + 30, 158, "#10", "mono", "middle", d.from(6.6, 0.15));
    } else d.text(tx(i) + 30, 158, `#${v}`, "mono", "middle");
  });
  [1, 3, 5, 7].forEach((i) => d.ring(tx(i), 130, 60, 46, "reqS", d.win(0.4 + i * 0.12, 2.8, 0.2), 6, 2));
  d.chip(368, 196, 224, 30, "backing up #8 and #9", "hotF", d.win(3.0, 11.0, 0.2), "lm");
  [1, 3, 5, 7].forEach((i) => d.rect(tx(i), 130, 60, 46, "hotF", 6, d.win(3.1, i === 3 ? 6.6 : 11.0, 0.2)));
  d.text(48, 216, "set aside", "m");
  d.rect(112, 196, 60, 34, "ghost", 6);
  d.track("cow", `M${tx(3) + 30},176 V213 H142`);
  d.add(`<g opacity="0"><rect class="hotF" x="-30" y="-17" width="60" height="34" rx="6"/><text class="mono" x="0" y="4.5" text-anchor="middle">#9</text>${d.move("cow", 5.8, 6.6)}${d.op([[0, 0], [5.75, 0], [5.8, 1], [11.2, 1], [11.5, 0]])}</g>`);
  d.track("w", `M${tx(3) + 30},84 V130`);
  d.packet("w", 5.3, 5.8, "req");
  d.path("down", "M320,248 V300", "wire");
  d.rect(X0, 302, 576, 238, "store");
  d.text(48, 326, "Cloud storage · acme", "l");
  d.rect(48, 342, 186, 178, "box");
  d.text(62, 366, "File list", "l");
  d.text(62, 384, "which files make up acme", "m");
  ["full copy #3", "changes #5", "changes #7"].forEach((s, i) => d.text(62, 412 + i * 22, s, "sm"));
  d.text(62, 478, "changes #9", "sm", "start", d.from(11.9));
  d.ring(48, 342, 186, 178, "hotS", d.pulse(11.3, 12.9), 10, 3);
  const packs: [number, number, string][] = [[252, 112, "full copy #3"], [374, 64, "#5"], [448, 64, "#7"]];
  packs.forEach(([x, w, s]) => {
    d.chip(x, 342, w, 60, s, "chip", "", "sm");
    d.chip(x, 412, w, 24, "map", "chip", "", "monom");
  });
  d.chip(522, 342, 70, 60, "#9", "hotF", d.from(9.4), "sm");
  d.chip(522, 412, 70, 24, "map", "hotF", d.from(10.2), "monom");
  d.text(252, 462, "backup files never change;", "m");
  d.text(252, 480, "only the file list is updated", "m");
  [1, 5, 7].forEach((i, k) => {
    d.track(`s${i}`, `M${tx(i) + 30},176 V286 H557 V370`);
    d.packet(`s${i}`, 8.3 + k * 0.3, 9.3 + k * 0.3, "hot", false, 5.5);
  });
  d.track("scow", `M142,230 V286 H557 V370`);
  d.packet("scow", 9.0, 10.0, "hot", false, 5.5);
  d.add(`<g opacity="0"><rect class="box" x="44" y="126" width="556" height="54" rx="6"/><text class="lm" x="320" y="158" text-anchor="middle">brand-new server: rebuilding from the backup…</text>${d.op([[0, 0], [13.4, 0], [13.7, 1], [15.1, 1], [15.6, 0]])}</g>`);
  d.track("r1", "M141,342 V270 H250 V176");
  d.track("r2", "M406,412 V270 H390 V176");
  d.track("r3", "M557,412 V270 H530 V176");
  d.packet("r1", 13.6, 14.4, "req");
  d.packet("r2", 14.2, 15.0, "req");
  d.packet("r3", 14.6, 15.4, "req");
  d.captions([
    [0, 2.9, "Every time blocks are saved, they're stamped with an edit number"],
    [2.9, 5.3, "To back up, the server gathers every block stamped since the last backup: here #8 and #9. New edits get #10"],
    [5.3, 8.1, "If a block changes during the backup, its old version is set aside first, so the backup is a clean snapshot of one moment"],
    [8.1, 11.1, "The snapshot is uploaded as one new file, plus a map of where each block sits inside it"],
    [11.1, 13.3, "Last, the file list is updated: that's when the backup counts. It only succeeds if nobody else changed the list, so two servers can't clash"],
    [13.3, 17, "A brand-new server rebuilds from the file list and the maps, then downloads blocks only when they're needed"],
  ]);
  return d;
}

// ==================================================================== 4. bigger than the server

function tiering() {
  const d = new Diagram(
    "tr", 16, 590,
    "Databases bigger than the server",
    "Cloud storage keeps everything; the server keeps what's in use",
    "Every block on the server is also in a backup file in cloud storage, at a known spot. When the server gets too full, the blocks used least recently are removed from it; they are still in cloud storage. A query that needs one of them finds it missing and stops. The server downloads just that part of the backup file, plus the next few blocks, and runs the query again, which succeeds.",
  );
  d.rect(X0, 92, 300, 316);
  d.text(48, 116, "On the server", "l");
  d.text(48, 136, "limit: 8 GB", "m");
  d.text(316, 136, "8.1 GB used", "m", "end", d.until(5.0));
  d.text(316, 136, "6 GB used", "m", "end", d.from(5.0));
  const lx = (c: number) => 48 + c * 66;
  const ly = (r: number) => 152 + r * 42;
  const cold = (r: number) => r >= 4;
  for (let r = 0; r < 6; r++)
    for (let c = 0; c < 4; c++) {
      if (cold(r)) {
        d.rect(lx(c), ly(r), 56, 34, "ghost", 5);
        d.rect(lx(c), ly(r), 56, 34, "tile", 5, d.op([[0, 1], [3.4 + c * 0.15, 1], [3.9 + c * 0.15, 0], [r === 5 && c < 3 ? 10.6 : 15.7, 0], [r === 5 && c < 3 ? 11.0 : 16, 1]]));
      } else d.rect(lx(c), ly(r), 56, 34, "tile", 5);
    }
  d.add(`<g opacity="0"><rect class="hotF" x="${lx(0) - 4}" y="${ly(4) - 4}" width="${3 * 66 + 64}" height="${2 * 42}" rx="7"/><text class="lm" x="${lx(0) + 132}" y="${ly(5) + 22}" text-anchor="middle">used least recently</text>${d.win(2.9, 4.4, 0.2)}</g>`);
  d.rect(348, 92, 260, 316, "store");
  d.text(364, 116, "Cloud storage", "l");
  d.text(364, 136, "every block, in backup files", "m");
  const py = (k: number) => 156 + k * 82;
  for (let k = 0; k < 3; k++) {
    d.text(364, py(k) + 4, `backup file ${k + 1}`, "m");
    for (let s = 0; s < 8; s++) d.rect(364 + s * 28.5, py(k) + 12, 25, 36, "tile", 3);
  }
  d.add(`<g opacity="0">`);
  d.path("l1", `M${lx(3) + 56},${ly(1) + 17} C330,${ly(1) + 17} 340,${py(0) + 30} 364,${py(0) + 30}`, "wired", false);
  d.path("l2", `M${lx(3) + 56},${ly(5) + 17} C330,${ly(5) + 17} 330,${py(2) + 30} 364,${py(2) + 30}`, "wired", false);
  d.add(`${d.win(0.4, 2.8, 0.3)}</g>`);
  d.rect(X0, 428, 300, 36, "chip", 18);
  d.text(X0 + 150, 451, "SELECT … FROM events …", "mono", "middle");
  d.track("q", `M182,428 V${ly(5) + 34}`);
  d.packet("q", 5.9, 6.7, "req");
  d.rect(lx(1), ly(5), 56, 34, "badF", 5, d.win(6.7, 8.2, 0.15));
  d.text(lx(1) + 28, ly(5) + 22, "missing", "sm", "middle", d.win(6.8, 8.2, 0.15));
  d.cross(X0 + 284, 446, d.win(7.0, 8.4, 0.15), 7);
  d.rect(364 + 2 * 28.5, py(2) + 12, 3 * 28.5 - 3.5, 36, "hotF", 3, d.win(8.6, 11.2, 0.2));
  d.text(364 + 3.5 * 28.5, py(2) + 64, "download just this part", "m", "middle", d.win(8.7, 11.2, 0.2));
  d.track("g", `M${364 + 3.5 * 28.5},${py(2) + 12} V${py(2) - 8} H330 V${ly(5) + 17} H${lx(1) + 28}`);
  d.packet("g", 9.4, 10.6, "hot", false, 7);
  for (let c = 0; c < 3; c++) d.rect(lx(c), ly(5), 56, 34, "okF", 5, d.win(10.6 + c * 0.1, 14.8, 0.2));
  d.packet("q", 11.6, 12.4, "req");
  d.packet("q", 12.5, 13.3, "ok", true);
  d.chip(348, 428, 150, 36, "42 rows", "okF", d.win(13.3, 15.6, 0.2), "lm");
  d.captions([
    [0, 2.8, "Every block on the server also exists in a backup file in cloud storage, at a known spot"],
    [2.8, 5.6, "When the server gets too full, the blocks used least recently are removed from it. They're still safe in cloud storage"],
    [5.6, 8.5, "A query needs one of those blocks. Postgres finds it missing and stops the query"],
    [8.5, 11.4, "The server downloads just that part of the backup file, plus the next few blocks in case the query needs them too"],
    [11.4, 16, "It runs the query again, and this time it works. Your app just sees a slightly slower answer, so a database can outgrow the server"],
  ]);
  return d;
}

// ==================================================================== 5. AWS

function aws() {
  const d = new Diagram(
    "aw", 18, 600,
    "How it runs on AWS",
    "Servers can come and go: every change is logged in S3 first",
    "The router looks up which server handles this customer and sends the query there. Before answering, the server adds the change to a log in S3; entries can only be added at the exact end of the log. In the background, full backups are saved and old log entries are cleared out. When server A crashes, nothing confirmed is lost. The router starts server B, which marks itself the new owner, loads the backup, replays the log and adds a lock entry. If server A comes back, its writes are rejected.",
  );
  d.rect(X0, 92, 160, 56);
  d.text(112, 125, "Your app", "l", "middle");
  d.path("c", "M192,120 H228");
  d.rect(230, 92, 180, 56);
  d.text(320, 116, "Router", "l", "middle");
  d.text(320, 136, "finds the right server", "m", "middle");
  d.path("o", "M410,120 H426", "wire");
  d.rect(428, 92, 180, 56, "store");
  d.text(440, 114, "acme is served by", "m");
  d.text(440, 134, "server A", "lm", "start", d.until(14.2));
  d.text(440, 134, "server B", "lm", "start", d.from(14.2));
  d.ring(428, 92, 180, 56, "reqS", d.pulse(0.9, 1.7), 10, 3);
  d.ring(428, 92, 180, 56, "okS", d.pulse(13.9, 15.0), 10, 3);
  d.path("ra", "M320,148 V172 H167 V194");
  d.path("rb", "M320,148 V172 H473 V194", "wire");
  d.add(`<g>`);
  d.rect(X0, 196, 270, 110);
  d.text(48, 222, "Server A", "l");
  d.text(48, 242, "runs Postgres for acme", "m");
  d.rect(48, 256, 238, 34, "inner", 6);
  d.text(167, 278, "its disk is only a cache", "lm", "middle");
  d.add(`${d.op([[0, 1], [8.9, 1], [9.4, 0.35], [17.6, 0.35], [18, 1]])}</g>`);
  d.cross(276, 222, d.win(9.0, 10.8, 0.2), 11);
  d.rect(338, 196, 270, 110, "boxd", 10, d.until(10.6));
  d.add(`<g opacity="0">`);
  d.rect(338, 196, 270, 110);
  d.text(354, 222, "Server B", "l");
  d.text(354, 242, "started by the router", "m");
  d.rect(354, 256, 238, 34, "inner", 6);
  d.text(473, 278, "its disk is only a cache", "lm", "middle");
  d.add(`${d.from(10.6)}</g>`);
  d.rect(X0, 352, 340, 124, "store");
  d.rect(48, 366, 308, 44, "box", 6);
  d.text(48, 440, "Change log in S3", "l");
  d.text(48, 460, "new entries only at the very end", "m");
  const slot = (i: number) => 52 + i * 40;
  const rec = (i: number, cls: string, anim: string, label = "") => {
    d.add(`<g${anim ? ` opacity="0"` : ""}>`);
    d.rect(slot(i), 370, 36, 36, cls, 4);
    if (label) d.text(slot(i) + 18, 392, label, "sm", "middle");
    d.add(`${anim}</g>`);
  };
  rec(0, "tile", d.op([[0, 1], [7.4, 1], [7.9, 0], [17.6, 0], [18, 1]]));
  rec(1, "tile", d.op([[0, 1], [7.6, 1], [8.1, 0], [17.6, 0], [18, 1]]));
  rec(2, "tile", "");
  rec(3, "hotF", d.from(4.1));
  rec(4, "okF", d.from(13.6), "lock");
  d.add(`<g><path class="hotS" d="M0,-8 V8"/><animateTransform attributeName="transform" type="translate" dur="18s" repeatCount="indefinite" calcMode="discrete" keyTimes="0;${n4(4.1 / 18)};${n4(13.6 / 18)}" values="${slot(3) - 2},388;${slot(4) - 2},388;${slot(5) - 2},388"/></g>`);
  d.rect(388, 352, 220, 124, "store");
  d.rect(404, 366, 92, 44, "box", 6);
  d.text(450, 385, "file list", "lm", "middle");
  d.text(450, 402, "owner #3", "monom", "middle", d.until(11.4));
  d.text(450, 402, "owner #4", "monom", "middle", d.from(11.4));
  d.chip(504, 366, 88, 44, "backups", "chip", "", "sm");
  d.text(404, 440, "Backups in S3", "l");
  d.text(404, 460, "full copies + file list", "m");
  d.ring(404, 366, 92, 44, "hotS", d.pulse(6.8, 7.8), 6, 3);
  d.ring(404, 366, 92, 44, "okS", d.pulse(10.9, 12.0), 6, 3);
  d.packet("c", 0.2, 0.8);
  d.packet("ra", 1.7, 2.6);
  d.track("aj", `M167,306 V330 H${slot(3) + 18} V374`);
  d.packet("aj", 3.2, 4.1, "hot");
  d.packet("ra", 4.6, 5.4, "ok", true);
  d.packet("c", 5.45, 5.9, "ok", true);
  d.track("as", "M240,306 V340 H450 V366");
  d.packet("as", 6.1, 6.9, "hot");
  d.packet("rb", 10.0, 10.6, "req");
  d.track("sb", "M548,366 V306");
  d.packet("sb", 11.6, 12.3, "req");
  d.track("jb", `M${slot(2) + 18},370 V336 H420 V306`);
  d.packet("jb", 12.3, 13.1, "req");
  d.track("bj", `M520,306 V344 H${slot(4) + 18} V374`);
  d.packet("bj", 13.1, 13.6, "ok");
  d.track("aj2", `M100,306 V336 H${slot(5) + 18} V374`);
  d.add(`<circle r="6.5" class="hot dot" opacity="0">${d.move("aj2", 14.9, 15.7)}${d.op([[0, 0], [14.85, 0], [14.9, 0.7], [15.7, 0.7], [15.9, 0]])}</circle>`);
  d.cross(slot(5) + 18, 388, d.win(15.7, 17.4, 0.15), 10);
  d.captions([
    [0, 3.0, "The router looks up which server handles this customer and sends the query there"],
    [3.0, 6.0, "Before answering, the server adds the change to a log in S3. An entry can only go at the exact end of the log, which stops two servers from both writing"],
    [6.0, 8.8, "In the background, full backups are saved and old log entries are cleared out"],
    [8.8, 10.4, "Server A crashes. Nothing confirmed is lost: its disk was only a cache, and every change is already in S3"],
    [10.4, 14.6, "The router starts server B. It marks itself the new owner, loads the latest backup, replays the log, and adds a lock entry"],
    [14.6, 18, "If server A wakes up and tries to write, it's rejected because the log has moved on. It can never confirm a write again"],
  ]);
  return d;
}

// ==================================================================== 6. copies

function branching() {
  const d = new Diagram(
    "br", 16, 630,
    "Copying a database instantly",
    "A copy shares the original's backup files instead of duplicating them",
    "acme's file list points at the backup files that make up its database. Making a copy writes a new file list that points at the same files, so nothing is duplicated. It also leaves a note on the original so the shared files are not deleted. When the copy is first used it downloads only the data it reads. New changes to the copy are saved under its own name. Later the copy can be made independent: it copies the shared files and removes the note.",
  );
  d.rect(X0, 92, 576, 326, "store");
  d.text(48, 116, "Cloud storage", "l");
  d.text(60, 146, "acme (original)", "m");
  d.text(340, 146, "acme-pr-142 (copy)", "m");
  d.add(`<line class="wire" x1="324" x2="324" y1="132" y2="404" stroke-dasharray="4 4"/>`);
  d.chip(60, 158, 110, 42, "file list", "box", "", "lm");
  const pk: [number, number, string][] = [[60, 110, "full copy"], [178, 62, "chg"], [248, 62, "chg"]];
  pk.forEach(([x, w]) => d.path(`ph${x}`, `M115,200 V214 H${x + w / 2} V232`, "wire"));
  pk.forEach(([x, w, s]) => d.chip(x, 234, w, 48, s === "chg" ? "changes" : s, "chip", "", "sm"));
  d.ring(60, 158, 110, 42, "reqS", d.pulse(0.3, 1.6), 6, 3);
  d.chip(340, 158, 110, 42, "file list", "box", d.from(2.9), "lm");
  d.add(`<g opacity="0">`);
  pk.forEach(([x, w]) => d.path(`fh${x}`, `M395,200 V222 H${x + w - 12} V232`, "wired"));
  d.add(`${d.win(2.9, 14.4, 0.3)}</g>`);
  d.ring(340, 158, 110, 42, "hotS", d.pulse(2.9, 4.4), 6, 3);
  d.chip(60, 304, 248, 32, "note: acme-pr-142 still uses these", "hotF", d.op([[0, 0], [5.4, 0], [5.7, 1], [13.9, 1], [14.4, 0]]), "sm");
  d.chip(340, 234, 130, 48, "its own changes", "okF", d.from(11.0), "sm");
  ["full copy", "changes", "changes"].forEach((s, i) => d.chip(340 + i * 84, 352, 76, 32, s, "okF", d.from(13.4 + i * 0.25), "sm"));
  d.text(340, 340, "its own copies, after detach()", "m", "start", d.from(13.2));
  d.rect(X0, 440, 280, 66);
  d.text(48, 466, "acme's server", "l");
  d.text(48, 486, "keeps working as usual", "m");
  d.add(`<g opacity="0">`);
  d.rect(328, 440, 280, 66);
  d.text(344, 466, "acme-pr-142's server", "l");
  d.text(344, 486, "loads data only when it's needed", "m");
  d.add(`${d.from(7.6)}</g>`);
  d.track("f1", "M115,282 V428 H440 V440");
  d.track("f2", "M276,282 V424 H470 V440");
  d.packet("f1", 8.2, 9.2, "req");
  d.packet("f2", 8.7, 9.6, "req");
  d.track("w", "M378,440 V282");
  d.packet("w", 10.4, 11.0, "hot");
  pk.forEach(([x, w], i) => {
    d.track(`c${i}`, `M${x + w / 2},282 V${i === 0 ? 292 : 296} H${378 + i * 84} V352`);
    d.packet(`c${i}`, 12.8 + i * 0.25, 13.4 + i * 0.25, "ok", false, 5.5);
  });
  d.captions([
    [0, 2.6, "acme's file list points at the backup files that make up its database"],
    [2.6, 5.2, "Making a copy just writes a new file list pointing at the same files. Nothing is duplicated, so even a huge database copies in seconds"],
    [5.2, 7.6, "It also leaves a note on the original: don't delete these files, the copy still needs them"],
    [7.6, 10.2, "When the copy is first used, it downloads only the data it actually reads"],
    [10.2, 12.6, "New changes to the copy are saved under its own name. The original never sees them"],
    [12.6, 16, "Later, the copy can be made fully independent with detach(): it copies the shared files and removes the note"],
  ]);
  return d;
}

const out = join(import.meta.dir);
const all = { "1-overview": overview(), "2-commit-path": commitPath(), "3-replication": replication(), "4-tiering": tiering(), "5-aws": aws(), "6-branching": branching() };
for (const [name, d] of Object.entries(all)) {
  writeFileSync(join(out, `${name}.svg`), d.render());
  console.log(`${name}.svg  ${d.T}s loop`);
}
