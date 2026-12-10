/**
 * Monthly cost model for pglite-s3 on Cloudflare and AWS (us-east-1 list prices, Dec 2026),
 * for the current design ("today") and the cost redesign ("redesign", see COSTS.md).
 *   bun bench/cost-model.ts                    # built-in scenarios, today vs redesign
 *   bun bench/cost-model.ts '{"tenants":200,"gb":2,"queriesPerDay":50000,"writeShare":0.2,"activeHours":4,"sessions":3}'
 *
 * Per-operation inputs are measured, not guessed:
 *   - Cloudflare rows written per commit, all-in (data pages written back later included), from
 *     the cursors' own counters in workerd (bench/billed-rows.ts): today 3.1 for inserts and hot
 *     updates, 5.4 for updates of random rows in a large table; redesign 1.06 and 1.8. Reads of
 *     settled pages write ~0.03 rows; reads of pages a random update touched write 4.2 (0.6).
 *   - Rows per replication ship: today 13 + 3 per chunk shipped (bench/replication-ops.ts).
 *   - Memory per active tenant on a Bun host: ~85 MB (PGlite heap + chunk cache + SQLite).
 */
const CF = {
  base: 5, workerReqIncl: 10e6, workerReq: 0.3 / 1e6, workerCpuIncl: 30e6, workerCpu: 0.02 / 1e6,
  doReqIncl: 1e6, doReq: 0.15 / 1e6, gbsIncl: 400e3, gbs: 12.5 / 1e6, rowsWIncl: 50e6, rowsW: 1 / 1e6,
  sqlIncl: 5, sql: 0.2, r2: 0.015, r2Free: 10, classA: 4.5 / 1e6, classAFree: 1e6, classB: 0.36 / 1e6, classBFree: 10e6,
  wsRatio: 20, // incoming WebSocket messages billed 20:1 as requests
};
const AWS = {
  vcpuS: 0.0000276944, gbS: 0.0000036667, snapW: 0.0038, snapR: 0.00155, snapStore: 0.08,
  expressPut: 0.00113 / 1000, expressUpGB: 0.0032, s3: 0.023, s3Put: 0.005 / 1000, s3Get: 0.0004 / 1000,
  egressGB: 0.09, fargateVcpuH: 0.03238, fargateGBH: 0.00356,
  spot: 0.35, // Fargate Spot (ARM): "up to 70% off"; 65% assumed
  ipv4H: 0.005,
};

export interface Scenario {
  name?: string;
  tenants: number;
  /** Logical database size per tenant (GB); stored ~4x smaller with zstd. */
  gb: number;
  queriesPerDay: number;
  writeShare: number;
  /** Share of writes that update random rows of a large table (the rest append or hit hot rows). */
  randomWrites?: number;
  /** Hours per day a tenant is in use (writes spread over them). */
  activeHours: number;
  /** Separate bursts of use per day (connections, MicroVM resumes). */
  sessions: number;
  /** Today's PGLITE_REPLICATION_DELAY_MS in seconds (default 2). */
  shipWindowS?: number;
  responseKB?: number;
  coldReadsPerTenantMonth?: number;
  /** Commits sharing one journal append (group commit under concurrency). */
  groupCommit?: number;
}

type Design = "today" | "redesign";
const sum = (o: Record<string, number>) => Object.values(o).reduce((a, b) => a + b, 0);
const over = (x: number, incl: number) => Math.max(0, x - incl);

function shared(s: Scenario) {
  const q = s.queriesPerDay * 30 * s.tenants;
  const w = q * s.writeShare;
  const rnd = s.randomWrites ?? 0.3;
  const stored = s.gb / 4;
  const activeS = s.tenants * 30 * s.activeHours * 3600;
  // Ships happen once per window while a tenant keeps writing, and once after each burst.
  const ships = (windowS: number) => Math.min(w, activeS / (windowS + 0.3) + s.tenants * 30 * s.sessions);
  // Distinct 64KB chunks a ship carries: WAL (~150 small commits per chunk) + data pages.
  const chunksPerShip = (commits: number) =>
    Math.min(s.gb * 16384, commits / 150 + 1 + commits * (0.02 + 1.5 * rnd));
  return { q, w, r: q - w, rnd, stored, ships, chunksPerShip };
}

/**
 * transport: "http" = public HTTP (a Worker request + a Durable Object request per query);
 * "binding" = the app's own Worker calls ours over a service binding (no extra Worker request
 * fee); "websocket" = one hibernatable WebSocket per client connection (messages billed 20:1).
 */
function cloudflare(s: Scenario, d: Design, transport: "http" | "binding" | "websocket" = "http") {
  const { q, w, r, rnd, stored, ships: shipsFor, chunksPerShip } = shared(s);
  const ships = shipsFor(d === "today" ? (s.shipWindowS ?? 2) : 300);
  const perShip = chunksPerShip(w / Math.max(1, ships));
  // A random-row update also makes later reads of its pages write them back (hint bits,
  // pruning): measured 4.2 rows per such read today, 0.6 redesigned; half the pages assumed reread.
  const rowsPerWrite = d === "today" ? 3.1 + rnd * (5.41 - 3.1 + 4.21 / 2) : 1.06 + rnd * (1.8 - 1.06 + 0.58 / 2);
  const rowsPerRead = d === "today" ? 0.03 : 0.02;
  const rowsPerShip = d === "today" ? 13 + 3 * perShip : 5;
  const shipMB = (perShip * 64 * 1024) / 4 / 1e6;
  const puts = d === "today" ? (perShip > 5 ? 4 : 3) : 2 + Math.floor(shipMB / 16);
  const ws = transport === "websocket";
  const connects = s.tenants * 30 * s.sessions * 2;
  return {
    plan: CF.base,
    workerRequests: transport === "binding" ? 0 : over(ws ? connects : q, CF.workerReqIncl) * CF.workerReq,
    workerCpu: over(ws ? connects : q, CF.workerCpuIncl) * CF.workerCpu,
    doRequests: over((ws ? q / CF.wsRatio + connects : q) + ships, CF.doReqIncl) * CF.doReq,
    doDuration: over((q * 0.005 + ships * 0.3) * 0.128, CF.gbsIncl) * CF.gbs,
    doRowsWritten: over(w * rowsPerWrite + r * rowsPerRead + ships * rowsPerShip, CF.rowsWIncl) * CF.rowsW,
    doStorage: over(s.tenants * Math.min(stored, 8), CF.sqlIncl) * CF.sql,
    r2Storage: over(s.tenants * stored * 1.5, CF.r2Free) * CF.r2,
    r2ClassA: over(ships * puts, CF.classAFree) * CF.classA,
    r2ClassB: over(s.tenants * (s.coldReadsPerTenantMonth ?? 20_000), CF.classBFree) * CF.classB,
  };
}

function awsStorage(s: Scenario, d: Design) {
  const { q, w, stored, ships: shipsFor, chunksPerShip } = shared(s);
  // Today a snapshot ships every window; with the journal holding commits, the redesign
  // snapshots every 15 minutes (or 64MB of journal) so the tail stays short.
  const ships = shipsFor(d === "today" ? (s.shipWindowS ?? 2) : 900);
  const perShip = chunksPerShip(w / Math.max(1, ships));
  const puts = d === "today" ? (perShip > 5 ? 4 : 3) : 2;
  return {
    journal: (w / (s.groupCommit ?? 1)) * AWS.expressPut + ((w * 10) / 1e6) * AWS.expressUpGB,
    s3Storage: s.tenants * stored * 1.5 * AWS.s3,
    s3Puts: ships * puts * AWS.s3Put,
    s3Gets: s.tenants * (s.coldReadsPerTenantMonth ?? 20_000) * AWS.s3Get,
    // Responses gzip ~4x in the redesign; same-region clients pay no internet egress at all.
    egress: ((q * (s.responseKB ?? 2)) / 1e6) * AWS.egressGB * (d === "today" ? 1 : 0.25),
  };
}

/** One MicroVM per tenant: 1 GB / 0.5 vCPU, suspends 5 min after the last request. */
function awsMicrovm(s: Scenario) {
  const runHours = s.tenants * 30 * (s.activeHours + (s.sessions * 5) / 60);
  return {
    compute: runHours * 3600 * (0.5 * AWS.vcpuS + 1 * AWS.gbS),
    snapshots: s.tenants * 30 * s.sessions * (AWS.snapW + AWS.snapR) + s.tenants * AWS.snapStore,
    router: 2 * (0.25 * AWS.fargateVcpuH + 0.5 * AWS.fargateGBH) * 730,
    ...awsStorage(s, "today"),
  };
}

/**
 * Many tenants per host. Today: on-demand Fargate ARM 2 vCPU / 8 GB, 0.3 GB per active tenant,
 * a separate router service. Redesign: Fargate Spot, 0.1 GB per active tenant (measured ~85 MB),
 * routing built into every host, small tasks while the fleet is small, at least 2 for failover.
 */
function awsHosts(s: Scenario, d: Design) {
  const concurrent = Math.min(s.tenants, Math.ceil(((s.tenants * s.activeHours) / 24) * 3));
  const peakQps = (3 * s.queriesPerDay * 30 * s.tenants) / (30 * 86400);
  const memGB = concurrent * (d === "today" ? 0.3 : 0.1);
  const big = d === "today" || memGB > 3 || peakQps > 1500;
  const [vcpu, gb] = big ? [2, 8] : [1, 2];
  const tasks = Math.max(2, Math.ceil(memGB / (gb * 0.75)), Math.ceil(peakQps / 2000 / vcpu));
  const taskMonth = (vcpu * AWS.fargateVcpuH + gb * AWS.fargateGBH) * 730 * (d === "today" ? 1 : AWS.spot);
  return {
    hosts: tasks * taskMonth,
    // Today the router is its own service (2 small on-demand tasks); the redesign runs it in every host.
    router: d === "today" ? 2 * (0.25 * AWS.fargateVcpuH + 0.5 * AWS.fargateGBH) * 730 : 0,
    publicIPv4: d === "today" ? 0 : tasks * AWS.ipv4H * 730,
    ...awsStorage(s, d),
    tasks,
    taskSize: vcpu * 100 + gb, // e.g. 208 = 2 vCPU / 8 GB (informational)
  };
}

export function estimate(s: Scenario) {
  const pick = (o: Record<string, number>) => {
    const { tasks, taskSize, ...money } = o;
    return { total: sum(money), ...o };
  };
  return {
    name: s.name ?? "custom",
    queriesPerMonth: s.queriesPerDay * 30 * s.tenants,
    today: {
      cloudflare: pick(cloudflare(s, "today")),
      awsMicrovm: pick(awsMicrovm(s)),
      awsSharedHosts: pick(awsHosts(s, "today")),
    },
    redesign: {
      cloudflareHttp: pick(cloudflare(s, "redesign", "http")),
      cloudflareBinding: pick(cloudflare(s, "redesign", "binding")),
      cloudflareWebSocket: pick(cloudflare(s, "redesign", "websocket")),
      awsSpotHosts: pick(awsHosts(s, "redesign")),
    },
  };
}

export const SCENARIOS: Scenario[] = [
  { name: "hobby: 10 tenants", tenants: 10, gb: 0.1, queriesPerDay: 2_000, writeShare: 0.2, activeHours: 2, sessions: 4, shipWindowS: 30 },
  { name: "long tail: 1,000 small tenants", tenants: 1000, gb: 0.2, queriesPerDay: 5_000, writeShare: 0.2, activeHours: 1, sessions: 6, shipWindowS: 30 },
  { name: "busy SaaS: 50 tenants", tenants: 50, gb: 5, queriesPerDay: 1_000_000, writeShare: 0.1, activeHours: 24, sessions: 1, shipWindowS: 10, groupCommit: 2 },
  { name: "one big tenant", tenants: 1, gb: 50, queriesPerDay: 20_000_000, writeShare: 0.1, activeHours: 24, sessions: 1, shipWindowS: 10, groupCommit: 4 },
];

if (import.meta.main) {
  const arg = process.argv[2];
  const list = arg ? [JSON.parse(arg) as Scenario] : SCENARIOS;
  const r = (n: number) => Math.round(n).toLocaleString("en-US");
  for (const s of list) {
    const e = estimate(s);
    console.log(`\n${e.name}  (${r(e.queriesPerMonth)} queries/mo)`);
    for (const [phase, rows] of Object.entries({ today: e.today, redesign: e.redesign })) {
      for (const [k, v] of Object.entries(rows)) {
        const { total, tasks, taskSize, ...parts } = v as Record<string, number>;
        const top = Object.entries(parts).sort((a, b) => b[1] - a[1]).slice(0, 3);
        console.log(`  ${phase.padEnd(8)} ${k.padEnd(19)} $${r(total).padStart(6)}/mo   ${top.map(([n, x]) => `${n} $${r(x)}`).join(", ")}`);
      }
    }
  }
}
