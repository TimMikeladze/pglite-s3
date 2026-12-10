/**
 * Monthly cost model for pglite-s3 on Cloudflare and AWS (us-east-1, list prices as of Dec 2026).
 *   bun bench/cost-model.ts                    # built-in scenarios
 *   bun bench/cost-model.ts '{"tenants":200,"gb":2,"queriesPerDay":50000,"writeShare":0.2,"activeHours":4,"sessions":3,"shipWindowS":30}'
 *
 * Per-operation inputs are measured (bench/throughput.ts, bench/replication-ops.ts):
 *   - a commit writes ~2 SQLite rows locally; a read ~0.2 (pages written back after hint bits)
 *   - a replication ship uploads 3 objects (one small commit) to 4 (a burst: the file table changes)
 *     and writes 11-22 SQLite rows; one ship per `shipWindowS` while a tenant keeps writing
 *   - a journal record is ~10 KB (chunk images, zstd)
 */
const CF = {
  base: 5, workerReqIncl: 10e6, workerReq: 0.3 / 1e6, workerCpuIncl: 30e6, workerCpu: 0.02 / 1e6,
  doReqIncl: 1e6, doReq: 0.15 / 1e6, gbsIncl: 400e3, gbs: 12.5 / 1e6, rowsWIncl: 50e6, rowsW: 1 / 1e6,
  sqlIncl: 5, sql: 0.2, r2: 0.015, r2Free: 10, classA: 4.5 / 1e6, classAFree: 1e6, classB: 0.36 / 1e6, classBFree: 10e6,
};
const AWS = {
  vcpuS: 0.0000276944, gbS: 0.0000036667, snapW: 0.0038, snapR: 0.00155, snapStore: 0.08,
  expressPut: 0.00113 / 1000, expressUpGB: 0.0032, s3: 0.023, s3Put: 0.005 / 1000, s3Get: 0.0004 / 1000,
  egressGB: 0.09, fargateVcpuH: 0.03238, fargateGBH: 0.00356,
};

export interface Scenario {
  name?: string;
  tenants: number;
  /** Logical database size per tenant (GB); stored ~4x smaller with zstd. */
  gb: number;
  queriesPerDay: number;
  writeShare: number;
  /** Hours per day a tenant is in use (writes spread over them). */
  activeHours: number;
  /** Separate bursts of use per day (MicroVM suspend/resume cycles). */
  sessions: number;
  /** PGLITE_REPLICATION_DELAY_MS in seconds. */
  shipWindowS?: number;
  responseKB?: number;
  coldReadsPerTenantMonth?: number;
  /** Commits sharing one journal append (group commit under concurrency). */
  groupCommit?: number;
}

const sum = (o: Record<string, number>) => Object.values(o).reduce((a, b) => a + b, 0);

export function estimate(s: Scenario) {
  const window = s.shipWindowS ?? 2;
  const q = s.queriesPerDay * 30 * s.tenants;
  const w = q * s.writeShare;
  const r = q - w;
  const ships = Math.min(w, (s.tenants * 30 * s.activeHours * 3600) / (window + 0.3));
  const burst = ships > 0 && w / ships > 5;
  const puts = burst ? 4 : 3;
  const rowsPerShip = burst ? 22 : 11;
  const stored = s.gb / 4;
  const cold = s.coldReadsPerTenantMonth ?? 20_000;
  const cloudflare = {
    plan: CF.base,
    workerRequests: Math.max(0, q - CF.workerReqIncl) * CF.workerReq,
    workerCpu: Math.max(0, q * 1 - CF.workerCpuIncl) * CF.workerCpu,
    doRequests: Math.max(0, q + ships - CF.doReqIncl) * CF.doReq,
    doDuration: Math.max(0, (q * 0.005 + ships * 0.3) * 0.128 - CF.gbsIncl) * CF.gbs,
    doRowsWritten: Math.max(0, w * 2 + r * 0.2 + ships * rowsPerShip - CF.rowsWIncl) * CF.rowsW,
    doStorage: Math.max(0, s.tenants * Math.min(stored, 8) - CF.sqlIncl) * CF.sql,
    r2Storage: Math.max(0, s.tenants * stored * 1.5 - CF.r2Free) * CF.r2,
    r2ClassA: Math.max(0, ships * puts - CF.classAFree) * CF.classA,
    r2ClassB: Math.max(0, s.tenants * cold - CF.classBFree) * CF.classB,
  };
  const storage = {
    journal: (w / (s.groupCommit ?? 1)) * AWS.expressPut + ((w * 10) / 1e6) * AWS.expressUpGB,
    s3Storage: s.tenants * stored * 1.5 * AWS.s3,
    s3Puts: ships * puts * AWS.s3Put,
    s3Gets: s.tenants * cold * AWS.s3Get,
    egress: ((q * (s.responseKB ?? 2)) / 1e6) * AWS.egressGB,
  };
  // One MicroVM per tenant: 1 GB / 0.5 vCPU baseline, suspends 5 min after the last request.
  const runHours = s.tenants * 30 * (s.activeHours + (s.sessions * 5) / 60);
  const microvm = {
    compute: runHours * 3600 * (0.5 * AWS.vcpuS + 1 * AWS.gbS),
    snapshots: s.tenants * 30 * s.sessions * (AWS.snapW + AWS.snapR) + s.tenants * AWS.snapStore,
    router: 2 * (0.25 * AWS.fargateVcpuH + 0.5 * AWS.fargateGBH) * 730,
    ...storage,
  };
  // Shared hosts: Fargate ARM 2 vCPU / 8 GB tasks; 0.3 GB per active tenant; 2,000 ops/s per vCPU; 3x peak.
  const concurrent = Math.min(s.tenants, Math.ceil(((s.tenants * s.activeHours) / 24) * 3));
  const peakQps = (3 * q) / (30 * 86400);
  const tasks = Math.max(2, Math.ceil((concurrent * 0.3) / 8), Math.ceil(peakQps / 2000 / 2));
  const shared = { hosts: tasks * (2 * AWS.fargateVcpuH + 8 * AWS.fargateGBH) * 730, ...storage };
  return {
    name: s.name ?? "custom",
    queriesPerMonth: q,
    shipsPerMonth: Math.round(ships),
    cloudflare: { total: sum(cloudflare), ...cloudflare },
    awsMicrovm: { total: sum(microvm), ...microvm },
    awsSharedHosts: { total: sum(shared), tasks, ...shared },
  };
}

const SCENARIOS: Scenario[] = [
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
    console.log(`\n${e.name}  (${r(e.queriesPerMonth)} queries/mo, ${r(e.shipsPerMonth)} ships/mo)`);
    for (const k of ["cloudflare", "awsMicrovm", "awsSharedHosts"] as const) {
      const { total, ...parts } = e[k] as Record<string, number>;
      const top = Object.entries(parts).filter(([n]) => n !== "tasks").sort((a, b) => b[1] - a[1]).slice(0, 3);
      console.log(`  ${k.padEnd(15)} $${r(total).padStart(7)}/mo   ${top.map(([n, v]) => `${n} $${r(v)}`).join(", ")}`);
    }
  }
}
