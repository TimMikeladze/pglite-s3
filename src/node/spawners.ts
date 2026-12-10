import type { HostRef, Spawner } from "./router";

/**
 * Starts each tenant's host as a local process (`bun src/node/main.ts host`). For tests and
 * single-machine deployments; on AWS, MicrovmSpawner does the same with one MicroVM per tenant.
 */
export class LocalProcessSpawner implements Spawner {
  private procs = new Map<string, ReturnType<typeof Bun.spawn>>();
  constructor(
    private readonly o: { entry: string; env: Record<string, string | undefined>; maxAgeMs?: number },
  ) {}

  get maxAgeMs() {
    return this.o.maxAgeMs;
  }

  async spawn(tenant: string): Promise<HostRef> {
    const proc = Bun.spawn([process.execPath, this.o.entry, "host"], {
      env: { ...process.env, ...this.o.env, PORT: "0", PGLITE_HOST_TENANT: tenant } as Record<string, string>,
      stdout: "pipe",
      stderr: "inherit",
    });
    const reader = proc.stdout.getReader();
    let buf = "";
    const deadline = Date.now() + 60_000;
    while (Date.now() < deadline) {
      const { value, done } = await reader.read();
      if (done) throw new Error(`host for ${tenant} exited before listening`);
      buf += new TextDecoder().decode(value);
      const m = /LISTENING (\d+)/.exec(buf);
      if (m) {
        // Keep draining stdout so the child never blocks on a full pipe.
        void (async () => {
          while (!(await reader.read()).done);
        })().catch(() => {});
        const id = `pid-${proc.pid}`;
        this.procs.set(id, proc);
        return { id, endpoint: `http://127.0.0.1:${m[1]}`, startedAt: Date.now() };
      }
    }
    proc.kill();
    throw new Error(`host for ${tenant} did not start`);
  }

  async stop(ref: HostRef) {
    this.procs.get(ref.id)?.kill();
    this.procs.delete(ref.id);
  }

  /** For tests: kill -9 a host, as if its machine died. */
  crash(ref: HostRef) {
    this.procs.get(ref.id)?.kill(9);
  }

  stopAll() {
    for (const p of this.procs.values()) p.kill();
    this.procs.clear();
  }
}

/**
 * One Lambda MicroVM per tenant. The image runs `main.ts host` on port 8080; the tenant id goes in
 * the run-hook payload, and the host recovers that tenant in its /run hook before taking traffic.
 * Idle VMs suspend (no compute charges) and resume on the next request. VMs live at most 8 hours,
 * so the router replaces them before that.
 */
export class MicrovmSpawner implements Spawner {
  private tokens = new Map<string, { value: string; until: number }>();
  private clientP: Promise<any> | null = null;

  constructor(
    private readonly o: {
      imageIdentifier: string;
      imageVersion?: string;
      executionRoleArn?: string;
      region?: string;
      /** Suspend after this long without traffic. Default 300s. */
      idleSeconds?: number;
      /** Terminate after this long suspended. Default 7200s. */
      suspendedSeconds?: number;
      ingressNetworkConnectors?: string[];
      egressNetworkConnectors?: string[];
    },
  ) {}

  /** Replace hosts well before the 8-hour limit. */
  readonly maxAgeMs = 7 * 3600 * 1000;

  private client() {
    this.clientP ??= import("@aws-sdk/client-lambda-microvms").then((m) => ({ m, c: new m.LambdaMicrovmsClient({ region: this.o.region }) }));
    return this.clientP;
  }

  async spawn(tenant: string): Promise<HostRef> {
    const { m, c } = await this.client();
    const r = await c.send(
      new m.RunMicrovmCommand({
        imageIdentifier: this.o.imageIdentifier,
        imageVersion: this.o.imageVersion,
        executionRoleArn: this.o.executionRoleArn,
        idlePolicy: {
          autoResumeEnabled: true,
          maxIdleDurationSeconds: this.o.idleSeconds ?? 300,
          suspendedDurationSeconds: this.o.suspendedSeconds ?? 7200,
        },
        maximumDurationInSeconds: 28_800,
        runHookPayload: JSON.stringify({ tenant }),
        ingressNetworkConnectors: this.o.ingressNetworkConnectors,
        egressNetworkConnectors: this.o.egressNetworkConnectors,
      }),
    );
    const id = r.microvmId!;
    let endpoint = r.endpoint!;
    // Wait for RUNNING: the VM takes traffic once its /run hook (tenant recovery) returned.
    for (let i = 0; ; i++) {
      if (i >= 600) {
        await c.send(new m.TerminateMicrovmCommand({ microvmIdentifier: id })).catch(() => {});
        throw new Error(`MicroVM ${id} for ${tenant} did not start within 5 minutes`);
      }
      const g = await c.send(new m.GetMicrovmCommand({ microvmIdentifier: id }));
      endpoint = g.endpoint ?? endpoint;
      if (g.state === "RUNNING") break;
      if (g.state === "TERMINATED" || g.state === "TERMINATING") throw new Error(`MicroVM ${id} for ${tenant} failed: ${g.stateReason ?? g.state}`);
      await new Promise((res) => setTimeout(res, 500));
    }
    return { id, endpoint: /^https?:\/\//.test(endpoint) ? endpoint : `https://${endpoint}`, startedAt: Date.now() };
  }

  async headers(ref: HostRef) {
    const cached = this.tokens.get(ref.id);
    if (cached && cached.until > Date.now() + 60_000) return { "X-aws-proxy-auth": cached.value };
    const { m, c } = await this.client();
    const r = await c.send(new m.CreateMicrovmAuthTokenCommand({ microvmIdentifier: ref.id, expirationInMinutes: 60, allowedPorts: [{ port: 8080 }] }));
    const value = r.authToken!["X-aws-proxy-auth"];
    this.tokens.set(ref.id, { value, until: Date.now() + 60 * 60_000 });
    return { "X-aws-proxy-auth": value };
  }

  async stop(ref: HostRef) {
    const { m, c } = await this.client();
    this.tokens.delete(ref.id);
    await c.send(new m.TerminateMicrovmCommand({ microvmIdentifier: ref.id })).catch(() => {});
  }
}
