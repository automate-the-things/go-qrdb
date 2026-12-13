// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * Real-backend daemon fixture.
 *
 * Spawns a real qrdbd binary in a temporary directory, waits for the
 * health endpoint to become ready, then exposes the admin URL to specs.
 * The daemon is torn down and the temporary directory is removed after
 * the test suite completes.
 *
 * Critically this fixture NEVER touches ports 63002 or 63402 which may
 * be used by live sessions or other test runs.
 */

import { test as base } from "@playwright/test";
import { execFileSync, spawn, type ChildProcess } from "child_process";
import { generateKeyPairSync } from "crypto";
import { mkdtempSync, rmSync, writeFileSync } from "fs";
import { tmpdir } from "os";
import { join, dirname } from "path";
import { fileURLToPath } from "url";
import * as net from "net";
import { supervise, waitForHealthExported, waitForSealedWindow, type Supervised } from "./daemon-helpers.ts";
import { startEmbeddingStub, type EmbeddingStub } from "./embedding-stub.ts";

// ES module equivalent of __dirname
const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

// ---------------------------------------------------------------------------
// Port utilities
// ---------------------------------------------------------------------------

/**
 * Finds a free TCP port on 127.0.0.1 by binding to port 0 and reading
 * the OS-assigned port back. Returns the port number.
 */
export function findFreePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.listen(0, "127.0.0.1", () => {
      const addr = srv.address() as net.AddressInfo;
      srv.close((err) => {
        if (err) {
          reject(err);
        } else {
          resolve(addr.port);
        }
      });
    });
    srv.on("error", reject);
  });
}

// ---------------------------------------------------------------------------
// Health polling
// ---------------------------------------------------------------------------

/**
 * Polls GET <adminUrl>/health (ignoring TLS errors) until the server returns
 * status 200 or the timeout expires. Throws if the daemon does not become
 * ready within the timeout.
 *
 * Uses the `https` Node module directly with `rejectUnauthorized: false` so
 * self-signed certificates are accepted without relying on fetch dispatcher
 * options that vary across Node versions.
 */
async function waitForHealth(
  adminUrl: string,
  timeoutMs = 15_000,
  stopped: () => string | null = () => null,
): Promise<void> {
  const https = await import("https");
  const deadline = Date.now() + timeoutMs;
  let lastErr: unknown;

  while (Date.now() < deadline) {
    // A daemon that has already exited will never answer: fail at once
    // instead of polling a dead port for the rest of the timeout.
    const why = stopped();
    if (why !== null) {
      throw new Error(`Daemon at ${adminUrl} exited before becoming ready (${why})`);
    }
    await new Promise<void>((resolve, reject) => {
      const req = https.default.get(
        `${adminUrl}/health`,
        { rejectUnauthorized: false },
        (res) => {
          res.resume(); // drain response
          if (res.statusCode === 200) {
            resolve();
          } else {
            reject(new Error(`HTTP ${res.statusCode ?? "unknown"}`));
          }
        },
      );
      req.on("error", reject);
      req.setTimeout(1000, () => {
        req.destroy();
        reject(new Error("request timeout"));
      });
    }).then(
      () => {
        // health returned 200 — break out of polling
        lastErr = null;
      },
      (err) => {
        lastErr = err;
      },
    );

    if (lastErr === null) {
      return;
    }

    await new Promise((r) => setTimeout(r, 200));
  }

  throw new Error(
    `Daemon at ${adminUrl} did not become ready within ${timeoutMs}ms. Last error: ${lastErr}`,
  );
}

// ---------------------------------------------------------------------------
// Daemon fixture state
// ---------------------------------------------------------------------------

/** Information about the running test daemon. */
export interface DaemonInfo {
  /** Full admin base URL, e.g. https://127.0.0.1:54321 */
  adminUrl: string;
  /** Ephemeral admin port */
  adminPort: number;
  /** Ephemeral Raft / listen port */
  raftPort: number;
  /** Ephemeral gRPC port */
  grpcPort: number;
  /** Temporary data directory (cleaned up in afterAll) */
  dataDir: string;
}

// ---------------------------------------------------------------------------
// Daemon fixture definition
// ---------------------------------------------------------------------------

export type DaemonFixtures = {
  /** Live daemon info exposed to each test in the real-backend suite. */
  daemon: DaemonInfo;
  /**
   * Live daemon info for a SECOND, raft.sm_type: mvcc daemon, exposed only
   * to specs that request it (e.g. kv-restore-mvcc-real.spec.ts). Spawned
   * lazily, independently of `daemon`, and cached per worker exactly like
   * `daemon` -- see ensureMvccDaemon.
   */
  mvccDaemon: DaemonInfo;
  /**
   * Live daemon info for a daemon with RAG wired: its one embedding provider
   * is the loopback stub in embedding-stub.ts. Exposed only to specs that
   * request it (sdk-wire-rag-real.spec.ts), spawned lazily and cached per
   * worker like `mvccDaemon` -- see ensureRagDaemon.
   */
  ragDaemon: DaemonInfo;
  /**
   * Live daemon info for a daemon that onboards tenants: seal subsystem on
   * with the "none" strategy (no encryption), auth off, first-boot ceremony
   * run, so it has the cluster CA that enrolls a tenant's first admin. The
   * default `daemon` has the seal subsystem off and answers every
   * POST /v1/tenants with 501 (go-qrdb#2108). It has no volume pool, so it
   * refuses barrier isolation with 422. Spawned lazily and cached per worker
   * like `mvccDaemon` -- see ensureOnboardingDaemon.
   */
  onboardingDaemon: DaemonInfo;
};

/**
 * qrdbdBin is resolved relative to the repository root. CI sets the env var
 * QRDBD_BIN to override. Falls back to the pre-built binary at bin/qrdbd.
 */
function qrdbdBin(): string {
  return (
    process.env["QRDBD_BIN"] ??
    join(__dirname, "..", "..", "..", "..", "..", "..", "bin", "qrdbd")
  );
}

/**
 * spawnDaemon starts a real qrdbd binary with the fixture's standard base
 * flags (ephemeral ports, no auth, plaintext data dir) plus any extraArgs,
 * and blocks until its health endpoint responds. Shared by ensureDaemon
 * (the default, no-"--sm" daemon every OTHER real-backend spec uses) and
 * ensureMvccDaemon (adds "--sm mvcc"), so the two only ever differ in the
 * one flag that matters for this feature.
 */
export async function spawnDaemon(
  extraArgs: string[] = [],
  ready: Readiness = waitForHealth,
): Promise<RunningDaemon> {
  let lastErr: unknown;
  for (let attempt = 1; attempt <= SPAWN_ATTEMPTS; attempt++) {
    try {
      return await spawnDaemonOnce(extraArgs, ready);
    } catch (err) {
      lastErr = err;
      // Only a daemon that exited early (e.g. a port taken between
      // findFreePort and bind) is worth another try with fresh ports and
      // a fresh data dir; a daemon that stayed up but never answered is
      // a real failure.
      if (!(err instanceof DaemonStartError) || !err.exitedEarly) break;
    }
  }
  throw lastErr;
}

/**
 * Readiness waits for a spawned daemon: waitForHealth for a daemon that boots
 * straight to serving, waitForSealedWindow for one whose barrier still needs
 * an initialize call. `stopped` reports the exit of a daemon that died.
 */
type Readiness = (adminUrl: string, timeoutMs: number, stopped: () => string | null) => Promise<void>;

/** Spawn attempts, each with fresh ports and a fresh data dir. */
const SPAWN_ATTEMPTS = 3;

/** A daemon process this worker started, with its supervision handle. */
export interface RunningDaemon extends Supervised {
  info: DaemonInfo;
}

/** Error from spawnDaemonOnce; exitedEarly marks a daemon that died before ready. */
class DaemonStartError extends Error {
  constructor(
    message: string,
    readonly exitedEarly: boolean,
    options?: ErrorOptions,
  ) {
    super(message, options);
  }
}

/** stopDaemon stops a daemon (waiting for its exit) and removes its data dir. */
export async function stopDaemon(d: RunningDaemon): Promise<void> {
  await d.stop();
  rmSync(d.info.dataDir, { recursive: true, force: true });
}

/**
 * spawnDaemonOnce starts one daemon on fresh ports with a fresh data dir
 * and waits for its health endpoint. On failure the daemon is stopped, its
 * data dir removed, and the error carries the args, the exit status and the
 * daemon's output tail.
 */
async function spawnDaemonOnce(extraArgs: string[], ready: Readiness): Promise<RunningDaemon> {
  const [adminPort, raftPort, grpcPort] = await Promise.all([
    findFreePort(),
    findFreePort(),
    findFreePort(),
  ]);

  const dataDir = mkdtempSync(join(tmpdir(), "qrdb-e2e-"));

  const args = [
    "start",
    "--data-dir",
    dataDir,
    "--listen",
    `127.0.0.1:${raftPort}`,
    "--raft-address",
    `127.0.0.1:${raftPort}`,
    "--admin-port",
    String(adminPort),
    "--grpc-port",
    String(grpcPort),
    "--auth-enabled=false",
    "--tls-client-auth=none",
    "--discovery",
    "static",
    "--peers",
    `1=127.0.0.1:${raftPort}`,
    "--replica-id",
    "1",
    "--log-level",
    "warn",
    "--enable-grpc=false",
    "--enable-unix=false",
    "--enable-quic=false",
    "--enable-mcp=false",
    ...extraArgs,
  ];

  const proc = spawn(qrdbdBin(), args, {
    stdio: ["ignore", "pipe", "pipe"],
    env: {
      ...process.env,
      // Suppress color codes in log output.
      NO_COLOR: "1",
    },
  });
  const sup = supervise(proc);

  const adminUrl = `https://127.0.0.1:${adminPort}`;
  const info: DaemonInfo = { adminUrl, adminPort, raftPort, grpcPort, dataDir };
  const running: RunningDaemon = { ...sup, info };

  try {
    await ready(adminUrl, 15_000, sup.exitStatus);
  } catch (err) {
    const exitStatus = sup.exitStatus();
    const exitedEarly = exitStatus !== null;
    await stopDaemon(running);
    throw new DaemonStartError(
      `[daemon fixture] daemon health check failed.\nArgs: ${args.join(" ")}\n` +
        `Exit: ${exitStatus ?? "still running (stopped by fixture)"}\n` +
        `Output tail:\n${sup.outputTail()}\nOriginal: ${err}`,
      exitedEarly,
      { cause: err },
    );
  }

  return running;
}

// Shared daemon state across all tests in the worker (spawned once per worker).
let sharedDaemon: RunningDaemon | null = null;

/**
 * watchShared clears the shared slot (and removes the data dir) when a
 * shared daemon dies on its own, so the next test starts a new one.
 */
function watchShared(shared: RunningDaemon, label: string, clear: (d: RunningDaemon) => void): void {
  shared.proc.once("exit", (code, signal) => {
    if (code !== 0 && signal !== "SIGTERM" && signal !== "SIGKILL") {
      console.warn(
        `[daemon fixture] ${label} exited unexpectedly: code=${code} signal=${signal}\n${shared.outputTail()}`,
      );
    }
    clear(shared);
  });
}

/**
 * ensureDaemon starts the default (no "--sm" flag, i.e. raft.sm_type:
 * pebble) daemon if it is not already running. Uses a module-level
 * singleton so we only spawn once per Playwright worker.
 */
async function ensureDaemon(): Promise<DaemonInfo> {
  if (sharedDaemon !== null) {
    return sharedDaemon.info;
  }
  const shared = await spawnDaemon();
  watchShared(shared, "daemon", (d) => {
    if (sharedDaemon === d) sharedDaemon = null;
  });
  sharedDaemon = shared;
  return shared.info;
}

// Shared raft.sm_type: mvcc daemon state, independent of sharedDaemon.
let sharedMvccDaemon: RunningDaemon | null = null;

/**
 * ensureMvccDaemon starts a raft.sm_type: mvcc daemon (identical to
 * ensureDaemon's, plus "--sm mvcc") if one is not already running for this
 * worker. Used only by specs that need a real, MVCC-backed daemon -- e.g.
 * kv-restore-mvcc-real.spec.ts, which drives an actual end-to-end restore.
 */
async function ensureMvccDaemon(): Promise<DaemonInfo> {
  if (sharedMvccDaemon !== null) {
    return sharedMvccDaemon.info;
  }
  const shared = await spawnDaemon(["--sm", "mvcc"]);
  watchShared(shared, "mvcc daemon", (d) => {
    if (sharedMvccDaemon === d) sharedMvccDaemon = null;
  });
  sharedMvccDaemon = shared;
  return shared.info;
}

/**
 * Stops the shared daemon, waiting for it to exit, and removes its
 * temporary data directory. Called by the worker teardown below.
 */
export async function shutdownDaemon(): Promise<void> {
  if (sharedDaemon === null) return;
  const d = sharedDaemon;
  sharedDaemon = null;
  await stopDaemon(d);
}

/**
 * Stops the shared mvcc daemon, waiting for it to exit, and removes its
 * temporary data directory. Called by the worker teardown below.
 */
export async function shutdownMvccDaemon(): Promise<void> {
  if (sharedMvccDaemon === null) return;
  const d = sharedMvccDaemon;
  sharedMvccDaemon = null;
  await stopDaemon(d);
}

/** The worker's RAG daemon, the embedding stub it embeds with, and its config dir. */
interface SharedRagDaemon {
  daemon: RunningDaemon;
  stub: EmbeddingStub;
  configDir: string;
}

let sharedRagDaemon: SharedRagDaemon | null = null;

/**
 * ensureRagDaemon spawns (once per worker) a daemon whose config file gives it
 * one embedding provider, the loopback stub. RAG is wired only when
 * embedding.providers is non-empty and the daemon has a vector service
 * (pkg/server/lifecycle/embedding_rag.go, buildEmbeddingAndRAG), so the
 * daemon binary must be built with qrdb_vector, as `make test-e2e-real` does.
 */
async function ensureRagDaemon(): Promise<DaemonInfo> {
  if (sharedRagDaemon !== null) {
    return sharedRagDaemon.daemon.info;
  }
  const stub = await startEmbeddingStub();
  const configDir = mkdtempSync(join(tmpdir(), "qrdb-e2e-rag-config-"));
  const configPath = join(configDir, "rag.yaml");
  writeFileSync(
    configPath,
    [
      "embedding:",
      "  default_provider: stub",
      "  providers:",
      "    - name: stub",
      `      base_url: ${stub.baseUrl}`,
      "      model: stub-embedding",
      "      timeout: 10s",
      "      max_retries: 1",
      // A config file starts from DefaultConfig (auth and seal on), and the
      // file is validated before the --auth-enabled=false flag applies. These
      // two blocks give the same seal-less boot the flag-only daemons get.
      "auth:",
      "  enabled: false",
      "seal:",
      "  enabled: false",
      "",
    ].join("\n"),
  );
  let daemon: RunningDaemon;
  try {
    // With seal off the daemon runs the Noise bootstrap server, whose port
    // defaults to the fixed 63006; a per-daemon free port keeps parallel
    // workers from colliding on it.
    const noisePort = await findFreePort();
    daemon = await spawnDaemon(["--config", configPath, "--bootstrap-noise-port", String(noisePort)]);
  } catch (err) {
    await stub.close();
    rmSync(configDir, { recursive: true, force: true });
    throw err;
  }
  const shared: SharedRagDaemon = { daemon, stub, configDir };
  watchShared(daemon, "rag daemon", (d) => {
    if (sharedRagDaemon?.daemon === d) sharedRagDaemon = null;
    void stub.close();
    rmSync(configDir, { recursive: true, force: true });
  });
  sharedRagDaemon = shared;
  return daemon.info;
}

/** Stops the worker's RAG daemon (waiting for exit) and its embedding stub. */
export async function shutdownRagDaemon(): Promise<void> {
  if (sharedRagDaemon === null) return;
  const s = sharedRagDaemon;
  sharedRagDaemon = null;
  await stopDaemon(s.daemon);
  await s.stub.close();
  rmSync(s.configDir, { recursive: true, force: true });
}

/** The worker's onboarding daemon and its config dir. */
interface SharedOnboardingDaemon {
  daemon: RunningDaemon;
  configDir: string;
}

let sharedOnboardingDaemon: SharedOnboardingDaemon | null = null;

/** POSTs a JSON body to url, accepting the daemon's self-signed certificate. */
async function postJSON(url: string, body: unknown): Promise<{ status: number; text: string }> {
  const https = await import("https");
  const payload = JSON.stringify(body);
  return await new Promise((resolve, reject) => {
    const req = https.default.request(
      url,
      { method: "POST", rejectUnauthorized: false, headers: { "Content-Type": "application/json" } },
      (res) => {
        const chunks: Buffer[] = [];
        res.on("data", (c: Buffer) => chunks.push(c));
        res.on("end", () => resolve({ status: res.statusCode ?? 0, text: Buffer.concat(chunks).toString() }));
      },
    );
    req.on("error", reject);
    req.end(payload);
  });
}

/**
 * ensureOnboardingDaemon spawns (once per worker) a daemon that onboards
 * tenants. POST /v1/tenants needs tenant onboarding, which needs the cluster
 * CA, which needs the seal subsystem: the seal-off `daemon` answers 501
 * (pkg/api/rest/handlers_tenants.go). This daemon runs the seal subsystem
 * with the "none" strategy (a committed, unencrypted barrier) and auth off,
 * then runs the first-boot ceremony (what `qrdb init` does; the generated
 * system admin credential is discarded, auth being off), as the DOM tier's
 * auth-off daemons do.
 */
async function ensureOnboardingDaemon(): Promise<DaemonInfo> {
  if (sharedOnboardingDaemon !== null) {
    return sharedOnboardingDaemon.daemon.info;
  }
  const configDir = mkdtempSync(join(tmpdir(), "qrdb-e2e-onboarding-config-"));
  const configPath = join(configDir, "onboarding.yaml");
  writeFileSync(
    configPath,
    ["auth:", "  enabled: false", "seal:", "  enabled: true", '  strategy: "none"', ""].join("\n"),
    { mode: 0o600 },
  );
  let daemon: RunningDaemon;
  try {
    const noisePort = await findFreePort();
    daemon = await spawnDaemon(
      ["--config", configPath, "--bootstrap-noise-port", String(noisePort)],
      waitForSealedWindow,
    );
  } catch (err) {
    rmSync(configDir, { recursive: true, force: true });
    throw err;
  }
  try {
    const init = await postJSON(`${daemon.info.adminUrl}/v1/ceremony/initialize`, {
      so_pin: "so-pin-real-e2e",
      user_pin: "user-pin-real-e2e",
      admin_generate: true,
    });
    if (init.status >= 300) {
      throw new Error(`ceremony initialize returned ${init.status}: ${init.text.slice(0, 300)}`);
    }
    await waitForHealthExported(daemon.info.adminUrl, 30_000, daemon.exitStatus);
  } catch (err) {
    const tail = daemon.outputTail();
    await stopDaemon(daemon);
    rmSync(configDir, { recursive: true, force: true });
    throw new Error(`[daemon fixture] onboarding daemon setup failed: ${err}\nOutput tail:\n${tail}`, { cause: err });
  }
  const shared: SharedOnboardingDaemon = { daemon, configDir };
  watchShared(daemon, "onboarding daemon", (d) => {
    if (sharedOnboardingDaemon?.daemon === d) sharedOnboardingDaemon = null;
    rmSync(configDir, { recursive: true, force: true });
  });
  sharedOnboardingDaemon = shared;
  return daemon.info;
}

/** Stops the worker's onboarding daemon (waiting for exit) and removes its config dir. */
export async function shutdownOnboardingDaemon(): Promise<void> {
  if (sharedOnboardingDaemon === null) return;
  const s = sharedOnboardingDaemon;
  sharedOnboardingDaemon = null;
  await stopDaemon(s.daemon);
  rmSync(s.configDir, { recursive: true, force: true });
}

/** A tenant's first admin as POST /v1/tenants names it. */
export interface FirstAdmin {
  admin_username: string;
  admin_csr_pem: string;
}

/**
 * firstAdmin returns the first-admin fields of a tenant create: the username
 * and a PKCS#10 CSR (CN=username) over a fresh P-256 key, which the
 * onboarding daemon's cluster CA signs. A create that names no first admin
 * is refused with 400 (docs/multi-tenancy/api.md, row tenant-first-admin).
 */
export function firstAdmin(username: string): FirstAdmin {
  const { privateKey } = generateKeyPairSync("ec", { namedCurve: "prime256v1" });
  const dir = mkdtempSync(join(tmpdir(), "qrdb-e2e-csr-"));
  try {
    const keyPath = join(dir, "key.pem");
    writeFileSync(keyPath, privateKey.export({ type: "pkcs8", format: "pem" }).toString(), { mode: 0o600 });
    const csr = execFileSync("openssl", ["req", "-new", "-sha256", "-key", keyPath, "-subj", `/CN=${username}`]);
    return { admin_username: username, admin_csr_pem: csr.toString() };
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

// ---------------------------------------------------------------------------
// Extended test with daemon fixture
// ---------------------------------------------------------------------------

type DaemonWorkerFixtures = {
  /**
   * Worker-scoped teardown: Playwright replaces the worker after a failed
   * test, and this stops the old worker's daemons (waiting for exit) before
   * the replacement worker starts its own.
   */
  daemonReaper: void;
};

export const test = base.extend<DaemonFixtures, DaemonWorkerFixtures>({
  daemonReaper: [
    async ({}, use) => {
      await use();
      await Promise.all([shutdownDaemon(), shutdownMvccDaemon(), shutdownRagDaemon(), shutdownOnboardingDaemon()]);
    },
    { scope: "worker", auto: true },
  ],
  daemon: async ({}, use) => {
    const info = await ensureDaemon();
    await use(info);
  },
  mvccDaemon: async ({}, use) => {
    const info = await ensureMvccDaemon();
    await use(info);
  },
  ragDaemon: async ({}, use) => {
    const info = await ensureRagDaemon();
    await use(info);
  },
  onboardingDaemon: async ({}, use) => {
    const info = await ensureOnboardingDaemon();
    await use(info);
  },
});

export { expect } from "@playwright/test";
