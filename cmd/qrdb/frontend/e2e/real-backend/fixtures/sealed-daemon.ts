// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * Sealed-daemon fixture variants.
 *
 * Spawns ephemeral qrdbd processes configured with the seal barrier enabled
 * (passphrase or Shamir strategy). Each suite gets its own isolated data
 * directory and ephemeral ports so parallel test files cannot collide.
 *
 * Key design decisions:
 * - Seal config is YAML-only (no CLI flags exist for it), so this fixture
 *   writes a temporary YAML config file before spawning the daemon.
 * - A restart() helper allows specs to verify persistence across restarts.
 * - dataDir and admin cert paths are exposed so specs can inspect bootstrap
 *   artifacts directly without going through the API.
 * - The default daemon fixture (daemon.ts) is NOT modified to preserve the
 *   existing 59 specs that run with auth-disabled and no seal barrier.
 */

import { test as base, type APIRequestContext } from "@playwright/test";
import { spawn, type ChildProcess } from "child_process";
import {
  mkdtempSync,
  rmSync,
  mkdirSync,
  writeFileSync,
  promises as fsp,
} from "fs";
import { tmpdir } from "os";
import { join, dirname } from "path";
import { fileURLToPath } from "url";
import {
  findFreePort,
  waitForSealedWindow,
  supervise,
  waitForHealthExported,
  type Supervised,
} from "./daemon-helpers.ts";
import { newHolder } from "./officer-bootstrap.ts";

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

// ---------------------------------------------------------------------------
// Binary resolution (shared with daemon.ts)
// ---------------------------------------------------------------------------

function qrdbdBin(): string {
  return (
    process.env["QRDBD_BIN"] ??
    join(__dirname, "..", "..", "..", "..", "..", "..", "bin", "qrdbd")
  );
}

// ---------------------------------------------------------------------------
// Config generation
// ---------------------------------------------------------------------------

/** Options for a sealed-daemon variant. */
export interface SealedDaemonOptions {
  /** "passphrase" (default) or "shamir" */
  sealStrategy?: "passphrase" | "shamir";
  /** Minimum shares required to unseal. Only relevant when sealStrategy="shamir". */
  shamirThreshold?: number;
  /** Total number of Shamir shares to generate. Only relevant when sealStrategy="shamir". */
  shamirTotal?: number;
  /**
   * TLS client-auth mode passed as --tls-client-auth=<value>.
   * Defaults to "none" for the passphrase variant.
   * The shamir fixture sets this to "request" so that officers can present
   * their mTLS certificates during the claim flow. "request" asks the server
   * to request a client cert without CA-verifying it at the TLS handshake;
   * the handler's thumbprint binding (SHA-256 of the DER cert) is the actual
   * verification. Accepted values by qrdbd: none | request | require_and_verify.
   */
  tlsClientAuth?: "none" | "request" | "require_and_verify";
  /**
   * Enable per-request authentication (--auth-enabled=true).
   * When set, --tls-client-auth is OMITTED entirely so the auth-derived
   * default (VerifyClientCertIfGiven) applies: public endpoints stay
   * reachable without a client certificate while presented certs are
   * CA-verified at the TLS handshake. Officer certificates are signed by
   * the cluster CA (CeremonyCA = TLS bundle CA), so the share-claim mTLS
   * handshake passes CA verification and the handler's thumbprint binding
   * remains the per-officer authorization.
   */
  authEnabled?: boolean;
}

/**
 * Writes a minimal qrdbd YAML config file to configPath with the seal barrier
 * enabled. CLI flags for ports, data-dir, etc. override YAML when both are
 * present, so only the seal stanza needs to live in the file.
 *
 * This node's mount of the "default" volume pool, a directory under the data
 * directory, is always configured: per-tenant barriers allocate tenant stores
 * from the pool (RegisterBarrierTenant). The pool must also exist in the
 * replicated catalog, which createDefaultPool does once the daemon is up;
 * without it POST /v1/tenants/{id}/barrier/init/complete answers 404
 * "pool not found".
 */
function writeSealConfig(
  configPath: string,
  dataDir: string,
  opts: SealedDaemonOptions,
): void {
  const strategy = opts.sealStrategy ?? "passphrase";
  const threshold = opts.shamirThreshold ?? 2;
  const total = opts.shamirTotal ?? 3;

  const poolDir = join(dataDir, "pool", "p1");
  mkdirSync(poolDir, { recursive: true });

  // The codec section is required when using --config so that the codec
  // registry validation passes. Explicitly select "json", the default
  // storage codec, so the fixture does not depend on the config default.
  const lines = [
    "codec:",
    '  storage_codec: "json"',
    '  wire_codec: "json"',
    "seal:",
    "  enabled: true",
    `  strategy: "${strategy}"`,
  ];
  if (strategy === "shamir") {
    lines.push(`  shamir_threshold: ${threshold}`);
    lines.push(`  shamir_total: ${total}`);
  }
  lines.push(
    "storage:",
    "  volume_pools:",
    "    - name: default",
    `      path: "${poolDir}"`,
  );

  writeFileSync(configPath, lines.join("\n") + "\n", { mode: 0o600 });
}

// ---------------------------------------------------------------------------
// Spawn helpers
// ---------------------------------------------------------------------------

interface SpawnedDaemon {
  proc: ChildProcess;
  adminUrl: string;
  adminPort: number;
  raftPort: number;
  grpcPort: number;
  dataDir: string;
  configPath: string;
}

/** Supervision handle of every daemon spawnSealedDaemon started. */
const supervised = new WeakMap<ChildProcess, Supervised>();

async function spawnSealedDaemon(
  dataDir: string,
  configPath: string,
  opts: SealedDaemonOptions,
): Promise<SpawnedDaemon> {
  const [adminPort, raftPort, grpcPort] = await Promise.all([
    findFreePort(),
    findFreePort(),
    findFreePort(),
  ]);

  writeSealConfig(configPath, dataDir, opts);

  const args = [
    "start",
    "--config",
    configPath,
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
    // Auth posture: the default sealed fixtures disable auth so barrier
    // operations do not require credentials (the barrier itself still
    // encrypts data). The auth-enabled variant omits --tls-client-auth so
    // the auth-derived VerifyClientCertIfGiven default applies (an explicit
    // value would override it — see applyTLSClientAuth in cmd/qrdbd).
    ...(opts.authEnabled
      ? ["--auth-enabled=true"]
      : [
          "--auth-enabled=false",
          `--tls-client-auth=${opts.tlsClientAuth ?? "none"}`,
        ]),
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
  ];

  const proc = spawn(qrdbdBin(), args, {
    stdio: ["ignore", "pipe", "pipe"],
    env: { ...process.env, NO_COLOR: "1" },
  });

  const adminUrl = `https://127.0.0.1:${adminPort}`;

  // Drains stdout/stderr into a tail, records the exit, and reaps the
  // process if the worker exits without fixture teardown.
  const sup = supervise(proc);
  supervised.set(proc, sup);

  // A sealed daemon with an uninitialized barrier serves /v1/barrier/status
  // (sealed:true) while /health returns 503. Poll the sealed-window endpoint
  // rather than /health so that spawnSealedDaemon resolves as soon as the
  // daemon is ready for barrier operations (initialize / unseal).
  try {
    await waitForSealedWindow(adminUrl, undefined, sup.exitStatus);
  } catch (err) {
    const exit = sup.exitStatus() ?? "still running (stopped by fixture)";
    await sup.stop();
    throw new Error(
      `[sealed-daemon] sealed-window check failed.\nArgs: ${args.join(" ")}\nExit: ${exit}\nOutput tail:\n${sup.outputTail()}\nOriginal: ${err}`,
      { cause: err },
    );
  }

  return { proc, adminUrl, adminPort, raftPort, grpcPort, dataDir, configPath };
}

async function killDaemon(proc: ChildProcess): Promise<void> {
  // SIGTERM, SIGKILL after the grace period, and wait for the exit so the
  // next daemon (a restart or the next test's) never races this one.
  await supervised.get(proc)?.stop();
}

// ---------------------------------------------------------------------------
// First-boot ceremony
// ---------------------------------------------------------------------------

/**
 * The SO PIN every ceremony this fixture runs provisions. Once it is
 * provisioned, POST /v1/barrier/seal carries it in the body's so_pin
 * (docs/barrier-seal/api.md, "Seal carries the SO PIN").
 */
export const CEREMONY_SO_PIN = "so-pin-seal-e2e";

/** The user PIN every ceremony this fixture runs provisions. */
export const CEREMONY_USER_PIN = "user-pin-seal-e2e";

/**
 * The POST /v1/ceremony/initialize body that brings a passphrase system
 * barrier up under secret: the PINs, a generated bootstrap admin, and the
 * barrier passphrase (base64, a []byte on the wire). qrdbd refuses
 * POST /v1/barrier/initialize — its system barrier is brought up only by
 * `qrdb init`, which is this call (docs/barrier-seal/api.md,
 * docs/firstboot/api.md).
 */
export function ceremonyBody(secret: string): Record<string, unknown> {
  return {
    so_pin: CEREMONY_SO_PIN,
    user_pin: CEREMONY_USER_PIN,
    admin_generate: true,
    secret: Buffer.from(secret).toString("base64"),
  };
}

/**
 * ceremonyInitialize runs the first-boot ceremony on a sealed daemon with a
 * passphrase barrier, fails on any answer but 200, and waits until the
 * daemon reports healthy (the sealed-window listener is swapped for the full
 * server).
 */
export async function ceremonyInitialize(
  request: APIRequestContext,
  adminUrl: string,
  secret: string,
): Promise<void> {
  const resp = await request.post(`${adminUrl}/v1/ceremony/initialize`, {
    data: ceremonyBody(secret),
    headers: { "Content-Type": "application/json" },
  });
  if (resp.status() !== 200) {
    throw new Error(`ceremony initialize: ${resp.status()} ${await resp.text()}`);
  }
  await waitForHealthExported(adminUrl, 60_000);
}

/**
 * The POST /v1/volume-pools body that creates, in the replicated catalog,
 * the "default" pool every daemon of this fixture mounts.
 */
export const DEFAULT_POOL_BODY = { name: "default", provider: "dir" };

/** createDefaultPool creates the "default" pool in the catalog; fails on any answer but 201. */
export async function createDefaultPool(
  request: APIRequestContext,
  adminUrl: string,
): Promise<void> {
  const resp = await request.post(`${adminUrl}/v1/volume-pools`, { data: DEFAULT_POOL_BODY });
  if (resp.status() !== 201) {
    throw new Error(`create volume pool: ${resp.status()} ${await resp.text()}`);
  }
}

/**
 * The first-admin fields of a POST /v1/tenants body: tenant onboarding
 * enrols the tenant's first admin, so the request names one with a CSR
 * from a fresh key.
 */
export function tenantAdminFields(tenantId: string): { admin_username: string; admin_csr_pem: string } {
  const username = `${tenantId}-admin`;
  return { admin_username: username, admin_csr_pem: newHolder(username).csrPem };
}

// ---------------------------------------------------------------------------
// Public fixture types
// ---------------------------------------------------------------------------

/** Extended daemon info exposed to sealed-daemon specs. */
export interface SealedDaemonInfo {
  /** Full admin base URL, e.g. https://127.0.0.1:54321 */
  adminUrl: string;
  /** Ephemeral admin port */
  adminPort: number;
  /** Ephemeral Raft / listen port */
  raftPort: number;
  /** Ephemeral gRPC port */
  grpcPort: number;
  /** Temporary data directory (cleaned up after all tests) */
  dataDir: string;
  /** Path to admin-cert.pem (populated only when auth-enabled=true) */
  adminCertPath: string;
  /** Path to admin-key.pem (populated only when auth-enabled=true) */
  adminKeyPath: string;
  /**
   * Restart the daemon with the same data directory and YAML config.
   * Blocks until the health endpoint is ready again. Returns the new
   * admin URL (port may differ if the old port was reused).
   */
  restart(): Promise<void>;
}

export type SealedDaemonFixtures = {
  sealedDaemon: SealedDaemonInfo;
  shamirDaemon: SealedDaemonInfo;
  authShamirDaemon: SealedDaemonInfo;
};

// ---------------------------------------------------------------------------
// Internal state per fixture instance
// ---------------------------------------------------------------------------

/** Build a SealedDaemonInfo wrapper around a SpawnedDaemon. */
function makeSealedInfo(
  spawned: SpawnedDaemon,
  opts: SealedDaemonOptions,
  onRestarted: (s: SpawnedDaemon) => void,
): SealedDaemonInfo {
  let current = spawned;

  const info: SealedDaemonInfo = {
    get adminUrl() {
      return current.adminUrl;
    },
    get adminPort() {
      return current.adminPort;
    },
    get raftPort() {
      return current.raftPort;
    },
    get grpcPort() {
      return current.grpcPort;
    },
    get dataDir() {
      return current.dataDir;
    },
    adminCertPath: join(spawned.dataDir, "admin-cert.pem"),
    adminKeyPath: join(spawned.dataDir, "admin-key.pem"),
    restart: async () => {
      await killDaemon(current.proc);
      const next = await spawnSealedDaemon(
        current.dataDir,
        current.configPath,
        opts,
      );
      current = next;
      onRestarted(next);
    },
  };

  return info;
}

// ---------------------------------------------------------------------------
// Extended test with sealed daemon fixtures
// ---------------------------------------------------------------------------

export const test = base.extend<SealedDaemonFixtures>({
  /**
   * sealedDaemon: passphrase barrier, fresh per-test data dir.
   * The barrier is enabled but not yet initialized — tests run the first-boot
   * ceremony themselves (ceremonyInitialize) so they control the secret.
   */
  sealedDaemon: async ({}, use) => {
    const dataDir = mkdtempSync(join(tmpdir(), "qrdb-seal-e2e-"));
    const configPath = join(dataDir, "seal-config.yaml");
    mkdirSync(dataDir, { recursive: true });

    let spawned = await spawnSealedDaemon(dataDir, configPath, {
      sealStrategy: "passphrase",
    });
    const info = makeSealedInfo(
      spawned,
      { sealStrategy: "passphrase" },
      (next) => {
        spawned = next;
      },
    );

    await use(info);

    await killDaemon(spawned.proc);
    try {
      rmSync(dataDir, { recursive: true, force: true });
    } catch {
      // best effort
    }
  },

  /**
   * shamirDaemon: Shamir 3-of-5 barrier, fresh per-test data dir.
   */
  shamirDaemon: async ({}, use) => {
    const dataDir = mkdtempSync(join(tmpdir(), "qrdb-shamir-e2e-"));
    const configPath = join(dataDir, "seal-config.yaml");
    mkdirSync(dataDir, { recursive: true });

    const opts: SealedDaemonOptions = {
      sealStrategy: "shamir",
      shamirThreshold: 3,
      shamirTotal: 5,
      // "request" causes the TLS server to ask for a client certificate
      // without CA-verifying it at the handshake. The officer claim handlers
      // perform the actual verification via SHA-256 thumbprint matching
      // against the registered officer's PersistentOfficer.CertThumbprint.
      // This is required for the share-claim flow (INV-4, INV-12).
      tlsClientAuth: "request",
    };

    let spawned = await spawnSealedDaemon(dataDir, configPath, opts);
    const info = makeSealedInfo(spawned, opts, (next) => {
      spawned = next;
    });

    await use(info);

    await killDaemon(spawned.proc);
    try {
      rmSync(dataDir, { recursive: true, force: true });
    } catch {
      // best effort
    }
  },

  /**
   * authShamirDaemon: Shamir 3-of-5 barrier with --auth-enabled=true.
   *
   * The auth-derived TLS posture (VerifyClientCertIfGiven) applies because
   * --tls-client-auth is omitted. This is the fixture that e2e-exercises
   * the identity-gated officer claim authorization (permission.IdentityGated):
   * the full post-unseal server runs the real auth middleware, so officer
   * claims must succeed with only the enrolled mTLS identity while
   * RBAC-gated routes reject anonymous callers.
   */
  authShamirDaemon: async ({}, use) => {
    const dataDir = mkdtempSync(join(tmpdir(), "qrdb-authshamir-e2e-"));
    const configPath = join(dataDir, "seal-config.yaml");
    mkdirSync(dataDir, { recursive: true });

    const opts: SealedDaemonOptions = {
      sealStrategy: "shamir",
      shamirThreshold: 3,
      shamirTotal: 5,
      authEnabled: true,
    };

    let spawned = await spawnSealedDaemon(dataDir, configPath, opts);
    const info = makeSealedInfo(spawned, opts, (next) => {
      spawned = next;
    });

    await use(info);

    await killDaemon(spawned.proc);
    try {
      rmSync(dataDir, { recursive: true, force: true });
    } catch {
      // best effort
    }
  },
});

export { expect } from "@playwright/test";

// Re-export file system helpers for specs that read bootstrap artifacts.
export { fsp };
