// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * officer-bootstrap.ts
 *
 * Shared helpers for share-holder flows against a real qrdbd.
 *
 * Holders (Security Officers and key custodians) are ENROLLED over REST, the
 * way the web UI enrols them. Everything that needs a holder's private key —
 * claiming the sealed envelope and submitting a share to a quorum round — is
 * done with the qrdb CLI, the canonical holder tool, exactly as a holder
 * does it. The envelope is HPKE-sealed and a submission carries a factor
 * proof, so re-implementing either here would mean doing holder cryptography
 * in test code; the CLI keeps it in Go.
 *
 * Binaries: the daemon is QRDBD_BIN (default <repo>/bin/qrdbd); the client
 * CLI is QRDB_BIN (default <repo>/bin/qrdb), a headless build of ./cmd/qrdb.
 */

import type { APIRequest, APIRequestContext } from "playwright-core";
import { execFileSync, spawnSync } from "child_process";
import { mkdtempSync, writeFileSync, readFileSync, rmSync } from "fs";
import { tmpdir } from "os";
import { join, dirname } from "path";
import { fileURLToPath } from "url";
import { generateKeyPairSync } from "crypto";
import { waitForHealthExported } from "./daemon-helpers.ts";

const __dirname = dirname(fileURLToPath(import.meta.url));

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

/** A holder's role. */
export type HolderRole = "so" | "custodian";

/** Where a holder belongs: a system-barrier domain, a tenant barrier or a database barrier. */
export interface HolderScope {
  domain?: "unseal" | "recovery";
  tenantId?: string;
  database?: string;
}

/** A holder's key material and files on disk. */
export interface Holder {
  username: string;
  role: HolderRole;
  /** PKCS#8 PEM private key of the holder's certificate. */
  keyPath: string;
  csrPem: string;
  /** The CA-issued certificate, written once the holder is enrolled. */
  certPath: string;
  /** Where the claimed envelope is written. */
  envelopePath: string;
}

/** The daemon a holder talks to. */
export interface HolderDaemon {
  adminUrl: string;
  dataDir: string;
}

/** A quorum outcome, as the CLI prints it with --output json. */
export interface QuorumOutcome {
  domain: string;
  op: string;
  required: number;
  submitted: number;
  complete: boolean;
  root_token?: string;
  threshold?: number;
  total_shares?: number;
  share_count?: number;
}

/** The result of a CLI run. */
export interface CliResult {
  status: number;
  stdout: string;
  stderr: string;
}

// ---------------------------------------------------------------------------
// Keys and CSRs
// ---------------------------------------------------------------------------

/**
 * newHolder generates an EC P-256 key and a CSR for username in a private
 * temporary directory. openssl builds the CSR because Node's crypto has no
 * CSR builder.
 */
export function newHolder(username: string, role: HolderRole = "so"): Holder {
  const { privateKey } = generateKeyPairSync("ec", {
    namedCurve: "P-256",
    privateKeyEncoding: { type: "pkcs8", format: "pem" },
    publicKeyEncoding: { type: "spki", format: "pem" },
  });
  const dir = mkdtempSync(join(tmpdir(), `qrdb-holder-${username}-`));
  const keyPath = join(dir, "key.pem");
  const csrPath = join(dir, "csr.pem");
  writeFileSync(keyPath, privateKey as string, { mode: 0o600 });
  execFileSync("openssl", ["req", "-new", "-key", keyPath, "-out", csrPath, "-subj", `/CN=${username}`], {
    stdio: ["ignore", "ignore", "ignore"],
  });
  return {
    username,
    role,
    keyPath,
    csrPem: readFileSync(csrPath, "utf8"),
    certPath: join(dir, "cert.pem"),
    envelopePath: join(dir, "envelope.json"),
  };
}

/**
 * The admin account POST /v1/tenants onboards with the tenant: onboarding
 * refuses a create without admin_username (pkg/service/tenant_onboarding.go
 * OnboardTenant) and enrols the admin from its CSR. Spread into a create
 * body: `{ id, name, ...tenantAdmin(id) }`.
 */
export function tenantAdmin(tenantId: string): { admin_username: string; admin_csr_pem: string } {
  const username = `${tenantId}-admin`;
  return { admin_username: username, admin_csr_pem: csrOnly(username) };
}

/**
 * csrOnly returns a CSR for username whose private key nobody keeps: the
 * key and CSR are written to a private temporary directory only because
 * openssl reads and writes files, and the directory is removed once the CSR
 * is read, whether or not openssl succeeded. tenantAdmin's callers never
 * present the admin's certificate, so they have no use for its key.
 */
export function csrOnly(username: string): string {
  const { privateKey } = generateKeyPairSync("ec", {
    namedCurve: "P-256",
    privateKeyEncoding: { type: "pkcs8", format: "pem" },
    publicKeyEncoding: { type: "spki", format: "pem" },
  });
  const dir = mkdtempSync(join(tmpdir(), "qrdb-csr-"));
  try {
    const keyPath = join(dir, "key.pem");
    const csrPath = join(dir, "csr.pem");
    writeFileSync(keyPath, privateKey as string, { mode: 0o600 });
    execFileSync("openssl", ["req", "-new", "-key", keyPath, "-out", csrPath, "-subj", `/CN=${username}`], {
      stdio: ["ignore", "ignore", "ignore"],
    });
    return readFileSync(csrPath, "utf8");
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

/**
 * Registers a volume pool in the replicated catalog. A node's
 * storage.volume_pools config only maps a mount to a catalog pool; the
 * catalog record comes from an explicit create, never from config
 * (docs/volume-pools decision D2), and a barrier tenant reserves its pool
 * there. An "already exists" answer is accepted.
 */
export async function registerVolumePool(request: APIRequestContext, adminUrl: string, name = "default"): Promise<void> {
  const resp = await request.post(`${adminUrl}/v1/volume-pools`, { data: { name } });
  if (resp.ok()) return;
  const text = await resp.text();
  if (resp.status() === 409 && /already exists/i.test(text)) return;
  throw new Error(`create volume pool ${name}: ${resp.status()} ${text}`);
}

// ---------------------------------------------------------------------------
// Enrolment (REST, as the web UI does it)
// ---------------------------------------------------------------------------

/** The REST route that enrols a holder in scope. */
export function enrolRoute(adminUrl: string, scope: HolderScope = {}): string {
  if (scope.database) return `${adminUrl}/v1/databases/${encodeURIComponent(scope.database)}/barrier/officers`;
  if (scope.tenantId) return `${adminUrl}/v1/tenants/${encodeURIComponent(scope.tenantId)}/barrier/officers`;
  if (scope.domain === "recovery") return `${adminUrl}/v1/barrier/recovery/officers`;
  return `${adminUrl}/v1/barrier/officers`;
}

/**
 * enrolHolders enrols each holder in scope and writes its issued certificate
 * to certPath. It fails the test on any non-2xx answer.
 */
export async function enrolHolders(
  request: APIRequestContext,
  adminUrl: string,
  holders: Holder[],
  scope: HolderScope = {},
): Promise<void> {
  for (const h of holders) {
    const resp = await request.post(enrolRoute(adminUrl, scope), {
      data: { username: h.username, role: h.role, csr_pem: h.csrPem },
    });
    if (!resp.ok()) {
      throw new Error(`enrol ${h.username}: ${resp.status()} ${await resp.text()}`);
    }
    const body = (await resp.json()) as { cert_pem: string };
    writeFileSync(h.certPath, body.cert_pem);
  }
}

// ---------------------------------------------------------------------------
// The qrdb CLI
// ---------------------------------------------------------------------------

function qrdbBin(): string {
  return process.env["QRDB_BIN"] ?? join(__dirname, "..", "..", "..", "..", "..", "..", "bin", "qrdb");
}

/**
 * qrdbAs runs the qrdb CLI against the daemon over REST, presenting the
 * holder's certificate on the connection and trusting the daemon's CA.
 */
export function qrdbAs(daemon: HolderDaemon, holder: Holder, args: string[]): CliResult {
  const res = spawnSync(
    qrdbBin(),
    [
      "--server", daemon.adminUrl,
      "--ca-file", join(daemon.dataDir, "ca.pem"),
      "--cert-file", holder.certPath,
      "--key-file", holder.keyPath,
      "--timeout", "20s",
      "--output", "json",
      ...args,
    ],
    { encoding: "utf8" },
  );
  return { status: res.status ?? -1, stdout: res.stdout ?? "", stderr: res.stderr ?? "" };
}

/** The CLI verbs and scope flags for a holder scope. */
function scoped(scope: HolderScope, verb: "officer" | "quorum"): string[] {
  if (scope.database) {
    return ["database", verb === "officer" ? "barrier-officer" : "barrier-quorum", "--database", scope.database];
  }
  if (scope.tenantId) {
    return ["tenant", verb === "officer" ? "barrier-officer" : "barrier-quorum", "--tenant-id", scope.tenantId];
  }
  return ["barrier", verb, "--domain", scope.domain ?? "unseal"];
}

/** claimEnvelope claims the holder's envelope with the CLI; returns the run. */
export function claimEnvelope(daemon: HolderDaemon, holder: Holder, scope: HolderScope = {}): CliResult {
  const [group, verb, ...flags] = scoped(scope, "officer");
  return qrdbAs(daemon, holder, [
    group!, verb!, "claim", ...flags,
    "--username", holder.username,
    "--key", holder.keyPath,
    "--out", holder.envelopePath,
  ]);
}

/** mustClaim claims the envelope and fails the test if the claim fails. */
export function mustClaim(daemon: HolderDaemon, holder: Holder, scope: HolderScope = {}): void {
  const res = claimEnvelope(daemon, holder, scope);
  if (res.status !== 0) {
    throw new Error(`claim ${holder.username}: exit ${res.status}: ${res.stderr}${res.stdout}`);
  }
}

/**
 * submitShare opens the holder's envelope and submits its share to the open
 * round for op, answering the mtls factor with the certificate key.
 */
export function submitShare(
  daemon: HolderDaemon,
  holder: Holder,
  op: "unseal" | "seal" | "root-token" | "rekey" | "recover",
  scope: HolderScope = {},
): CliResult {
  const [group, verb, ...flags] = scoped(scope, "quorum");
  return qrdbAs(daemon, holder, [
    group!, verb!, "submit", ...flags,
    "--op", op,
    "--username", holder.username,
    "--envelope", holder.envelopePath,
    "--key", holder.keyPath,
  ]);
}

/** mustSubmit submits and returns the parsed outcome, failing the test on error. */
export function mustSubmit(
  daemon: HolderDaemon,
  holder: Holder,
  op: "unseal" | "seal" | "root-token" | "rekey" | "recover",
  scope: HolderScope = {},
): QuorumOutcome {
  const res = submitShare(daemon, holder, op, scope);
  if (res.status !== 0) {
    throw new Error(`submit ${op} by ${holder.username}: exit ${res.status}: ${res.stderr}${res.stdout}`);
  }
  return JSON.parse(res.stdout) as QuorumOutcome;
}

// ---------------------------------------------------------------------------
// Composite flows
// ---------------------------------------------------------------------------

/** The result of bootstrapShamirBarrier. */
export interface ShamirBootstrap {
  holders: Holder[];
  threshold: number;
}

/**
 * bootstrapShamirBarrier enrols n unseal holders, initializes the Shamir
 * barrier with the given threshold, and has every holder claim its envelope.
 * The barrier is unsealed on return. soPin, when given, provisions the SO PIN
 * at initialization; rekey and revocation require it.
 */
export async function bootstrapShamirBarrier(
  _request: APIRequestContext,
  daemon: HolderDaemon,
  n: number,
  threshold: number,
  soPin?: string,
): Promise<ShamirBootstrap> {
  const holders = Array.from({ length: n }, (_, i) => newHolder(`holder-${i + 1}`, i === 0 ? "so" : "custodian"));
  await initSystem(daemon, { strategy: "shamir", holders, threshold, ...(soPin ? { soPin } : {}) });
  for (const h of holders) mustClaim(daemon, h);
  return { holders, threshold };
}

/** The SO and User PINs `initSystem` provisions unless the caller names its own. */
export const DEFAULT_SO_PIN = "SOPIN12345";
export const DEFAULT_USER_PIN = "USERPIN12345";

export interface SystemInitOptions {
  /** The system barrier's strategy (`qrdb init --barrier-strategy`). */
  strategy: "passphrase" | "shamir" | "none";
  /** The passphrase strategy's secret (`--passphrase`). */
  passphrase?: string;
  /**
   * Shamir share holders, enrolled from their CSRs by the init call itself:
   * role "so" as `--officers`, "custodian" as `--custodians`. Each holder's
   * issued certificate is written to its certPath.
   */
  holders?: Holder[];
  /** Shamir M-of-N threshold (`--threshold`). */
  threshold?: number;
  /** `--shares`; defaults to holders.length. */
  shares?: number;
  soPin?: string;
  userPin?: string;
  /**
   * Directory the admin identity init returns is saved to as
   * admin-{cert,key}.pem; defaults to the daemon's data dir.
   */
  adminDir?: string;
}

/** What `qrdb init --output json` answered, with the admin credential on disk. */
export interface SystemInit {
  response: Record<string, unknown>;
  adminCertPath: string;
  adminKeyPath: string;
}

/**
 * initSystem brings a fresh node's system barrier up the one way the server
 * allows (go-qrdb#548): `qrdb init` against the sealed-window listener,
 * presenting no client certificate since no admin exists yet. `barrier
 * init` and POST /v1/barrier/initialize refuse the system barrier
 * (service.SystemBarrierInitRefusedError, pkg/service/errors.go), so this
 * is what the fixtures use, exactly as test/integration's
 * bootAdminIdentityVia does. The admin credential is generated
 * (--admin-generate) and written next to the holders' material. Resolves
 * once the full server answers /health after the sealed-window swap.
 */
export async function initSystem(daemon: HolderDaemon, opts: SystemInitOptions): Promise<SystemInit> {
  const dir = mkdtempSync(join(tmpdir(), "qrdb-init-"));
  let response: Record<string, unknown>;
  try {
    response = await runInit(daemon, opts, dir);
  } finally {
    // The PIN files and the holders' CSRs are init's input only.
    rmSync(dir, { recursive: true, force: true });
  }
  // The sealed-daemon fixtures advertise <dataDir>/admin-{cert,key}.pem as
  // the admin identity; init generated it, so it lands there unless the
  // caller names another directory.
  const adminDir = opts.adminDir ?? daemon.dataDir;
  const adminCertPath = join(adminDir, "admin-cert.pem");
  const adminKeyPath = join(adminDir, "admin-key.pem");
  writeFileSync(adminCertPath, String(response["admin_cert_pem"] ?? ""), { mode: 0o600 });
  // admin_key_pem is bytes on the wire: encoding/json renders it base64.
  writeFileSync(adminKeyPath, Buffer.from(String(response["admin_key_pem"] ?? ""), "base64"), { mode: 0o600 });

  // Init unseals and swaps the sealed-window listener for the full server;
  // wait out the swap before anything connects.
  await waitForHealthExported(daemon.adminUrl, 60_000);
  return { response, adminCertPath, adminKeyPath };
}

/**
 * runInit runs `qrdb init` with its PIN files and the holders' CSRs in dir,
 * writes each holder's issued certificate, and returns init's JSON answer.
 * Init's stdout carries the generated admin_key_pem, so no error here ever
 * quotes it: a failed run reports its exit status (and stderr), a missing
 * certificate the holder and the exit status.
 */
async function runInit(daemon: HolderDaemon, opts: SystemInitOptions, dir: string): Promise<Record<string, unknown>> {
  const pinFile = (name: string, pin: string): string => {
    const p = join(dir, name);
    writeFileSync(p, pin, { mode: 0o600 });
    return p;
  };
  const args = [
    "--server", daemon.adminUrl,
    "--ca-file", join(daemon.dataDir, "ca.pem"),
    "--timeout", "30s",
    "--output", "json",
    "init",
    "--so-pin-file", pinFile("so.pin", opts.soPin ?? DEFAULT_SO_PIN),
    "--user-pin-file", pinFile("user.pin", opts.userPin ?? DEFAULT_USER_PIN),
    "--admin-generate",
    "--barrier-strategy", opts.strategy,
  ];
  if (opts.passphrase !== undefined) args.push("--passphrase", opts.passphrase);
  const holders = opts.holders ?? [];
  if (holders.length > 0 || opts.shares !== undefined) {
    args.push("--shares", String(opts.shares ?? holders.length), "--threshold", String(opts.threshold ?? holders.length));
    for (const h of holders) {
      const csrPath = join(dir, `${h.username}.csr`);
      writeFileSync(csrPath, h.csrPem);
      args.push(h.role === "so" ? "--officers" : "--custodians", `${h.username}=${csrPath}`);
    }
  }

  // The sealed-window listener is already up (the fixtures wait for it), so
  // only a refused connection is retried: init is not idempotent.
  let res = spawnSync(qrdbBin(), args, { encoding: "utf8" });
  for (let i = 0; i < 20 && res.status !== 0 && /connection refused|sealed-window listener closed/i.test(res.stderr ?? ""); i++) {
    await new Promise((r) => setTimeout(r, 250));
    res = spawnSync(qrdbBin(), args, { encoding: "utf8" });
  }
  if (res.status !== 0) {
    throw new Error(`qrdb init: exit ${res.status}: ${res.stderr}`);
  }
  let response: Record<string, unknown>;
  try {
    response = JSON.parse(res.stdout) as Record<string, unknown>;
  } catch {
    // V8's SyntaxError quotes the input it could not parse: report none of it.
    throw new Error(`qrdb init: exit ${res.status}: stdout is not JSON`);
  }
  const issued = new Map(
    ((response["holders"] as { username: string; cert_pem: string }[] | undefined) ?? []).map((h) => [h.username, h.cert_pem]),
  );
  for (const h of holders) {
    const certPem = issued.get(h.username);
    if (!certPem) throw new Error(`qrdb init issued no certificate for holder ${h.username} (exit ${res.status})`);
    writeFileSync(h.certPath, certPem);
  }
  return response;
}

/**
 * quorum has the first `count` holders submit to op in turn and returns the
 * last outcome.
 */
export function quorum(
  daemon: HolderDaemon,
  holders: Holder[],
  count: number,
  op: "unseal" | "seal" | "root-token" | "rekey" | "recover",
  scope: HolderScope = {},
): QuorumOutcome {
  let last: QuorumOutcome | undefined;
  for (const h of holders.slice(0, count)) last = mustSubmit(daemon, h, op, scope);
  if (last === undefined) throw new Error("quorum: no holder submitted");
  return last;
}

/** waitForSealed polls the barrier status until it reports sealed:want. */
export async function waitForSealed(
  request: APIRequestContext,
  adminUrl: string,
  want: boolean,
  timeoutMs = 30_000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    try {
      const resp = await request.get(`${adminUrl}/v1/barrier/status`);
      if (resp.ok() && ((await resp.json()) as { sealed: boolean }).sealed === want) return;
    } catch {
      // The daemon may be swapping listeners; retry.
    }
    if (Date.now() >= deadline) throw new Error(`barrier did not report sealed=${want} within ${timeoutMs}ms`);
    await new Promise((r) => setTimeout(r, 500));
  }
}

/**
 * holderContext returns a request context presenting cert (and its key) on
 * the TLS connection to adminUrl — for asserting how the REST claim routes
 * answer a given certificate. The caller disposes it.
 */
export async function holderContext(
  apiRequest: APIRequest,
  adminUrl: string,
  cert: Holder,
  key: Holder = cert,
): Promise<APIRequestContext> {
  return apiRequest.newContext({
    ignoreHTTPSErrors: true,
    clientCertificates: [
      { origin: adminUrl, cert: readFileSync(cert.certPath), key: readFileSync(key.keyPath) },
    ],
  });
}
