// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * onboarding-daemon.ts
 *
 * A real-backend daemon that serves tenant onboarding, for the specs that
 * create tenants.
 *
 * The shared `daemon` fixture (daemon.ts) boots seal-less
 * (`--auth-enabled=false`, no --config). A seal-less node builds no
 * certificate provider, so it has no tenant onboarding and POST /v1/tenants
 * answers 501 on it (docs/multi-tenancy/api.md, "Tenant onboarding not
 * configured on this node"). Every tenant exists only with its first admin
 * bound (SPEC row tenant-first-admin), and that admin is enrolled from a CSR
 * the node's cluster CA signs; a node with no CA cannot enrol one.
 *
 * This fixture boots a node that can: the seal subsystem on with the
 * committed "none" strategy (an unencrypted barrier that needs no secret),
 * auth off, and the first-boot ceremony run (POST /v1/ceremony/initialize),
 * which brings up the barrier and the cluster CA. A create there carries
 * `admin_username` and `admin_csr_pem`; firstAdmin() builds both.
 *
 * One daemon per worker; specs use unique tenant ids.
 */

import { execFileSync, spawn } from "child_process";
import { generateKeyPairSync } from "crypto";
import { mkdtempSync, rmSync, writeFileSync } from "fs";
import { tmpdir } from "os";
import { join, dirname } from "path";
import { fileURLToPath } from "url";
import { test as daemonTest } from "./daemon.ts";
import {
  findFreePort,
  supervise,
  waitForHealthExported,
  waitForSealedWindow,
  type Supervised,
} from "./daemon-helpers.ts";

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

function qrdbdBin(): string {
  return (
    process.env["QRDBD_BIN"] ??
    join(__dirname, "..", "..", "..", "..", "..", "..", "bin", "qrdbd")
  );
}

/** A running daemon with tenant onboarding. */
export interface OnboardingDaemonInfo {
  /** Full admin base URL, e.g. https://127.0.0.1:54321 */
  adminUrl: string;
}

/** The first-admin fields of a tenant create body. */
export interface FirstAdminFields {
  admin_username: string;
  admin_csr_pem: string;
}

/**
 * firstAdmin returns the first-admin fields for a create body: the admin's
 * username and a PKCS#10 CSR for CN=username over a fresh P-256 key, which
 * the node's cluster CA signs. The key is not kept: these specs never log
 * in as the admin.
 */
export function firstAdmin(username: string): FirstAdminFields {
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

interface Running {
  info: OnboardingDaemonInfo;
  sup: Supervised;
  dataDir: string;
}

let running: Promise<Running> | null = null;

async function post(adminUrl: string, path: string, body: unknown): Promise<{ status: number; text: string }> {
  const https = await import("https");
  const payload = JSON.stringify(body);
  return new Promise((resolve, reject) => {
    const req = https.default.request(
      `${adminUrl}${path}`,
      {
        method: "POST",
        rejectUnauthorized: false,
        headers: { "Content-Type": "application/json", "Content-Length": Buffer.byteLength(payload) },
      },
      (res) => {
        let text = "";
        res.setEncoding("utf8");
        res.on("data", (c: string) => (text += c));
        res.on("end", () => resolve({ status: res.statusCode ?? 0, text }));
      },
    );
    req.on("error", reject);
    req.end(payload);
  });
}

async function start(): Promise<Running> {
  const [adminPort, raftPort, grpcPort] = await Promise.all([findFreePort(), findFreePort(), findFreePort()]);
  const dataDir = mkdtempSync(join(tmpdir(), "qrdb-onboard-e2e-"));
  const configPath = join(dataDir, "onboarding-config.yaml");
  // A config file starts from DefaultConfig (auth on), and the file is
  // validated before --auth-enabled=false applies, so auth is off here too.
  writeFileSync(
    configPath,
    [
      "codec:",
      '  storage_codec: "json"',
      '  wire_codec: "json"',
      "auth:",
      "  enabled: false",
      "seal:",
      "  enabled: true",
      '  strategy: "none"',
    ].join("\n") + "\n",
    { mode: 0o600 },
  );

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
  ];
  const proc = spawn(qrdbdBin(), args, { stdio: ["ignore", "pipe", "pipe"], env: { ...process.env, NO_COLOR: "1" } });
  const sup = supervise(proc);
  const adminUrl = `https://127.0.0.1:${adminPort}`;

  try {
    await waitForSealedWindow(adminUrl, undefined, sup.exitStatus);
    // The first-boot ceremony brings up the system barrier and the cluster
    // CA; tenant onboarding is built with them. The generated system admin
    // is not used: auth is off.
    const init = await post(adminUrl, "/v1/ceremony/initialize", {
      so_pin: "so-pin-onboard-e2e",
      user_pin: "user-pin-onboard-e2e",
      admin_generate: true,
    });
    if (init.status !== 200) {
      throw new Error(`ceremony initialize returned ${init.status}: ${init.text.slice(0, 300)}`);
    }
    await waitForHealthExported(adminUrl, 30_000, sup.exitStatus);
  } catch (err) {
    await sup.stop();
    rmSync(dataDir, { recursive: true, force: true });
    throw new Error(
      `[onboarding-daemon] start failed.\nArgs: ${args.join(" ")}\nExit: ${sup.exitStatus()}\nOutput tail:\n${sup.outputTail()}\nOriginal: ${err}`,
      { cause: err },
    );
  }
  return { info: { adminUrl }, sup, dataDir };
}

async function ensureOnboardingDaemon(): Promise<OnboardingDaemonInfo> {
  if (running === null) {
    running = start();
    running.catch(() => {
      running = null;
    });
  }
  return (await running).info;
}

async function shutdownOnboardingDaemon(): Promise<void> {
  if (running === null) return;
  const r = await running.catch(() => null);
  running = null;
  if (r === null) return;
  await r.sup.stop();
  rmSync(r.dataDir, { recursive: true, force: true });
}

type OnboardingFixtures = { onboardingDaemon: OnboardingDaemonInfo };
type OnboardingWorkerFixtures = { onboardingDaemonReaper: void };

/**
 * The daemon.ts test (its seal-less `daemon` and the others) plus
 * `onboardingDaemon`.
 */
export const test = daemonTest.extend<OnboardingFixtures, OnboardingWorkerFixtures>({
  onboardingDaemonReaper: [
    async ({}, use) => {
      await use();
      await shutdownOnboardingDaemon();
    },
    { scope: "worker", auto: true },
  ],
  onboardingDaemon: async ({}, use) => {
    await use(await ensureOnboardingDaemon());
  },
});

export { expect } from "@playwright/test";
