// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

/**
 * The database page's etcd section against a real qrdbd (row #1886), in the
 * browser (RestClient), once per server mode (ruling 1350).
 *
 * The real-backend qrdbd is `make build-server`'s binary, whose default
 * tags include `qrdb_etcd`. So the spec asserts what such a server does:
 * capabilities answer `etcd: true` on a raft server and `etcd: false` on a
 * standalone one (etcd runs only on raft-backend databases). The test daemon
 * runs without TLS and node authentication, so on a raft server an enabled
 * etcd update is refused ("without authentication") because its listener
 * cannot start; the setting stays recorded (applying it again retries), the
 * page shows "etcd: configured" with the address and the edit control, and
 * turning it off records off.
 * On a standalone server the page names the standalone reason and offers no
 * edit. No etcd client connects (#2015).
 *
 * A `WITH_QRDB_ETCD=0` build (make exports command-line variables, and
 * QRDB_BUILD_TAGS then lacks qrdb_etcd) has no etcd code: capabilities
 * answer `etcd: false` in both modes, an enabled update is refused as not
 * compiled in and records nothing, and the page names that reason with no
 * edit control.
 *
 * The built web UI (dist/) is served on a page-only origin and API paths
 * are forwarded to the daemon, as in embeddings-real.spec.ts.
 */

import { test, expect, type Page } from "@playwright/test";
import { existsSync, readFileSync } from "fs";
import { dirname, extname, join, normalize } from "path";
import { fileURLToPath } from "url";
import { isApiPath } from "../../api-routes.ts";
import { findFreePort, spawnDaemon, stopDaemon, type RunningDaemon } from "./fixtures/daemon.ts";

const __dirname = dirname(fileURLToPath(import.meta.url));
const DIST = join(__dirname, "..", "..", "dist");
const UI_ORIGIN = "http://qrdb-ui.test";
const LOAD_TIMEOUT = 15_000;

const CONTENT_TYPES: Record<string, string> = {
  ".html": "text/html; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".svg": "image/svg+xml",
  ".png": "image/png",
  ".ico": "image/x-icon",
  ".json": "application/json",
  ".woff2": "font/woff2",
  ".wasm": "application/wasm",
};

/** Serves dist/ on UI_ORIGIN and forwards API paths to the daemon. */
async function serveUI(page: Page, daemon: RunningDaemon): Promise<void> {
  await page.route(`${UI_ORIGIN}/**`, async (route) => {
    const url = new URL(route.request().url());
    if (isApiPath(url.pathname)) {
      const response = await route.fetch({ url: `${daemon.info.adminUrl}${url.pathname}${url.search}` });
      await route.fulfill({ response });
      return;
    }
    let file = join(DIST, normalize(url.pathname));
    if (!file.startsWith(DIST) || !existsSync(file) || url.pathname === "/") {
      file = join(DIST, "index.html"); // SPA fallback.
    }
    await route.fulfill({
      status: 200,
      contentType: CONTENT_TYPES[extname(file)] ?? "application/octet-stream",
      body: readFileSync(file),
    });
  });
}

async function openDatabase(page: Page, daemon: RunningDaemon, name: string): Promise<void> {
  await serveUI(page, daemon);
  await page.goto(`${UI_ORIGIN}/#/databases?sheet=database-${encodeURIComponent(name)}`);
  await expect(page.getByTestId("database-detail")).toBeVisible({ timeout: LOAD_TIMEOUT });
}

/** Whether the qrdbd under test was built with the qrdb_etcd tag. */
const ETCD_COMPILED =
  process.env.WITH_QRDB_ETCD !== "0" &&
  (process.env.QRDB_BUILD_TAGS === undefined ||
    process.env.QRDB_BUILD_TAGS.split(/[\s,]+/).includes("qrdb_etcd"));

function dbName(label: string): string {
  return `e2e_etcd_${label}_${Date.now()}`;
}

for (const mode of ["raft", "standalone"] as const) {
  test.describe(`Database page - etcd (real backend, ${mode})`, () => {
    test.describe.configure({ mode: "serial" });

    let daemon: RunningDaemon;

    test.beforeAll(async () => {
      // A missing bundle fails setup: a skip would drop every assertion
      // here without a sign. make _test-e2e-real builds it.
      if (!existsSync(join(DIST, "index.html"))) {
        throw new Error(`${DIST}/index.html is missing; run npm run build (make build-frontend) first`);
      }
      daemon = await spawnDaemon(["--mode", mode]);
    });

    test.afterAll(async () => {
      if (daemon) await stopDaemon(daemon);
    });

    const etcdAvailable = mode === "raft" && ETCD_COMPILED;

    test(`capabilities answer etcd ${etcdAvailable} on a ${mode} server`, async ({ request }) => {
      // etcd runs only on raft-backend databases, so a standalone server
      // reports it unavailable even on a qrdb_etcd build, and a build
      // without qrdb_etcd reports it unavailable in both modes.
      const resp = await request.get(`${daemon.info.adminUrl}/capabilities`);
      expect(resp.ok()).toBe(true);
      expect(((await resp.json()) as { etcd?: boolean }).etcd ?? false).toBe(etcdAvailable);
    });

    if (mode === "raft" && !ETCD_COMPILED) {
      test("a build without etcd refuses an enabled update, records nothing, and the page offers no edit", async ({
        page,
        request,
      }) => {
        const name = dbName("noetcd");
        const created = await request.post(`${daemon.info.adminUrl}/v1/databases`, {
          data: { name, backend: "raft" },
          headers: { "Content-Type": "application/json" },
        });
        expect(created.status()).toBe(201);

        const patch = await request.patch(`${daemon.info.adminUrl}/v1/databases/${encodeURIComponent(name)}/etcd`, {
          data: { enabled: true, listenAddr: `127.0.0.1:${await findFreePort()}` },
          headers: { "Content-Type": "application/json" },
        });
        expect(patch.ok()).toBe(false);
        expect(await patch.text()).toContain("not compiled in");

        type Info = { backend: string; protocol?: { etcd?: { enabled?: boolean } } };
        const got = await request.get(`${daemon.info.adminUrl}/v1/databases/${encodeURIComponent(name)}`);
        expect(got.ok()).toBe(true);
        const info = (await got.json()) as Info;
        expect(info.backend).toBe("raft");
        expect(info.protocol?.etcd?.enabled ?? false).toBe(false);

        await openDatabase(page, daemon, name);
        const section = page.getByTestId("db-settings-etcd");
        await expect(section.getByTestId("db-etcd-state")).toHaveText("etcd: off", { timeout: LOAD_TIMEOUT });
        await expect(section.getByTestId("db-etcd-off-reason")).toHaveText(
          "Not available: etcd is not compiled into this server.",
          { timeout: LOAD_TIMEOUT },
        );
        await expect(section.getByRole("switch")).toHaveCount(0);

        await request.delete(`${daemon.info.adminUrl}/v1/databases/${encodeURIComponent(name)}`);
      });
    } else if (mode === "raft") {
      test("an enabled etcd update without TLS and auth is refused, stays recorded, and turning it off records off", async ({
        page,
        request,
      }) => {
        const name = dbName("raft");
        const created = await request.post(`${daemon.info.adminUrl}/v1/databases`, {
          data: { name, backend: "raft" },
          headers: { "Content-Type": "application/json" },
        });
        expect(created.status()).toBe(201);
        const etcdUrl = `${daemon.info.adminUrl}/v1/databases/${encodeURIComponent(name)}/etcd`;

        // The test daemon runs without TLS and node authentication, and the
        // server refuses an etcd listener that would serve without them.
        const listenAddr = `127.0.0.1:${await findFreePort()}`;
        const patch = await request.patch(etcdUrl, {
          data: { enabled: true, listenAddr },
          headers: { "Content-Type": "application/json" },
        });
        expect(patch.ok()).toBe(false);
        expect(await patch.text()).toContain("without authentication");

        type Info = { backend: string; protocol?: { etcd?: { enabled?: boolean; listenAddr?: string } } };
        const got = await request.get(`${daemon.info.adminUrl}/v1/databases/${encodeURIComponent(name)}`);
        expect(got.ok()).toBe(true);
        const info = (await got.json()) as Info;
        expect(info.backend).toBe("raft");
        // The setting is recorded although its listener cannot start: the
        // refusal is the caller's error, and applying it again retries the
        // listener (Manager.updateEtcd).
        expect(info.protocol?.etcd?.enabled).toBe(true);
        expect(info.protocol?.etcd?.listenAddr).toBe(listenAddr);

        await openDatabase(page, daemon, name);
        const section = page.getByTestId("db-settings-etcd");
        await expect(section.getByTestId("db-etcd-state")).toHaveText("etcd: configured", { timeout: LOAD_TIMEOUT });
        await expect(section.getByTestId("db-etcd-listen-addr")).toHaveText(listenAddr);
        await expect(section.getByTestId("db-etcd-off-reason")).toHaveCount(0);
        await expect(section.getByRole("switch")).toHaveCount(1);

        const off = await request.patch(etcdUrl, {
          data: { enabled: false, listenAddr: "" },
          headers: { "Content-Type": "application/json" },
        });
        expect(off.ok(), await off.text()).toBe(true);
        const after = (await (await request.get(`${daemon.info.adminUrl}/v1/databases/${encodeURIComponent(name)}`)).json()) as Info;
        expect(after.protocol?.etcd?.enabled ?? false).toBe(false);

        await request.delete(`${daemon.info.adminUrl}/v1/databases/${encodeURIComponent(name)}`);
      });
    } else {
      test("the page names the standalone reason and offers no edit", async ({ page, request }) => {
        const name = dbName("standalone");
        const created = await request.post(`${daemon.info.adminUrl}/v1/databases`, {
          data: { name, backend: "pebble" },
          headers: { "Content-Type": "application/json" },
        });
        expect(created.status()).toBe(201);

        await openDatabase(page, daemon, name);
        const section = page.getByTestId("db-settings-etcd");
        await expect(section.getByTestId("db-etcd-state")).toHaveText("etcd: off");
        await expect(section.getByTestId("db-etcd-off-reason")).toHaveText("Not available: standalone node.", {
          timeout: LOAD_TIMEOUT,
        });
        await expect(section.getByRole("switch")).toHaveCount(0);

        await request.delete(`${daemon.info.adminUrl}/v1/databases/${encodeURIComponent(name)}`);
      });
    }
  });
}
