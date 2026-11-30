// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

// The hash routes of the shell (docs/gui/design.md, Router). Every page and
// open sheet has a URL, so a deep link opens it and back/forward move
// between them. The profile is implicit: a route names a page of the
// active server.
//
//   #/                                   Home (the dashboard)
//   #/databases, #/databases/new         the database list, the create wizard
//   #/databases/volume-pools
//   #/db/orders/sql                      a database's tool
//   #/t/acme/db/orders/sql               the same, scoped to its tenant
//   #/access/{tenants,users,roles,groups,certificates,policies,permissions,auth-factors}
//   #/keys/{seal,credentials}
//   #/cluster, #/cluster/{topology,rebalance}
//   #/ops/{backups,audit,settings,daemon}
//
// A query `?sheet=<name>` names the sheet open over the page; `?seal=1`
// opens the shell's seal sheet, which belongs to no page.

import type { AdminView, DbTool } from "../../stores/navigation.svelte.ts";

/** A parsed route: the page, plus the sheet open over it ("" for none). */
export type Route = (
  | { readonly kind: "admin"; readonly view: AdminView }
  | {
      readonly kind: "database";
      readonly db: string;
      readonly tool: DbTool;
      readonly tenant: string;
    }
  | { readonly kind: "create-database" }
) & {
  readonly sheet: string;
  /** The shell's seal sheet is open (?seal=1), apart from any page sheet. */
  readonly seal?: boolean;
};

/** The path of each admin view. dashboard is the root. */
const ADMIN_PATHS: Readonly<Record<AdminView, string>> = {
  dashboard: "/",
  databases: "/databases",
  "volume-pools": "/databases/volume-pools",
  tenants: "/access/tenants",
  users: "/access/users",
  roles: "/access/roles",
  groups: "/access/groups",
  certificates: "/access/certificates",
  policies: "/access/policies",
  permissions: "/access/permissions",
  "auth-factors": "/access/auth-factors",
  "seal-manager": "/keys/seal",
  credentials: "/keys/credentials",
  cluster: "/cluster",
  topology: "/cluster/topology",
  rebalance: "/cluster/rebalance",
  backups: "/ops/backups",
  "audit-log": "/ops/audit",
  metrics: "/ops/metrics",
  settings: "/ops/settings",
  daemon: "/ops/daemon",
};

const VIEW_BY_PATH: ReadonlyMap<string, AdminView> = new Map(
  (Object.entries(ADMIN_PATHS) as [AdminView, string][]).map(([view, path]) => [path, view]),
);

const DB_TOOLS: ReadonlySet<string> = new Set<DbTool>([
  "data",
  "collections",
  "indexes",
  "transactions",
  "batch",
  "watch",
  "leases",
  "locks",
  "timeseries",
  "vector",
  "vlog",
  "sql",
  "db-settings",
]);

/** The path of an admin view, e.g. "/keys/seal". */
export function adminPath(view: AdminView): string {
  return ADMIN_PATHS[view];
}

/**
 * Parses a location hash ("#/access/users?sheet=42") into a route, or null
 * when it names no page (an empty hash, or a path the shell does not know).
 */
export function parseRoute(hash: string): Route | null {
  const raw = hash.startsWith("#") ? hash.slice(1) : hash;
  if (raw === "") return null;
  const q = raw.indexOf("?");
  const path = q < 0 ? raw : raw.slice(0, q);
  const query = new URLSearchParams(q < 0 ? "" : raw.slice(q + 1));
  const sheet = query.get("sheet") ?? "";
  // The shell's seal sheet has its own flag, so a page sheet named "seal"
  // (a user called seal) is never taken for it.
  const seal = query.get("seal") === "1" ? { seal: true } : {};
  const parts = path
    .split("/")
    .filter((p) => p !== "")
    .map((p) => decodeURIComponent(p));

  if (parts[0] === "databases" && parts[1] === "new" && parts.length === 2) {
    return { kind: "create-database", sheet, ...seal };
  }

  // [t/<tenant>/]db/<name>[/<tool>]
  let tenant = "";
  let rest = parts;
  if (rest[0] === "t" && rest.length >= 2) {
    tenant = rest[1] ?? "";
    rest = rest.slice(2);
  }
  if (rest[0] === "db" && rest[1] !== undefined && rest.length <= 3) {
    const tool = rest[2] ?? "data";
    if (!DB_TOOLS.has(tool)) return null;
    return { kind: "database", db: rest[1], tool: tool as DbTool, tenant, sheet, ...seal };
  }
  if (tenant !== "") return null;

  const view = VIEW_BY_PATH.get("/" + parts.join("/"));
  return view === undefined ? null : { kind: "admin", view, sheet, ...seal };
}

/** Formats a route as a location hash, the inverse of parseRoute. */
export function formatRoute(route: Route): string {
  let path: string;
  switch (route.kind) {
    case "admin":
      path = ADMIN_PATHS[route.view];
      break;
    case "create-database":
      path = "/databases/new";
      break;
    case "database": {
      const scope = route.tenant !== "" ? `/t/${encodeURIComponent(route.tenant)}` : "";
      const tool = route.tool === "data" ? "" : `/${route.tool}`;
      path = `${scope}/db/${encodeURIComponent(route.db)}${tool}`;
      break;
    }
  }
  const query = new URLSearchParams();
  if (route.sheet !== "") query.set("sheet", route.sheet);
  if (route.seal === true) query.set("seal", "1");
  const qs = query.toString();
  return `#${path}${qs !== "" ? `?${qs}` : ""}`;
}
