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
//   #/access/{tenants,users,invitations,roles,groups,factors,certificates,authorize}
//   #/keys/{seal,credentials}
//   #/cluster, #/cluster/{topology,rebalance}
//   #/ops/{backups,audit,settings,daemon}
//
// A query `?sheet=<name>` names the sheet open over the page.

import type { AdminView, DbTool } from "../../stores/navigation.svelte.ts";

/** A parsed route: the page, plus the sheet open over it ("" for none). */
export type Route = (
  | {
      readonly kind: "admin";
      readonly view: AdminView;
      /** The page's list filter (?filter=<value>, "" or absent when none). */
      readonly filter?: string;
    }
  | {
      readonly kind: "database";
      readonly db: string;
      readonly tool: DbTool;
      readonly tenant: string;
    }
  | { readonly kind: "create-database" }
) & { readonly sheet: string };

/** The path of each admin view. dashboard is the root. */
const ADMIN_PATHS: Readonly<Record<AdminView, string>> = {
  dashboard: "/",
  databases: "/databases",
  "volume-pools": "/databases/volume-pools",
  tenants: "/access/tenants",
  users: "/access/users",
  invitations: "/access/invitations",
  roles: "/access/roles",
  groups: "/access/groups",
  policies: "/access/policies",
  "auth-factors": "/access/factors",
  certificates: "/access/certificates",
  authorize: "/access/authorize",
  "seal-manager": "/keys/seal",
  credentials: "/keys/credentials",
  "tenant-keys": "/keys/tenant",
  cluster: "/cluster",
  topology: "/cluster/topology",
  rebalance: "/cluster/rebalance",
  backups: "/ops/backups",
  "audit-log": "/ops/audit",
  metrics: "/ops/metrics",
  embeddings: "/ops/embeddings",
  settings: "/ops/settings",
  daemon: "/ops/daemon",
  // Identity-gated: every authenticated caller may read its own grants.
  "my-permissions": "/me/permissions",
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
  "rag",
  "vlog",
  "sql",
  "db-settings",
]);

/** The path of an admin view, e.g. "/keys/seal". */
export function adminPath(view: AdminView): string {
  return ADMIN_PATHS[view];
}

/**
 * Parses a location hash ("#/keys/seal?sheet=seal") into a route, or null
 * when it names no page (an empty hash, or a path the shell does not know).
 */
export function parseRoute(hash: string): Route | null {
  const raw = hash.startsWith("#") ? hash.slice(1) : hash;
  if (raw === "") return null;
  const q = raw.indexOf("?");
  const path = q < 0 ? raw : raw.slice(0, q);
  const params = new URLSearchParams(q < 0 ? "" : raw.slice(q + 1));
  const sheet = params.get("sheet") ?? "";
  const filter = params.get("filter") ?? "";
  const parts = path
    .split("/")
    .filter((p) => p !== "")
    .map((p) => decodeURIComponent(p));

  if (parts[0] === "databases" && parts[1] === "new" && parts.length === 2) {
    return { kind: "create-database", sheet };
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
    return { kind: "database", db: rest[1], tool: tool as DbTool, tenant, sheet };
  }
  if (tenant !== "") return null;

  const view = VIEW_BY_PATH.get("/" + parts.join("/"));
  if (view === undefined) return null;
  return filter !== "" ? { kind: "admin", view, filter, sheet } : { kind: "admin", view, sheet };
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
  const query: string[] = [];
  const filter = route.kind === "admin" ? (route.filter ?? "") : "";
  if (filter !== "") query.push(`filter=${encodeURIComponent(filter)}`);
  if (route.sheet !== "") query.push(`sheet=${encodeURIComponent(route.sheet)}`);
  return `#${path}${query.length > 0 ? `?${query.join("&")}` : ""}`;
}
