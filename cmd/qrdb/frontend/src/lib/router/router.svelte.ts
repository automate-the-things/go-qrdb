// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

// The hash router. The navigation store stays the view state every view
// drives (navigateToAdmin, selectDbTool, ...); the router keeps the location
// hash and that state in step both ways:
//
//   - a navigation in the app writes its route to the hash, a new history
//     entry, so back and forward walk the pages;
//   - a hash change (back, forward, a typed or pasted deep link) applies its
//     route to the navigation store.
//
// The open sheet is part of the route (?sheet=<name>), so it has a URL too.

import {
  navStore,
  navigateToAdmin,
  navigateToCreateDatabase,
  navigateToDatabase,
  selectDbTool,
  type NavContext,
} from "../../stores/navigation.svelte.ts";
import { formatRoute, parseRoute, type Route } from "./routes.ts";
import { showToast } from "../../stores/toast.svelte.ts";

/** The sheet open over the page ("" when none). */
export const routerStore: { sheet: string } = $state({ sheet: "" });

/** Opens a named sheet over the current page; its URL gains ?sheet=<name>. */
export function openSheet(name: string): void {
  routerStore.sheet = name;
}

/** Closes the open sheet. */
export function closeSheet(): void {
  routerStore.sheet = "";
}

/** The route of a navigation state, or null when it has none (no server). */
export function routeOf(
  ctx: NavContext,
  sheet: string,
  tenantOf: (db: string) => string,
): Route | null {
  switch (ctx.type) {
    case "none":
      return null;
    case "server-admin":
      return { kind: "admin", view: ctx.view, sheet };
    case "create-database":
      return { kind: "create-database", sheet };
    case "database":
      return { kind: "database", db: ctx.dbName, tool: ctx.tool, tenant: tenantOf(ctx.dbName), sheet };
  }
}

/** Applies a route to the navigation store for the given (active) profile. */
export function applyRoute(route: Route, profileId: string, tenantOf: (db: string) => string): void {
  routerStore.sheet = route.sheet;
  if (profileId === "") return;
  const ctx = navStore.context;
  switch (route.kind) {
    case "admin":
      if (ctx.type !== "server-admin" || ctx.profileId !== profileId || ctx.view !== route.view) {
        navigateToAdmin(profileId, route.view);
      }
      return;
    case "create-database":
      if (ctx.type !== "create-database" || ctx.profileId !== profileId) {
        navigateToCreateDatabase(profileId);
      }
      return;
    case "database":
      // Names repeat across tenants: a tenant-qualified link opens the
      // database only when that tenant owns it, never a same-named one.
      if (route.tenant !== "" && tenantOf(route.db) !== route.tenant) {
        refuseTenantLink(route.tenant, route.db, profileId);
        return;
      }
      if (ctx.type === "database" && ctx.profileId === profileId && ctx.dbName === route.db) {
        if (ctx.tool !== route.tool) selectDbTool(route.tool);
      } else {
        navigateToDatabase(profileId, route.db, route.tool);
      }
      return;
  }
}

/**
 * Leaves a tenant-qualified database link that names no database of that
 * tenant on the server's Home, with the URL on Home and an error toast
 * naming what the link asked for.
 */
function refuseTenantLink(tenant: string, db: string, profileId: string): void {
  routerStore.sheet = "";
  const ctx = navStore.context;
  if (ctx.type !== "server-admin" || ctx.profileId !== profileId || ctx.view !== "dashboard") {
    navigateToAdmin(profileId, "dashboard");
  }
  history.replaceState(history.state, "", formatRoute({ kind: "admin", view: "dashboard", sheet: "" }));
  showToast("error", `No database "${db}" in tenant "${tenant}" on this server`);
}

/** The route the page was opened at, or null when the hash names none. */
export function initialRoute(): Route | null {
  return parseRoute(window.location.hash);
}

/**
 * Starts keeping the hash and the navigation store in step. Returns the
 * function that stops it.
 */
export function startRouter(opts: {
  /** The active profile, the one a route's page belongs to. */
  readonly profileId: () => string;
  /** The tenant that owns a database ("" when none or not known). */
  readonly tenantOf: (db: string) => string;
}): () => void {
  const onHashChange = (): void => {
    const route = parseRoute(window.location.hash);
    if (route !== null) applyRoute(route, opts.profileId(), opts.tenantOf);
  };
  window.addEventListener("hashchange", onHashChange);

  const stopEffect = $effect.root(() => {
    $effect(() => {
      const route = routeOf(navStore.context, routerStore.sheet, opts.tenantOf);
      if (route === null) return;
      const hash = formatRoute(route);
      const current = parseRoute(window.location.hash);
      if (current !== null && formatRoute(current) === hash) return;
      if (current === null) {
        // The first route of the page replaces the bare URL rather than
        // stacking a history entry under it.
        history.replaceState(history.state, "", hash);
      } else {
        window.location.hash = hash;
      }
    });
  });

  return () => {
    window.removeEventListener("hashchange", onHashChange);
    stopEffect();
  };
}
