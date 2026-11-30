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

/** The page a navigation state shows, apart from its sheet ("" for none). */
function pageKey(ctx: NavContext): string {
  switch (ctx.type) {
    case "none":
      return "";
    case "server-admin":
      return `admin:${ctx.profileId}:${ctx.view}`;
    case "create-database":
      return `create-database:${ctx.profileId}`;
    case "database":
      return `database:${ctx.profileId}:${ctx.dbName}:${ctx.tool}`;
  }
}

/** The page a route shows on the given profile, as {@link pageKey} names it. */
function routePageKey(route: Route, profileId: string): string {
  switch (route.kind) {
    case "admin":
      return `admin:${profileId}:${route.view}`;
    case "create-database":
      return `create-database:${profileId}`;
    case "database":
      return `database:${profileId}:${route.db}:${route.tool}`;
  }
}

/**
 * The page sheet, with the page it was opened over. A sheet belongs to its
 * page: on any other page it reads as none, and the router clears it, so a
 * user sheet never carries to Roles and ?sheet=new never opens another
 * page's create form.
 */
const pageSheet: { name: string; page: string } = $state({ name: "", page: "" });

/** The shell's seal sheet: global, apart from any page's sheet. */
const sealSheet: { open: boolean } = $state({ open: false });

/**
 * The sheet open over the current page ("" when none), and whether the
 * shell's seal sheet is open.
 */
export const routerStore: { readonly sheet: string; readonly seal: boolean } = {
  get sheet(): string {
    return pageSheet.page === pageKey(navStore.context) ? pageSheet.name : "";
  },
  get seal(): boolean {
    return sealSheet.open;
  },
};

/** Opens a named sheet over the current page; its URL gains ?sheet=<name>. */
export function openSheet(name: string): void {
  pageSheet.name = name;
  pageSheet.page = pageKey(navStore.context);
}

/** Closes the open page sheet. */
export function closeSheet(): void {
  pageSheet.name = "";
}

/** Opens the shell's seal sheet; its URL gains ?seal=1. */
export function openSealSheet(): void {
  sealSheet.open = true;
}

/** Closes the shell's seal sheet. */
export function closeSealSheet(): void {
  sealSheet.open = false;
}

/** The route of a navigation state, or null when it has none (no server). */
export function routeOf(
  ctx: NavContext,
  sheet: string,
  tenantOf: (db: string) => string,
  seal = false,
): Route | null {
  const s = seal ? { seal: true } : {};
  switch (ctx.type) {
    case "none":
      return null;
    case "server-admin":
      return { kind: "admin", view: ctx.view, sheet, ...s };
    case "create-database":
      return { kind: "create-database", sheet, ...s };
    case "database":
      return { kind: "database", db: ctx.dbName, tool: ctx.tool, tenant: tenantOf(ctx.dbName), sheet, ...s };
  }
}

/** Applies a route to the navigation store for the given (active) profile. */
export function applyRoute(route: Route, profileId: string): void {
  // The route's sheet belongs to the route's page, which the navigation
  // below shows.
  pageSheet.name = route.sheet;
  pageSheet.page = routePageKey(route, profileId);
  sealSheet.open = route.seal === true;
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
      if (ctx.type === "database" && ctx.profileId === profileId && ctx.dbName === route.db) {
        if (ctx.tool !== route.tool) selectDbTool(route.tool);
      } else {
        navigateToDatabase(profileId, route.db, route.tool);
      }
      return;
  }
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
    if (route !== null) applyRoute(route, opts.profileId());
  };
  window.addEventListener("hashchange", onHashChange);

  const stopEffect = $effect.root(() => {
    $effect(() => {
      // A page change drops the sheet of the page left behind, so coming
      // back to that page does not reopen it.
      if (pageSheet.name !== "" && pageSheet.page !== pageKey(navStore.context)) pageSheet.name = "";
      const route = routeOf(navStore.context, routerStore.sheet, opts.tenantOf, routerStore.seal);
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
