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
  type AdminView,
  type NavContext,
} from "../../stores/navigation.svelte.ts";
import { formatRoute, parseRoute, type Route } from "./routes.ts";

/** The sheet open over the page ("" when none). */
export const routerStore: { sheet: string } = $state({ sheet: "" });

/** Opens a named sheet over the current page; its URL gains ?sheet=<name>. */
export function openSheet(name: string): void {
  routerStore.sheet = name;
}

/**
 * Set by closeSheetReplace; read and cleared by the router's next hash
 * write. Not reactive: it only qualifies the write the sheet change itself
 * triggers.
 */
let replaceNextWrite = false;

/**
 * Closes the open sheet. This is the user's own close: it pushes a history
 * entry, so Back reopens the sheet.
 */
export function closeSheet(): void {
  routerStore.sheet = "";
}

/**
 * Closes the open sheet for the page itself, when the sheet's subject is
 * gone (a filter dropped it): the sheet's history entry is replaced rather
 * than a new one pushed, so Back does not return to a sheet that would close
 * again at once.
 */
export function closeSheetReplace(): void {
  if (routerStore.sheet === "") return;
  replaceNextWrite = true;
  routerStore.sheet = "";
}

/**
 * The list filter of an admin page (?filter=<value>), and the page it
 * belongs to: the filter is part of that page's URL only, so it never
 * follows a navigation to another page ("" when none).
 */
export const routerFilter: { view: AdminView | ""; value: string } = $state({
  view: "",
  value: "",
});

/** Sets the list filter of an admin page; "" clears it. */
export function setFilter(view: AdminView, value: string): void {
  routerFilter.view = view;
  routerFilter.value = value;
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
    case "server-admin": {
      const filter = routerFilter.view === ctx.view ? routerFilter.value : "";
      return filter !== ""
        ? { kind: "admin", view: ctx.view, filter, sheet }
        : { kind: "admin", view: ctx.view, sheet };
    }
    case "create-database":
      return { kind: "create-database", sheet };
    case "database":
      return {
        kind: "database",
        db: ctx.dbName,
        tool: ctx.tool,
        tenant: tenantOf(ctx.dbName),
        sheet,
      };
  }
}

/** Applies a route to the navigation store for the given (active) profile. */
export function applyRoute(route: Route, profileId: string): void {
  routerStore.sheet = route.sheet;
  if (profileId === "") return;
  const ctx = navStore.context;
  switch (route.kind) {
    case "admin":
      setFilter(route.view, route.filter ?? "");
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
      const route = routeOf(navStore.context, routerStore.sheet, opts.tenantOf);
      const replace = replaceNextWrite;
      replaceNextWrite = false;
      if (route === null) return;
      const hash = formatRoute(route);
      const current = parseRoute(window.location.hash);
      if (current !== null && formatRoute(current) === hash) return;
      if (current === null || replace) {
        // The first route of the page replaces the bare URL rather than
        // stacking a history entry under it; a page's own sheet close
        // (closeSheetReplace) replaces the sheet's entry.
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
