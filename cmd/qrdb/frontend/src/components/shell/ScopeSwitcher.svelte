<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  ScopeSwitcher: the context bar's breadcrumb, which is also how the scope
  changes (docs/gui/design.md, Context bar). Server, then tenant, then
  database, then the page. The server and database crumbs are menus: pick
  another server or database there.
-->
<script lang="ts">
  import type { DatabaseInfo } from "@qrdb/sdk";
  import { Database, Server } from "@lucide/svelte";
  import Menu from "../ui/Menu.svelte";
  import type { MenuItem } from "../ui/types.ts";
  import {
    ADMIN_VIEW_LABELS,
    DB_TOOL_LABELS,
    navStore,
    navigateToDatabase,
  } from "../../stores/navigation.svelte.ts";
  import { connManagerStore } from "../../stores/connection-manager.svelte.ts";
  import { databaseStore } from "../../stores/database.svelte.ts";

  let {
    onswitchserver,
  }: {
    /** Makes another server the active one (connecting it first if need be). */
    onswitchserver: (profileId: string) => void;
  } = $props();

  const activeProfile = $derived(
    connManagerStore.profiles.find((p) => p.id === connManagerStore.activeProfileId),
  );

  const db = $derived.by((): DatabaseInfo | { name: string; tenantId?: string } | null => {
    const ctx = navStore.context;
    if (ctx.type !== "database") return null;
    return databaseStore.databases.find((d) => d.name === ctx.dbName) ?? { name: ctx.dbName };
  });

  const page = $derived.by((): string => {
    const ctx = navStore.context;
    switch (ctx.type) {
      case "none":
        return "";
      case "server-admin":
        return ADMIN_VIEW_LABELS[ctx.view];
      case "database":
        return DB_TOOL_LABELS[ctx.tool];
      case "create-database":
        return "New Database";
    }
  });

  const serverItems: MenuItem[] = $derived(
    connManagerStore.profiles.map((p) => ({
      id: p.id,
      label: p.id === connManagerStore.activeProfileId ? `${p.name} (current)` : p.name,
      icon: Server,
      disabled: p.id === connManagerStore.activeProfileId,
      onselect: () => onswitchserver(p.id),
    })),
  );

  const dbItems: MenuItem[] = $derived(
    databaseStore.databases.map((d) => ({
      id: d.name,
      label: d.tenantId ? `${d.name} (tenant ${d.tenantId})` : d.name,
      icon: Database,
      onselect: () => navigateToDatabase(connManagerStore.activeProfileId, d.name),
    })),
  );
</script>

<nav aria-label="Scope" class="breadcrumbs min-w-0 py-0 text-sm" data-testid="scope-switcher">
  <ul>
    {#if activeProfile === undefined}
      <li class="text-lichen">QRDB</li>
    {:else}
      <li>
        {#if serverItems.length > 1}
          <Menu
            items={serverItems}
            label={activeProfile.name}
            icon={Server}
            showLabel
            align="start"
            data-testid="scope-server"
          />
        {:else}
          <span class="text-lichen">{activeProfile.name}</span>
        {/if}
      </li>
      {#if db?.tenantId}
        <li class="text-lichen" data-testid="scope-tenant">tenant {db.tenantId}</li>
      {/if}
      {#if db !== null}
        <li>
          <Menu
            items={dbItems}
            label={db.name}
            icon={Database}
            showLabel
            align="start"
            data-testid="scope-database"
          />
        </li>
      {/if}
      {#if page !== ""}
        <li class="font-medium text-bone" aria-current="page">{page}</li>
      {/if}
    {/if}
  </ul>
</nav>
