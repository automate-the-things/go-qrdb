<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  One server in the rail: its row (connect, switch to it, or fold it), and
  under it when expanded the rail groups (docs/gui/design.md): Home, Data
  (its databases), Databases, Access, Keys and seal, Cluster (raft only) and
  Operations. Data shows whenever the server is connected, with or without
  Home: a role refused the Home page leads with Data. Collapsed, the rail
  shows the same pages as icons, each named by its title.
-->
<script lang="ts">
  import type { DatabaseInfo } from "@qrdb/sdk";
  import { ChevronRight, Database, HardDrive, LogOut, Plus, Server } from "@lucide/svelte";
  import {
    navStore,
    toggleServerExpanded,
    navigateToAdmin,
    navigateToDatabase,
    navigateToCreateDatabase,
    expandServer,
    type AdminView,
  } from "../../stores/navigation.svelte.ts";
  import type {
    ConnectionProfile,
    ConnectionState,
  } from "../../stores/connection-manager.svelte.ts";
  import { railGroups } from "./nav.ts";

  interface Props {
    profile: ConnectionProfile;
    connState: ConnectionState | undefined;
    databases: readonly DatabaseInfo[];
    dbLoading?: boolean;
    isActive: boolean;
    collapsed?: boolean;
    onconnect: (profileId: string) => Promise<void>;
    ondisconnect: (profileId: string) => Promise<void>;
    onactivate: (profileId: string) => Promise<void>;
    /** Called after any navigation, so the drawer can close. */
    onnavigate?: () => void;
  }

  let {
    profile,
    connState,
    databases,
    dbLoading = false,
    isActive,
    collapsed = false,
    onconnect,
    ondisconnect,
    onactivate,
    onnavigate,
  }: Props = $props();

  const isExpanded = $derived(navStore.expandedServers.has(profile.id));
  const isConnected = $derived(connState?.status === "connected");
  const isSealed = $derived(connState?.status === "sealed");
  const isConnecting = $derived(connState?.status === "connecting");
  const ProfileIcon = $derived(profile.type === "embedded" ? HardDrive : Server);
  const groups = $derived(
    railGroups(profile.id, profile.serverMode ?? "standalone", profile.type),
  );
  // Data sits after Home; a role refused the Home page (the dashboard probe)
  // still reaches its databases, so Data then leads the groups.
  const hasHome = $derived(groups.some((g) => g.id === "home"));

  const statusTone = $derived.by((): string => {
    switch (connState?.status) {
      case "connected":
        return "bg-verdigris";
      case "sealed":
      case "needs-init":
        return "bg-brass";
      case "connecting":
        return "bg-lichen animate-pulse";
      default:
        return "bg-pewter";
    }
  });

  const activeView = $derived.by((): AdminView | null => {
    const ctx = navStore.context;
    return ctx.type === "server-admin" && ctx.profileId === profile.id ? ctx.view : null;
  });
  const activeDb = $derived.by((): string | null => {
    const ctx = navStore.context;
    return ctx.type === "database" && ctx.profileId === profile.id ? ctx.dbName : null;
  });

  async function onServerClick(): Promise<void> {
    if (isConnected) {
      if (!isActive) {
        await onactivate(profile.id);
        // The switch already landed on this server's Home: a page opened
        // there while it activated stays open, and a later switch to another
        // server is not undone.
        const ctx = navStore.context;
        if (isActive && (ctx.type === "none" || ctx.profileId !== profile.id)) {
          navigateToAdmin(profile.id, "dashboard");
        }
        expandServer(profile.id);
        onnavigate?.();
      } else {
        toggleServerExpanded(profile.id);
      }
    } else if (!isConnecting) {
      await onconnect(profile.id);
    }
  }

  function go(view: AdminView): void {
    navigateToAdmin(profile.id, view);
    onnavigate?.();
  }

  function openDb(name: string): void {
    navigateToDatabase(profile.id, name);
    onnavigate?.();
  }

  function newDb(): void {
    navigateToCreateDatabase(profile.id);
    onnavigate?.();
  }

  const itemClass = (selected: boolean): string =>
    `relative flex w-full items-center gap-2 rounded-sm px-2 py-1.5 text-sm transition-colors duration-(--motion-state) ${
      collapsed ? "justify-center" : ""
    } ${
      selected
        ? "bg-bone/8 text-bone before:absolute before:inset-y-1 before:left-0 before:w-0.5 before:rounded-full before:bg-verdigris"
        : "text-lichen hover:bg-bone/5 hover:text-bone"
    }`;
</script>

<button
  type="button"
  class="relative flex w-full items-center gap-2 rounded-sm px-2 py-1.5 text-sm font-medium transition-colors duration-(--motion-state)
    {isActive && isConnected ? 'text-bone' : 'text-lichen hover:bg-bone/5 hover:text-bone'}"
  class:justify-center={collapsed}
  onclick={onServerClick}
  title={collapsed ? profile.name : undefined}
  aria-expanded={isConnected || isSealed ? isExpanded : undefined}
>
  {#if !collapsed}
    <ChevronRight
      class="size-3 shrink-0 text-lichen transition-transform duration-(--motion-state) {isExpanded
        ? 'rotate-90'
        : ''}"
      aria-hidden="true"
    />
  {/if}
  <ProfileIcon class="size-4 shrink-0" aria-hidden="true" />
  {#if !collapsed}
    <span class="flex-1 truncate text-left">{profile.name}</span>
  {/if}
  <span
    class="size-1.5 shrink-0 rounded-full {statusTone} {collapsed
      ? 'absolute right-1.5 bottom-1'
      : ''}"
    aria-hidden="true"
  ></span>
</button>

{#if isExpanded}
  <div class={collapsed ? "mt-1 flex flex-col gap-0.5" : "mt-1 mb-2 flex flex-col gap-3 pl-2"}>
    {#if isConnected || isSealed}
      {#if isConnected && !hasHome}
        {@render data()}
      {/if}
      {#each groups as group, gi (group.id)}
        <div role="group" aria-label={group.title} class="flex flex-col gap-0.5">
          {#if !collapsed}
            <span class="px-2 pb-0.5 text-xs font-medium text-lichen">{group.title}</span>
          {:else if gi > 0}
            <span class="mx-2 my-1 border-t border-pewter" aria-hidden="true"></span>
          {/if}
          {#each group.items as item (item.view)}
            {@const Icon = item.icon}
            <button
              type="button"
              class={itemClass(activeView === item.view)}
              onclick={() => go(item.view)}
              title={item.label}
              aria-current={activeView === item.view ? "page" : undefined}
            >
              <Icon class="size-4 shrink-0" aria-hidden="true" />
              {#if !collapsed}<span class="flex-1 truncate text-left">{item.label}</span>{/if}
            </button>
          {/each}
        </div>
        {#if group.id === "home" && isConnected}
          {@render data()}
        {/if}
      {/each}
    {/if}

    {#if isConnected}
      <button
        type="button"
        class="{itemClass(false)} hover:text-wax-fg"
        onclick={() => void ondisconnect(profile.id)}
        title="Disconnect"
      >
        <LogOut class="size-4 shrink-0" aria-hidden="true" />
        {#if !collapsed}<span>Disconnect</span>{/if}
      </button>
    {:else if !isSealed}
      <button
        type="button"
        class={itemClass(false)}
        onclick={() => void onconnect(profile.id)}
        disabled={isConnecting}
      >
        {#if !collapsed}<span>Connect</span>{:else}<span class="sr-only">Connect</span>{/if}
      </button>
    {/if}
  </div>
{/if}

{#snippet data()}
  <div role="group" aria-label="Data" class="flex flex-col gap-0.5">
    {#if !collapsed}
      <span class="px-2 pb-0.5 text-xs font-medium text-lichen">Data</span>
    {:else}
      <span class="mx-2 my-1 border-t border-pewter" aria-hidden="true"></span>
    {/if}
    {#if isActive && dbLoading}
      <span class="px-2 py-1.5 text-xs text-lichen" role="status">Loading databases</span>
    {:else if databases.length === 0}
      {#if !collapsed}<p class="px-2 py-1.5 text-xs text-lichen">No databases.</p>{/if}
    {:else}
      {#each databases as db (db.name)}
        <button
          type="button"
          class={itemClass(activeDb === db.name)}
          onclick={() => openDb(db.name)}
          title={db.name}
          aria-current={activeDb === db.name ? "page" : undefined}
        >
          <Database class="size-4 shrink-0" aria-hidden="true" />
          {#if !collapsed}<span class="flex-1 truncate text-left font-mono text-xs">{db.name}</span>{/if}
        </button>
      {/each}
    {/if}
    {#if isActive}
      <button type="button" class={itemClass(false)} onclick={newDb} title="New Database">
        <Plus class="size-4 shrink-0" aria-hidden="true" />
        {#if !collapsed}<span>New Database</span>{/if}
      </button>
    {/if}
  </div>
{/snippet}
