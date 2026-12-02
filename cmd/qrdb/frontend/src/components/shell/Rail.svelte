<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  The rail (docs/gui/design.md, Shell): 232px, collapsible to 56px icons.
  It lists the servers; the expanded one carries the rail groups (see
  RailServer). Below 900px it becomes a drawer over the page, opened from the
  context bar and closed by a navigation, the scrim or Escape.
-->
<script lang="ts">
  import type { DatabaseInfo } from "@qrdb/sdk";
  import { Plus } from "@lucide/svelte";
  import { navStore } from "../../stores/navigation.svelte.ts";
  import { connManagerStore } from "../../stores/connection-manager.svelte.ts";
  import { databaseStore } from "../../stores/database.svelte.ts";
  import RailServer from "./RailServer.svelte";

  interface Props {
    /** Database lists of the servers other than the active one. */
    perServerDatabases: ReadonlyMap<string, readonly DatabaseInfo[]>;
    onconnect: (profileId: string) => Promise<void>;
    ondisconnect: (profileId: string) => Promise<void>;
    onactivate: (profileId: string) => Promise<void>;
    onaddserver: () => void;
    /** Below 900px: whether the drawer is open. */
    drawerOpen?: boolean;
    /** Below 900px: whether the rail is a drawer. */
    narrow: boolean;
  }

  let {
    perServerDatabases,
    onconnect,
    ondisconnect,
    onactivate,
    onaddserver,
    drawerOpen = $bindable(false),
    narrow,
  }: Props = $props();

  const collapsed = $derived(navStore.sidebarCollapsed && !narrow);

  function databasesFor(profileId: string): readonly DatabaseInfo[] {
    return profileId === connManagerStore.activeProfileId
      ? databaseStore.databases
      : (perServerDatabases.get(profileId) ?? []);
  }

  function closeDrawer(): void {
    drawerOpen = false;
  }

  function onkeydown(event: KeyboardEvent): void {
    if (narrow && drawerOpen && event.key === "Escape") closeDrawer();
  }
</script>

<svelte:window {onkeydown} />

{#if narrow && drawerOpen}
  <button
    type="button"
    class="fixed inset-0 z-30 bg-(--scrim)"
    aria-label="Close navigation"
    onclick={closeDrawer}
  ></button>
{/if}

<aside
  id="rail"
  aria-label="Navigation"
  class="flex shrink-0 flex-col overflow-y-auto border-r border-pewter bg-felt transition-[width,translate] duration-(--motion-sheet)
    {collapsed ? 'w-14' : 'w-(--rail-width)'}
    {narrow ? 'fixed inset-y-0 left-0 z-40 shadow-lg' : ''}
    {narrow && !drawerOpen ? '-translate-x-full invisible' : ''}"
  data-testid="rail"
>
  <nav aria-label="Servers" class="flex flex-1 flex-col gap-0.5 p-2">
    {#if !collapsed}
      <div class="mt-1 mb-2 flex items-center justify-between px-2">
        <span class="text-xs font-medium text-lichen">Servers</span>
        <button
          type="button"
          class="grid size-6 place-items-center rounded-sm text-lichen hover:bg-bone/5 hover:text-bone"
          onclick={onaddserver}
          title="Add server"
          aria-label="Add server"
        >
          <Plus class="size-3.5" aria-hidden="true" />
        </button>
      </div>
    {/if}

    {#if connManagerStore.loading}
      <span class="px-2 py-3 text-xs text-lichen" role="status">Loading servers</span>
    {:else if connManagerStore.profiles.length === 0}
      {#if !collapsed}
        <p class="px-2 py-2 text-xs text-lichen">No servers configured.</p>
      {/if}
    {:else}
      {#each connManagerStore.profiles as profile (profile.id)}
        <div class="relative">
          <RailServer
            {profile}
            connState={connManagerStore.states.get(profile.id)}
            databases={databasesFor(profile.id)}
            dbLoading={databaseStore.loading}
            isActive={profile.id === connManagerStore.activeProfileId}
            {collapsed}
            {onconnect}
            {ondisconnect}
            {onactivate}
            onnavigate={closeDrawer}
          />
        </div>
      {/each}
    {/if}

    {#if collapsed}
      <div class="mt-2 border-t border-pewter pt-2">
        <button
          type="button"
          class="flex w-full items-center justify-center rounded-sm px-2 py-2 text-lichen hover:bg-bone/5 hover:text-bone"
          onclick={onaddserver}
          title="Add server"
          aria-label="Add server"
        >
          <Plus class="size-4" aria-hidden="true" />
        </button>
      </div>
    {/if}
  </nav>
</aside>
