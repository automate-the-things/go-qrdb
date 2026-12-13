<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Home (#/): whether the system is healthy, sealed and in quorum, and what
  needs a person's action. Polls every 5 seconds while open.
-->
<script lang="ts">
  import type { Client } from "@qrdb/sdk";
  import { onMount, untrack } from "svelte";
  import { CircleAlert, RefreshCw } from "@lucide/svelte";
  import { Button, Skeleton } from "../../components/ui/index.ts";
  import { connManagerStore } from "$stores/connection-manager.svelte.ts";
  import { navigateToAdmin } from "$stores/navigation.svelte.ts";
  import { openSheet, setFilter } from "../../lib/router/index.ts";
  import NeedsAction from "./NeedsAction.svelte";
  import SystemSummary from "./SystemSummary.svelte";
  import { actionItems, loadHome, type ActionItem, type HomeData } from "./homeData.ts";

  let { client }: { client: Client } = $props();

  let data = $state<HomeData | null>(null);
  let error = $state("");
  let loading = $state(true);
  let raft = $derived(connManagerStore.activeServerMode === "raft");
  let items = $derived(data === null ? [] : actionItems(data));

  /** Bumped on a profile switch so a late answer from the old server is dropped. */
  let generation = 0;
  let shownProfileId: string = untrack(() => connManagerStore.activeProfileId);
  let timer: ReturnType<typeof setInterval> | null = null;

  async function refresh(): Promise<void> {
    const gen = generation;
    try {
      const next = await loadHome(client, raft);
      if (gen !== generation) return;
      data = next;
      error = "";
    } catch (err: unknown) {
      if (gen !== generation) return;
      const msg = err instanceof Error ? err.message : String(err);
      error = `The node did not answer: ${msg}. Check the connection, then retry.`;
    } finally {
      if (gen === generation) loading = false;
    }
  }

  function retry(): void {
    loading = true;
    void refresh();
  }

  function open(item: ActionItem): void {
    setFilter(item.view, item.filter ?? "");
    navigateToAdmin(connManagerStore.activeProfileId, item.view);
    if (item.sheet !== undefined) openSheet(item.sheet);
  }

  $effect(() => {
    const id = connManagerStore.activeProfileId;
    if (id === shownProfileId) return;
    shownProfileId = id;
    untrack(() => {
      generation += 1;
      data = null;
      error = "";
      loading = true;
      void refresh();
    });
  });

  onMount(() => {
    void refresh();
    timer = setInterval(() => void refresh(), 5000);
    return () => {
      if (timer !== null) clearInterval(timer);
    };
  });
</script>

<div class="flex flex-col gap-6" data-testid="home-page">
  <header class="flex items-start justify-between gap-4">
    <div>
      <h1 class="text-2xl font-semibold">Home</h1>
      <p class="text-sm text-lichen">
        Whether the system is healthy, sealed and in quorum, and what needs you.
      </p>
    </div>
    <Button icon={RefreshCw} busy={loading} onclick={retry} data-testid="home-refresh"
      >Refresh</Button
    >
  </header>

  {#if error !== ""}
    <div
      role="alert"
      class="flex items-start gap-3 rounded-lg border border-wax px-4 py-3 text-sm"
      data-testid="home-error"
    >
      <CircleAlert class="h-5 w-5 shrink-0 text-wax" aria-hidden="true" />
      <p class="flex-1">{error}</p>
      <Button size="sm" onclick={retry} data-testid="home-retry">Retry</Button>
    </div>
  {/if}
  {#if data === null}
    {#if error === ""}<Skeleton lines={4} label="Loading home" />{/if}
  {:else}
    <NeedsAction {items} onopen={open} />
    <SystemSummary {data} {raft} />
  {/if}
</div>
