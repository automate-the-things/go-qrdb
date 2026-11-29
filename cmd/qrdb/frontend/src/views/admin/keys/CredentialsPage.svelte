<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Credentials (#/keys/credentials): the named credentials the server stores,
  with their versions. A row opens the credential in a sheet
  (?sheet=credential:<name>); "New credential" opens its own sheet
  (?sheet=new-credential). The page owns the list and the strategy.
-->
<script lang="ts">
  import type { Client } from "@qrdb/sdk";
  import { KeySquare, Plus, RefreshCw } from "@lucide/svelte";
  import { onMount } from "svelte";
  import { Button, EmptyState, Skeleton, StatusDot, Table } from "../../../components/ui/index.ts";
  import type { Column } from "../../../components/ui/types.ts";
  import { closeSheet, openSheet, routerStore } from "../../../lib/router/router.svelte.ts";
  import { showToast } from "$stores/toast.svelte.ts";
  import CredentialSheet from "./CredentialSheet.svelte";
  import NewCredentialSheet from "./NewCredentialSheet.svelte";

  let { client }: { client: Client } = $props();

  const NEW_SHEET = "new-credential";
  const ITEM_PREFIX = "credential:";

  interface Row {
    readonly name: string;
  }

  let names = $state<string[]>([]);
  const rows = $derived<Row[]>(names.map((name) => ({ name })));
  let loading = $state(true);
  let strategy = $state("");

  const columns: Column<Row>[] = [{ id: "name", label: "Name", mono: true, sortable: true }];

  /** The credential the URL names, or "" when no credential sheet is open. */
  const selected = $derived(
    routerStore.sheet.startsWith(ITEM_PREFIX)
      ? routerStore.sheet.slice(ITEM_PREFIX.length)
      : "",
  );

  async function load(): Promise<void> {
    loading = true;
    try {
      names = await client.credentials.list();
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : "The credentials could not be read");
    } finally {
      loading = false;
    }
  }

  async function loadStrategy(): Promise<void> {
    try {
      strategy = await client.credentials.strategy();
    } catch {
      strategy = "";
    }
  }

  async function created(name: string): Promise<void> {
    await load();
    openSheet(`${ITEM_PREFIX}${name}`);
  }

  async function deleted(): Promise<void> {
    closeSheet();
    await load();
  }

  onMount(() => {
    void load();
    void loadStrategy();
  });
</script>

<div class="flex flex-col gap-6" data-testid="credentials-page">
  <header class="flex flex-wrap items-start justify-between gap-4">
    <div class="flex flex-col gap-1">
      <h1 class="text-xl font-semibold text-bone">Credentials</h1>
      <p class="max-w-[80ch] text-sm text-lichen">
        Named credentials the server stores under the barrier, each with its version history and rotation.
      </p>
    </div>
    <div class="flex flex-wrap items-center gap-2">
      {#if strategy !== ""}
        <span data-testid="credentials-strategy"><StatusDot tone="info" label="Strategy: {strategy}" /></span>
      {/if}
      <Button variant="ghost" size="sm" icon={RefreshCw} disabled={loading} onclick={() => void load()} data-testid="credentials-refresh">
        Refresh
      </Button>
      <Button variant="primary" size="sm" icon={Plus} onclick={() => openSheet(NEW_SHEET)} data-testid="new-credential-btn">
        New credential
      </Button>
    </div>
  </header>

  {#if loading && names.length === 0}
    <Skeleton lines={4} label="Reading the credentials" />
  {:else}
    <Table
      {columns}
      {rows}
      rowkey={(r) => r.name}
      caption="Credentials"
      filterable
      filterLabel="Filter credentials"
      pageSize={15}
      onrowclick={(r) => openSheet(`${ITEM_PREFIX}${r.name}`)}
      data-testid="credentials-table"
    >
      {#snippet empty()}
        <EmptyState
          icon={KeySquare}
          title="No credentials yet"
          description="Store a credential to keep it under the barrier, versioned."
          actionLabel="New credential"
          onaction={() => openSheet(NEW_SHEET)}
        />
      {/snippet}
    </Table>
  {/if}
</div>

<NewCredentialSheet {client} open={routerStore.sheet === NEW_SHEET} onclose={closeSheet} oncreated={created} />
<CredentialSheet {client} name={selected} open={selected !== ""} onclose={closeSheet} ondeleted={deleted} />
