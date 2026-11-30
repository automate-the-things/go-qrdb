<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->
<script lang="ts">
  import type { Client, DatabaseInfo } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { Database, Plus, RefreshCw } from "@lucide/svelte";
  import { Button, EmptyState, StatusDot, Table } from "../../components/ui/index.ts";
  import type { Column, Tone } from "../../components/ui/index.ts";
  import { closeSheet, openSheet, routerStore } from "../../lib/router/index.ts";
  import { showToast } from "$stores/toast.svelte.ts";
  import { connManagerStore } from "$stores/connection-manager.svelte.ts";
  import { navigateToCreateDatabase } from "$stores/navigation.svelte.ts";
  import DatabaseDetail from "./DatabaseDetail.svelte";

  let { client }: { client: Client } = $props();

  // Deep link: ?sheet=database-<name> opens one database's page. Create
  // opens the database wizard, the one way to create a database.
  const DATABASE_SHEET = "database-";

  const STATUS_TONES: Record<string, Tone> = { open: "ok", closed: "warn", error: "danger" };

  let databases: DatabaseInfo[] = $state([]);
  let loading = $state(true);

  const detailName = $derived(
    routerStore.sheet.startsWith(DATABASE_SHEET) ? routerStore.sheet.slice(DATABASE_SHEET.length) : null,
  );

  const columns: Column<DatabaseInfo>[] = [
    { id: "name", label: "Name", sortable: true, mono: true, value: (d) => d.name },
    { id: "backend", label: "Backend", sortable: true, value: (d) => d.backend },
    { id: "status", label: "Status", sortable: true, value: (d) => d.status },
  ];

  async function fetchDatabases(): Promise<void> {
    loading = true;
    try {
      databases = [...(await client.database.list())];
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : "Failed to fetch databases");
    } finally {
      loading = false;
    }
  }

  function back(): void {
    closeSheet();
    void fetchDatabases();
  }

  onMount(() => {
    void fetchDatabases();
  });
</script>

{#if detailName !== null}
  <!-- Keyed by name: a hash move from one database's sheet to another's
       mounts a fresh detail, so its reads and saves target the new one. -->
  {#key detailName}
    <DatabaseDetail {client} databaseName={detailName} onBack={back} />
  {/key}
{:else}
  <div class="flex flex-col gap-6">
    <header class="flex flex-wrap items-start justify-between gap-4">
      <div>
        <h1 class="text-2xl font-semibold text-bone">Databases</h1>
        <p class="mt-1 text-sm text-lichen">Create, manage and monitor the databases on this server.</p>
      </div>
      <div class="flex items-center gap-3">
        <Button icon={RefreshCw} busy={loading} onclick={() => void fetchDatabases()}>Refresh</Button>
        <Button variant="primary" icon={Plus} onclick={() => navigateToCreateDatabase(connManagerStore.activeProfileId)}>Create database</Button>
      </div>
    </header>

    <Table
      caption="Databases"
      {columns}
      rows={databases}
      rowkey={(d) => d.name}
      pageSize={25}
      onrowclick={(d) => openSheet(`${DATABASE_SHEET}${d.name}`)}
      data-testid="database-table"
    >
      {#snippet cell(d, col)}
        {#if col.id === "status"}
          <StatusDot tone={STATUS_TONES[d.status] ?? "info"} label={d.status} />
        {:else if col.id === "name"}
          <span class="font-mono">{d.name}</span>
        {:else}
          {d.backend}
        {/if}
      {/snippet}
      {#snippet empty()}
        {#if !loading}
          <EmptyState
            icon={Database}
            title="No databases"
            description="Create a database to store keys, documents, time series or vectors."
          />
        {/if}
      {/snippet}
    </Table>
  </div>
{/if}
