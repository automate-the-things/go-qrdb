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

<!--
  DatabaseWorkspace renders the database workspace with a horizontal tab bar
  at the top and the active tool view below it. Every database exposes every
  engine; the SQL tab is shown only when SQL protocol configuration is present,
  and the Verifiable Logs tab only when the server has a log service.

  Navigation is driven through navStore.selectDbTool.
-->
<script lang="ts">
  import type { Client, DatabaseInfo } from "@qrdb/sdk";
  import { navStore, selectDbTool } from "../../stores/navigation.svelte.ts";
  import type { DbTool } from "../../stores/navigation.svelte.ts";
  import { connManagerStore } from "../../stores/connection-manager.svelte.ts";
  import { revisionSupportFingerprint, type RevisionSupportScope } from "../../lib/revisionSupportCache.ts";
  import { probeLogService } from "../../lib/logService.ts";
  import { Tabs } from "../../components/ui/index.ts";

  // Tool view components
  import KVExplorer from "./KVExplorer.svelte";
  import TransactionView from "./TransactionView.svelte";
  import WatchView from "./WatchView.svelte";
  import BatchView from "./BatchView.svelte";
  import TimeSeriesView from "./TimeSeriesView.svelte";
  import VectorView from "./VectorView.svelte";
  import RAGView from "./RAGView.svelte";
  import VlogView from "./VlogView.svelte";
  import SQLBrowserScoped from "./SQLBrowserScoped.svelte";
  import CollectionView from "./CollectionView.svelte";
  import LeaseManager from "./LeaseManager.svelte";
  import LockManager from "./LockManager.svelte";
  import IndexManager from "./IndexManager.svelte";
  import DatabaseSettingsView from "./DatabaseSettingsView.svelte";

  // ---------------------------------------------------------------------------
  // Props
  // ---------------------------------------------------------------------------

  let { client, database }: { client: Client; database: DatabaseInfo } = $props();

  // Data-engine views operate on a client scoped to this database, so every
  // KV/MVCC/transaction/batch/watch/lease/index/time-series/vector request
  // carries the X-QRDB-Database header and lands in {tenant}/{database}/.
  // Collection, SQL Browser, and Settings embed the database themselves (path-
  // based or explicit prop), so they keep the unscoped client to avoid double
  // scoping; admin/system views elsewhere also keep the unscoped client.
  const dbClient = $derived(client.databaseScoped(database.name));

  // The database the data views read (connection profile, tenant, database)
  // and the fingerprint of its store: KVExplorer remembers revision support
  // in the shared revisionSupportCache under both, so a database recreated
  // under the same name is asked again.
  const revisionScope = $derived.by(
    (): RevisionSupportScope => ({
      profileId: connManagerStore.activeProfileId,
      tenant: database.tenantId ?? "",
      database: database.name,
    }),
  );
  const revisionFingerprint = $derived(revisionSupportFingerprint(database));

  // ---------------------------------------------------------------------------
  // Tab definitions
  // ---------------------------------------------------------------------------

  interface TabDef {
    readonly id: DbTool;
    readonly label: string;
  }

  /** Tabs for every database; each database exposes every engine. */
  const DB_TABS: readonly TabDef[] = [
    { id: 'data',         label: 'Data' },
    { id: 'collections',  label: 'Collections' },
    { id: 'indexes',      label: 'Indexes' },
    { id: 'transactions', label: 'Transactions' },
    { id: 'batch',        label: 'Batch' },
    { id: 'watch',        label: 'Watch' },
    { id: 'leases',       label: 'Leases' },
    { id: 'locks',        label: 'Locks' },
    { id: 'timeseries',   label: 'Time series' },
    { id: 'vector',       label: 'Vectors' },
    { id: 'rag',          label: 'RAG' },
    { id: 'vlog',         label: 'Verifiable logs' },
  ];

  /** SQL Browser tab — injected when SQL protocols are enabled. */
  const SQL_TAB: TabDef = { id: 'sql', label: 'SQL browser' };

  /** Settings tab — always last. */
  const SETTINGS_TAB: TabDef = { id: 'db-settings', label: 'Settings' };

  // ---------------------------------------------------------------------------
  // Derived: active tool and visible tabs
  // ---------------------------------------------------------------------------

  const activeTool = $derived.by((): DbTool => {
    const ctx = navStore.context;
    if (ctx.type !== 'database') return 'data';
    return (ctx as { tool: DbTool }).tool;
  });

  const hasSql = $derived(
    (database.protocol?.mysql ?? false) || (database.protocol?.postgresql ?? false),
  );

  // Whether the server has a verifiable-log service for this database: null
  // while the probe runs, false when it answers 501 Not Implemented or, on
  // the desktop, the embedded NilServiceError. The Verifiable Logs tab and
  // its view are offered only once the probe finds the service.
  let logService = $state<boolean | null>(null);
  $effect(() => {
    const scoped = dbClient;
    let current = true;
    logService = null;
    void probeLogService(scoped).then((present) => {
      if (current) logService = present;
    });
    return () => {
      current = false;
    };
  });

  // Whether the server advertises RAG in its capabilities (ruling 1888
  // QR-12b): false hides the RAG tab. Every transport carries the flag, so
  // the web client (REST) and the desktop binding (the Go SDK's
  // CapabilitiesResponse) read the same value. null while the request runs,
  // when it fails, or when an older server sends no rag flag; then the RAG
  // view's own error reading decides.
  let ragAdvertised = $state<boolean | null>(null);
  $effect(() => {
    const admin = client.admin;
    let current = true;
    ragAdvertised = null;
    admin
      .capabilities()
      .then((caps) => {
        if (current) ragAdvertised = caps.rag ?? null;
      })
      .catch(() => {
        if (current) ragAdvertised = null;
      });
    return () => {
      current = false;
    };
  });

  const visibleTabs = $derived.by((): readonly TabDef[] => {
    const base: TabDef[] = DB_TABS.filter(
      (tab) => (tab.id !== 'vlog' || logService === true) && (tab.id !== 'rag' || ragAdvertised !== false),
    );
    if (hasSql) base.push(SQL_TAB);
    base.push(SETTINGS_TAB);
    return base;
  });

  const tabOptions = $derived(visibleTabs.map((t) => ({ value: t.id, label: t.label })));
</script>

<div class="h-full overflow-y-auto px-6 pb-6 pt-2">
  <Tabs label="Database tools" tabs={tabOptions} value={activeTool} onchange={(id) => selectDbTool(id as DbTool)}>
    {#snippet panel(tool)}
      {#if tool === 'data'}
        <KVExplorer client={dbClient} {revisionScope} {revisionFingerprint} />
      {:else if tool === 'collections'}
        <CollectionView {client} {database} />
      {:else if tool === 'indexes'}
        <IndexManager client={dbClient} />
      {:else if tool === 'transactions'}
        <TransactionView client={dbClient} />
      {:else if tool === 'batch'}
        <BatchView client={dbClient} />
      {:else if tool === 'watch'}
        <WatchView client={dbClient} />
      {:else if tool === 'leases'}
        <LeaseManager client={dbClient} />
      {:else if tool === 'locks'}
        <LockManager client={dbClient} />
      {:else if tool === 'timeseries'}
        <TimeSeriesView client={dbClient} />
      {:else if tool === 'vector'}
        <VectorView client={dbClient} />
      {:else if tool === 'rag'}
        {#if ragAdvertised === false}
          <p class="text-sm text-lichen" data-testid="rag-absent">This server has no RAG service.</p>
        {:else}
          <RAGView client={dbClient} />
        {/if}
      {:else if tool === 'vlog'}
        {#if logService === true}
          <VlogView client={dbClient} />
        {:else if logService === false}
          <p class="text-sm text-lichen" data-testid="vlog-absent">This server has no verifiable-log service.</p>
        {/if}
      {:else if tool === 'sql'}
        <SQLBrowserScoped {client} {database} />
      {:else if tool === 'db-settings'}
        <DatabaseSettingsView {client} {database} />
      {/if}
    {/snippet}
  </Tabs>
</div>
