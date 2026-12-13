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

  SQL browser: the query editor, the results grid and this session's query
  history for one database.
-->
<script lang="ts">
  import type { Client, DatabaseInfo, SQLQueryResult } from "@qrdb/sdk";
  import { sqlCell } from "@qrdb/sdk";
  import { Clock, Play, RotateCcw } from "@lucide/svelte";
  import { Button, Table, Tabs } from "../../components/ui/index.ts";
  import type { Column } from "../../components/ui/index.ts";
  import { showToast } from "$stores/toast.svelte.ts";
  import SQLSchemaPanel from "./SQLSchemaPanel.svelte";
  import SQLPrivilegesPanel from "./SQLPrivilegesPanel.svelte";

  let { client, database }: { client: Client; database: DatabaseInfo } = $props();

  const DEFAULT_QUERY = "SELECT * FROM kv";
  const HISTORY_LIMIT = 20;

  /** One result row: its position, and its cells in result.columns order. */
  type ResultRow = { readonly index: number; readonly cells: readonly unknown[] };

  let query = $state(DEFAULT_QUERY);
  let result = $state<SQLQueryResult | null>(null);
  let queryError = $state<string | null>(null);
  let executing = $state(false);
  let queryHistory: string[] = $state([]);
  let section = $state("query");
  const sections = [
    { value: "query", label: "Query" },
    { value: "schema", label: "Schema" },
    { value: "privileges", label: "Privileges" },
  ];

  const resultColumns: Column<ResultRow>[] = $derived(
    // A query may return the same name twice (SELECT key, key): key by ordinal.
    (result === null ? [] : result.columns).map((col, i) => ({
      id: `c${i}`,
      label: col,
      sortable: true,
      mono: true,
      value: (r: ResultRow) => cellText(r.cells[i]),
    })),
  );
  // Bookkeeping stays outside the result fields, so a column named like it renders.
  const resultRows: ResultRow[] = $derived.by(() => {
    const r = result;
    if (r === null) return [];
    return r.rows.map((row, index) => ({ index, cells: r.columns.map((c) => sqlCell(row, c)) }));
  });

  function cellText(v: unknown): string {
    if (v === null || v === undefined) return "";
    return typeof v === "object" ? JSON.stringify(v) : String(v);
  }

  // Each query, and each change of database, takes the next generation. A
  // query applies its success, failure and completion only while its
  // generation is still the current one, so a query still pending when the
  // user moves to another database never fills that database's session.
  let generation = 0;

  // A different database starts a fresh session.
  $effect(() => {
    void database.name;
    generation += 1;
    query = DEFAULT_QUERY;
    result = null;
    queryError = null;
    queryHistory = [];
    executing = false;
  });

  async function executeQuery(): Promise<void> {
    const q = query.trim();
    if (q === "") return;
    generation += 1;
    const mine = generation;
    executing = true;
    queryError = null;
    result = null;
    try {
      const answer = await client.sql.query(query, database.name);
      if (mine !== generation) return;
      result = answer;
      if (!queryHistory.includes(q)) queryHistory = [q, ...queryHistory.slice(0, HISTORY_LIMIT - 1)];
    } catch (err: unknown) {
      if (mine !== generation) return;
      queryError = err instanceof Error ? err.message : "Query failed";
      showToast("error", queryError);
    } finally {
      if (mine === generation) executing = false;
    }
  }

  function handleKeydown(event: KeyboardEvent): void {
    if ((event.ctrlKey || event.metaKey) && event.key === "Enter") {
      event.preventDefault();
      void executeQuery();
    }
  }

  function clearResults(): void {
    generation += 1;
    result = null;
    queryError = null;
  }
</script>

<div class="flex flex-col gap-6">
  <header class="flex flex-wrap items-start justify-between gap-4">
    <div>
      <h1 class="text-2xl font-semibold text-bone">SQL browser</h1>
      <p class="mt-1 text-sm text-lichen">Query the database with SQL; keys and values are the kv table.</p>
    </div>
    <div class="flex items-center gap-3">
      <span
        class="rounded-full border border-pewter px-2 py-0.5 font-mono text-xs text-bone"
        data-testid="sql-database">{database.name}</span
      >
      <Button
        variant="ghost"
        icon={RotateCcw}
        disabled={executing || (result === null && queryError === null)}
        onclick={clearResults}>Clear</Button
      >
    </div>
  </header>

  <Tabs label="SQL sections" tabs={sections} bind:value={section}>
    {#snippet panel(id)}
      {#if id === "schema"}
        <div class="pt-4"><SQLSchemaPanel {client} database={database.name} /></div>
      {:else if id === "privileges"}
        <div class="pt-4"><SQLPrivilegesPanel {client} database={database.name} /></div>
      {:else}
        <div class="flex flex-col gap-6 pt-4">
          <section class="rounded-lg border border-pewter bg-felt p-4" aria-labelledby="sql-editor-h">
            <div class="flex items-center justify-between gap-4">
              <h2 id="sql-editor-h" class="text-base font-semibold text-bone">
                <label for="sql-query">Query</label>
              </h2>
              <Button
                variant="primary"
                icon={Play}
                busy={executing}
                disabled={executing || query.trim() === ""}
                onclick={() => void executeQuery()}>Execute</Button
              >
            </div>
            <textarea
              id="sql-query"
              class="mt-3 min-h-32 w-full rounded-sm border border-outline bg-basalt p-3 font-mono text-sm text-bone placeholder:text-lichen hover:border-lichen focus-visible:border-verdigris disabled:cursor-not-allowed disabled:opacity-50"
              placeholder="Enter SQL query..."
              spellcheck="false"
              bind:value={query}
              onkeydown={handleKeydown}
              disabled={executing}
            ></textarea>
            <p class="mt-1 text-xs text-lichen">Ctrl+Enter to execute</p>
          </section>

          {#if queryError !== null}
            <p
              role="alert"
              class="rounded-lg border border-wax bg-felt p-4 font-mono text-sm text-bone"
              data-testid="sql-error"
            >
              {queryError}
            </p>
          {/if}

          {#if result !== null}
            <section class="flex flex-col gap-2" aria-label="Query results">
              <div
                class="flex items-center gap-3 text-xs text-lichen tabular-nums"
                data-testid="sql-result-meta"
              >
                <span>{result.rowCount} row{result.rowCount !== 1 ? "s" : ""}</span>
                {#if result.duration}
                  <span class="flex items-center gap-1"
                    ><Clock class="h-3 w-3" aria-hidden="true" />{result.duration}</span
                  >
                {/if}
              </div>
              <Table
                caption="Results"
                columns={resultColumns}
                rows={resultRows}
                rowkey={(r) => String(r.index)}
                pageSize={50}
                data-testid="sql-results"
              >
                {#snippet empty()}<p class="p-6 text-center text-sm text-lichen">Query returned no rows.</p>{/snippet}
              </Table>
            </section>
          {/if}

          {#if queryHistory.length > 0}
            <details class="rounded-lg border border-pewter bg-felt p-4" data-testid="sql-history">
              <summary class="flex cursor-pointer items-center gap-2 text-sm font-semibold text-bone">
                <Clock class="h-4 w-4" aria-hidden="true" />Query history ({queryHistory.length})
              </summary>
              <ul class="mt-3 flex flex-col gap-1">
                {#each queryHistory as historyQuery (historyQuery)}
                  <li>
                    <Button
                      variant="ghost"
                      size="sm"
                      class="w-full justify-start truncate font-mono"
                      onclick={() => (query = historyQuery)}
                    >
                      {historyQuery}
                    </Button>
                  </li>
                {/each}
              </ul>
            </details>
          {/if}
        </div>
      {/if}
    {/snippet}
  </Tabs>
</div>
