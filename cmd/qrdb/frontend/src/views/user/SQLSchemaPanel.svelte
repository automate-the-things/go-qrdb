<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  SQLSchemaPanel: the database's tables, and for the selected table its
  columns and indexes, read through the SQL engine (SHOW FULL TABLES,
  SHOW COLUMNS, SHOW INDEX).
-->
<script lang="ts">
  import type { Client, SQLColumnInfo, SQLIndexInfo, SQLTableInfo, SQLTableSchema } from "@qrdb/sdk";
  import { RefreshCw, Table2 } from "@lucide/svelte";
  import { Button, EmptyState, Table } from "../../components/ui/index.ts";
  import type { Column } from "../../components/ui/index.ts";

  let { client, database }: { client: Client; database: string } = $props();

  let tables: SQLTableInfo[] = $state([]);
  let loading = $state(false);
  let loadError = $state("");
  let selected: SQLTableSchema | null = $state(null);
  let describing = $state("");
  let describeError = $state("");

  const tableColumns: Column<SQLTableInfo>[] = [
    { id: "name", label: "Table", sortable: true, mono: true },
    { id: "type", label: "Type", sortable: true },
  ];
  const columnColumns: Column<SQLColumnInfo>[] = [
    { id: "name", label: "Column", mono: true },
    { id: "type", label: "Type", mono: true },
    { id: "nullable", label: "Nullable", value: (c) => (c.nullable ? "Yes" : "No") },
    { id: "key", label: "Key" },
    { id: "default", label: "Default", mono: true, value: (c) => c.default ?? "NULL" },
    { id: "extra", label: "Extra" },
  ];
  const indexColumns: Column<SQLIndexInfo>[] = [
    { id: "name", label: "Index", mono: true },
    { id: "columns", label: "Columns", mono: true, value: (i) => i.columns.join(", ") },
    { id: "unique", label: "Unique", value: (i) => (i.unique ? "Yes" : "No") },
    { id: "type", label: "Type" },
  ];

  function message(err: unknown): string {
    return err instanceof Error ? err.message : String(err);
  }

  // Scope counters drop a completion that a newer request (or a database
  // change) has superseded, so an older response never replaces the newer
  // database's tables or the newer table's columns. Separate counters keep a
  // list refresh from cancelling a describe and vice versa.
  let listScope = 0;
  let describeScope = 0;

  async function loadTables(): Promise<void> {
    const scope = ++listScope;
    const db = database;
    loading = true;
    loadError = "";
    try {
      const listed = await client.sql.listTables(db);
      if (scope !== listScope) return;
      tables = listed;
    } catch (err) {
      if (scope !== listScope) return;
      tables = [];
      loadError = `Could not list the tables of ${db}: ${message(err)}. Check that the database is open and retry.`;
    } finally {
      if (scope === listScope) loading = false;
    }
  }

  async function describe(table: SQLTableInfo): Promise<void> {
    const scope = ++describeScope;
    const db = database;
    describing = table.name;
    describeError = "";
    try {
      const described = await client.sql.describeTable(db, table.name);
      if (scope !== describeScope) return;
      selected = described;
    } catch (err) {
      if (scope !== describeScope) return;
      selected = null;
      describeError = `Could not describe ${table.name}: ${message(err)}. Refresh the table list; the table may have been dropped.`;
    } finally {
      if (scope === describeScope) describing = "";
    }
  }

  $effect(() => {
    void database;
    describeScope++;
    selected = null;
    describing = "";
    describeError = "";
    void loadTables();
  });
</script>

<section class="flex flex-col gap-4" data-testid="sql-schema">
  <div class="flex items-center justify-between">
    <h2 class="text-sm font-semibold">Tables in {database}</h2>
    <Button variant="ghost" size="sm" icon={RefreshCw} busy={loading} onclick={loadTables}>Refresh</Button>
  </div>

  {#if loadError}
    <p role="alert" class="text-sm text-wax" data-testid="sql-schema-error">{loadError}</p>
  {/if}

  <Table
    columns={tableColumns}
    rows={tables}
    rowkey={(t) => t.name}
    caption={`Tables in ${database}`}
    filterable
    onrowclick={describe}
    data-testid="sql-schema-tables"
  >
    {#snippet empty()}
      <EmptyState
        icon={Table2}
        title="No tables"
        description={loading ? "Loading tables…" : "This database has no tables yet. Create one with CREATE TABLE over a MySQL or PostgreSQL connection to this database."}
      />
    {/snippet}
  </Table>

  {#if describing}
    <p class="text-sm text-lichen">Reading {describing}…</p>
  {/if}
  {#if describeError}
    <p role="alert" class="text-sm text-wax">{describeError}</p>
  {/if}

  {#if selected}
    <div class="flex flex-col gap-4" data-testid="sql-schema-detail">
      <h3 class="text-sm font-semibold">Table <span class="font-mono">{selected.name}</span></h3>
      <Table
        columns={columnColumns}
        rows={selected.columns}
        rowkey={(c) => c.name}
        caption={`Columns of ${selected.name}`}
        data-testid="sql-schema-columns"
      />
      <Table
        columns={indexColumns}
        rows={selected.indexes}
        rowkey={(i) => i.name}
        caption={`Indexes of ${selected.name}`}
        data-testid="sql-schema-indexes"
      >
        {#snippet empty()}
          <p class="p-4 text-sm text-lichen">This table has no indexes. Add one with CREATE INDEX over a MySQL or PostgreSQL connection to this database.</p>
        {/snippet}
      </Table>
    </div>
  {/if}
</section>
