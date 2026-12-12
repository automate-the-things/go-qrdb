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

  One database's page (?sheet=database-<name>): its facts, the holders of a
  Shamir barrier, the settings, the SQL wire protocols, the replication
  factor of a dedicated-raft database and the drop. Creating a database is
  the database wizard's alone.
-->
<script lang="ts">
  import type { Client, DatabaseInfo, DatabaseProtocolConfig } from "@qrdb/sdk";
  import { ChevronLeft, Trash2 } from "@lucide/svelte";
  import { onMount } from "svelte";
  import { Button, ConfirmDialog, Field, Skeleton, StatusDot, TextInput, Toggle } from "../../components/ui/index.ts";
  import type { Tone } from "../../components/ui/index.ts";
  import { showToast } from "$stores/toast.svelte.ts";
  import { updateDatabase } from "$stores/database.svelte.ts";
  import DatabaseHoldersPanel from "../../components/DatabaseHoldersPanel.svelte";
  import DatabaseSettingsForms from "../../components/database/DatabaseSettingsForms.svelte";
  import DatabaseEtcdSettings from "../../components/database/DatabaseEtcdSettings.svelte";
  import DatabaseSealControls from "../../components/database/DatabaseSealControls.svelte";

  let { client, databaseName, onBack }: { client: Client; databaseName: string; onBack: () => void } = $props();

  const STATUS_TONES: Record<string, Tone> = { open: "ok", closed: "warn", error: "danger" };

  let loading = $state(true);
  let db: DatabaseInfo | null = $state(null);
  let confirmDrop = $state(false);
  let dropping = $state(false);
  let sqlUpdating = $state(false);
  let targetReplicas = $state("1");
  let scaling = $state(false);
  const targetValid = $derived(Number.isInteger(Number(targetReplicas)) && Number(targetReplicas) >= 1);

  const errMessage = (err: unknown, fallback: string): string => (err instanceof Error ? err.message : fallback);

  async function load(): Promise<void> {
    loading = true;
    try {
      db = await client.database.get(databaseName);
      if (db.replicas) targetReplicas = String(db.replicas);
    } catch (err: unknown) {
      showToast("error", errMessage(err, "Failed to load database"));
    } finally {
      loading = false;
    }
  }

  /**
   * Re-reads the database after a seal or unseal attempt, without the
   * skeleton, so the Database info status agrees with the seal section.
   */
  async function refresh(): Promise<void> {
    try {
      const next = await client.database.get(databaseName);
      db = next;
      updateDatabase(next);
    } catch (err: unknown) {
      showToast("error", errMessage(err, "Failed to reload database"));
    }
  }

  async function drop(): Promise<void> {
    if (dropping) return;
    dropping = true;
    try {
      await client.database.drop(databaseName);
      showToast("success", `Database "${databaseName}" dropped`);
      confirmDrop = false;
      onBack();
    } catch (err: unknown) {
      showToast("error", errMessage(err, "Failed to drop database"));
    } finally {
      dropping = false;
    }
  }

  async function setProtocol(protocol: "mysql" | "postgresql", enabled: boolean): Promise<void> {
    if (db === null) return;
    const updated: DatabaseProtocolConfig = {
      mysql: protocol === "mysql" ? enabled : (db.protocol?.mysql ?? false),
      postgresql: protocol === "postgresql" ? enabled : (db.protocol?.postgresql ?? false),
    };
    sqlUpdating = true;
    try {
      db = await client.database.updateProtocol(db.name, updated);
      showToast("success", `${protocol === "mysql" ? "MySQL" : "PostgreSQL"} ${enabled ? "enabled" : "disabled"}`);
    } catch (err: unknown) {
      showToast("error", errMessage(err, "Failed to update SQL config"));
    } finally {
      sqlUpdating = false;
    }
  }

  async function scale(): Promise<void> {
    const n = Number(targetReplicas);
    if (db === null || !Number.isInteger(n) || n < 1) {
      showToast("warning", "Target replicas must be a whole number of at least 1.");
      return;
    }
    scaling = true;
    try {
      db = await client.database.scale(db.name, n);
      showToast("success", `Database "${db.name}" scaled to ${String(n)} replicas`);
    } catch (err: unknown) {
      showToast("error", errMessage(err, "Failed to scale database"));
    } finally {
      scaling = false;
    }
  }

  onMount(() => {
    void load();
  });
</script>

<div class="flex flex-col gap-6" data-testid="database-detail">
  <header class="flex flex-wrap items-start justify-between gap-4">
    <div>
      <Button variant="ghost" size="sm" icon={ChevronLeft} onclick={onBack}>Databases</Button>
      <h1 class="mt-2 font-mono text-2xl font-semibold text-bone">{databaseName}</h1>
      <p class="mt-1 text-sm text-lichen">The database's settings, protocols and replication.</p>
    </div>
    {#if db !== null}
      <Button variant="danger" icon={Trash2} onclick={() => (confirmDrop = true)} data-testid="database-drop">Drop database</Button>
    {/if}
  </header>

  {#if loading && db === null}
    <Skeleton lines={4} label="Loading the database" />
  {:else if db !== null}
    <section class="rounded-lg border border-pewter bg-felt p-4" aria-labelledby="db-info-h" data-testid="database-info">
      <h2 id="db-info-h" class="text-sm font-semibold text-bone">Database info</h2>
      <dl class="mt-3 grid grid-cols-2 gap-x-6 gap-y-3 text-sm md:grid-cols-3">
        <div>
          <dt class="text-xs text-lichen">Name</dt>
          <dd class="font-mono text-bone">{db.name}</dd>
        </div>
        <div>
          <dt class="text-xs text-lichen">Backend</dt>
          <dd class="text-bone">{db.backend}</dd>
        </div>
        <div>
          <dt class="text-xs text-lichen">Status</dt>
          <dd data-testid="db-info-status"><StatusDot tone={STATUS_TONES[db.status] ?? "info"} label={db.status} /></dd>
        </div>
        {#if db.dataDir}
          <div>
            <dt class="text-xs text-lichen">Data directory</dt>
            <dd class="font-mono text-xs break-all text-bone">{db.dataDir}</dd>
          </div>
        {/if}
        {#if db.shardId !== undefined}
          <div>
            <dt class="text-xs text-lichen">Shard ID</dt>
            <dd class="font-mono text-bone">{db.shardId}</dd>
          </div>
        {/if}
        <div>
          <dt class="text-xs text-lichen">SQL protocols</dt>
          <dd class="text-bone" data-testid="database-protocols">
            MySQL {db.protocol?.mysql ? "on" : "off"}, PostgreSQL {db.protocol?.postgresql ? "on" : "off"}
          </dd>
        </div>
      </dl>
    </section>

    {#if db.barrier?.enabled}
      <DatabaseSealControls {client} database={db.name} mode={db.barrier.mode ?? ""} onchange={refresh} />
    {/if}

    {#if db.barrier?.enabled && db.barrier.mode === "shamir"}
      <DatabaseHoldersPanel {client} database={db.name} sharesTotal={db.barrier.sharesTotal ?? 0} sharesRequired={db.barrier.sharesRequired ?? 0} />
    {/if}

    <DatabaseSettingsForms
      {client}
      database={db}
      sections={["sql", "compaction", "raft", "barrier", "connection"]}
      onUpdated={(next) => {
        db = next;
        updateDatabase(next);
      }}
    />

    <section class="flex flex-col gap-3 rounded-lg border border-pewter bg-felt p-4" aria-labelledby="db-sql-h" data-testid="database-sql-protocols">
      <h2 id="db-sql-h" class="text-sm font-semibold text-bone">SQL wire protocols</h2>
      <p class="text-sm text-lichen">Serve this database over the MySQL or PostgreSQL wire protocol.</p>
      <Toggle
        label="MySQL"
        checked={db.protocol?.mysql ?? false}
        disabled={sqlUpdating}
        onchange={(on) => void setProtocol("mysql", on)}
        data-testid="database-sql-mysql"
      />
      <Toggle
        label="PostgreSQL"
        checked={db.protocol?.postgresql ?? false}
        disabled={sqlUpdating}
        onchange={(on) => void setProtocol("postgresql", on)}
        data-testid="database-sql-postgresql"
      />
    </section>

    <DatabaseEtcdSettings
      {client}
      database={db}
      onUpdated={(next) => {
        db = next;
        updateDatabase(next);
      }}
    />

    {#if db.replicas}
      <section class="flex flex-col gap-3 rounded-lg border border-pewter bg-felt p-4" aria-labelledby="db-repl-h" data-testid="database-replication">
        <h2 id="db-repl-h" class="text-sm font-semibold text-bone">Replication</h2>
        <p class="text-sm text-lichen">
          Change the replication factor of this dedicated-raft database. Current replication factor:
          <span class="font-mono text-bone">{db.replicas}</span>.
        </p>
        <form
          class="flex items-end gap-3"
          onsubmit={(e) => {
            e.preventDefault();
            void scale();
          }}
        >
          <div class="w-40">
            <Field label="Target replicas" id="db-target-replicas">
              {#snippet control(a)}<TextInput {...a} type="number" min="1" mono bind:value={targetReplicas} disabled={scaling} />{/snippet}
            </Field>
          </div>
          <Button variant="primary" type="submit" busy={scaling} disabled={!targetValid}>Scale replicas</Button>
        </form>
      </section>
    {/if}
  {/if}
</div>

<ConfirmDialog
  open={confirmDrop}
  title="Drop database"
  message={`Drop database "${databaseName}" and all its data? This cannot be undone.`}
  confirmLabel="Drop database"
  danger
  onconfirm={() => void drop()}
  oncancel={() => (confirmDrop = false)}
  data-testid="database-drop-confirm"
/>
