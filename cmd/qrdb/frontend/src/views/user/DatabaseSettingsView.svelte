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

  Database settings, user scope: the database's details, its SQL wire
  protocols and the settings the user role may change (SQL concurrency and
  scheduled compaction). The workspace owns the database; a save updates
  the shared store so the workspace tabs follow at once.
-->
<script lang="ts">
  import type { Client, DatabaseInfo, DatabaseProtocolConfig } from "@qrdb/sdk";
  import { StatusDot, Toggle } from "../../components/ui/index.ts";
  import type { Tone } from "../../components/ui/index.ts";
  import { showToast } from "../../stores/toast.svelte.ts";
  import { updateDatabase } from "../../stores/database.svelte.ts";
  import DatabaseSettingsForms from "../../components/database/DatabaseSettingsForms.svelte";
  import type { SettingsSection } from "../../components/database/DatabaseSettingsForms.svelte";

  /** Settings forms the user role may change on its own database. */
  const USER_SECTIONS: readonly SettingsSection[] = ["sql", "compaction"];

  type SQLProtocol = "mysql" | "postgresql";

  let { client, database: initialDatabase }: { client: Client; database: DatabaseInfo } = $props();

  // Follows the prop (another database selected) and takes the fresh
  // snapshot after a save.
  let database = $derived(initialDatabase);
  let sqlUpdating = $state(false);

  const STATUS_TONES: Record<string, Tone> = { open: "ok", closed: "warn", error: "danger" };

  function protocolName(p: SQLProtocol): string {
    return p === "mysql" ? "MySQL" : "PostgreSQL";
  }

  function saved(db: DatabaseInfo): void {
    database = db;
    // The workspace tab bar derives the SQL browser tab from the store.
    updateDatabase(db);
  }

  async function toggleSQL(protocol: SQLProtocol, enabled: boolean): Promise<void> {
    const updated: DatabaseProtocolConfig = {
      mysql: protocol === "mysql" ? enabled : (database.protocol?.mysql ?? false),
      postgresql: protocol === "postgresql" ? enabled : (database.protocol?.postgresql ?? false),
    };
    sqlUpdating = true;
    try {
      saved(await client.database.updateProtocol(database.name, updated));
      showToast("success", `${protocolName(protocol)} ${enabled ? "enabled" : "disabled"}`);
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : "Failed to update SQL configuration");
    } finally {
      sqlUpdating = false;
    }
  }
</script>

<div class="flex flex-col gap-6">
  <section class="rounded-lg border border-pewter bg-felt p-4" aria-labelledby="db-info-h" data-testid="db-info">
    <h2 id="db-info-h" class="text-base font-semibold text-bone">Database details</h2>
    <dl class="mt-3 grid grid-cols-2 gap-x-6 gap-y-4 text-sm md:grid-cols-3">
      <div>
        <dt class="text-xs text-lichen">Name</dt>
        <dd class="font-mono text-bone" data-testid="db-info-name">{database.name}</dd>
      </div>
      <div>
        <dt class="text-xs text-lichen">Backend</dt>
        <dd class="text-bone" data-testid="db-info-backend">{database.backend}</dd>
      </div>
      <div>
        <dt class="text-xs text-lichen">Status</dt>
        <dd>
          <StatusDot
            tone={STATUS_TONES[database.status] ?? "info"}
            label={database.status}
            pulse={database.status === "open"}
          />
        </dd>
      </div>
      {#if database.dataDir}
        <div class="col-span-2">
          <dt class="text-xs text-lichen">Data directory</dt>
          <dd class="break-all font-mono text-xs text-bone">{database.dataDir}</dd>
        </div>
      {/if}
      {#if database.shardId !== undefined}
        <div>
          <dt class="text-xs text-lichen">Shard</dt>
          <dd class="font-mono text-bone tabular-nums">{database.shardId}</dd>
        </div>
      {/if}
    </dl>
  </section>

  <section class="rounded-lg border border-pewter bg-felt p-4" aria-labelledby="db-proto-h" data-testid="db-protocols">
    <h2 id="db-proto-h" class="text-base font-semibold text-bone">SQL wire protocols</h2>
    <p class="mt-1 text-sm text-lichen">Serve this database over a SQL wire protocol. Changes apply at once, without a restart.</p>
    <div class="mt-3 flex flex-col gap-3">
      <Toggle
        label="MySQL"
        hint="MySQL wire protocol, port 3306"
        checked={database.protocol?.mysql ?? false}
        disabled={sqlUpdating}
        onchange={(on) => void toggleSQL("mysql", on)}
        data-testid="db-protocol-mysql"
      />
      <Toggle
        label="PostgreSQL"
        hint="PostgreSQL wire protocol, port 5432"
        checked={database.protocol?.postgresql ?? false}
        disabled={sqlUpdating}
        onchange={(on) => void toggleSQL("postgresql", on)}
        data-testid="db-protocol-postgresql"
      />
    </div>
  </section>

  <DatabaseSettingsForms {client} {database} sections={USER_SECTIONS} onUpdated={saved} />
</div>
