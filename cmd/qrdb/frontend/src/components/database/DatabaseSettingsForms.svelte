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

  DatabaseSettingsForms.svelte
  ============================
  A database's settings sections: SQL concurrency (database.updateSQL),
  scheduled compaction (database.updateCompaction), Raft consensus
  (database.updateRaft), the encryption barrier (read-only: fixed at
  creation) and the remote connection (database.updateConnection). Each
  section validates its input, saves through the SDK call of the same name
  and shows the outcome inline. `sections` picks which render: the admin
  detail page shows all five, the user settings view the database tuning.
-->
<script lang="ts" module>
  export type SettingsSection = "sql" | "compaction" | "raft" | "barrier" | "connection";
</script>

<script lang="ts">
  import type { Client, DatabaseInfo } from "@qrdb/sdk";
  import DatabaseBarrierSettings from "./DatabaseBarrierSettings.svelte";
  import DatabaseCompactionSettings from "./DatabaseCompactionSettings.svelte";
  import DatabaseConnectionSettings from "./DatabaseConnectionSettings.svelte";
  import DatabaseRaftSettings from "./DatabaseRaftSettings.svelte";
  import DatabaseSQLSettings from "./DatabaseSQLSettings.svelte";

  let {
    client,
    database,
    sections,
    onUpdated,
  }: {
    client: Client;
    database: DatabaseInfo;
    sections: readonly SettingsSection[];
    onUpdated: (db: DatabaseInfo) => void;
  } = $props();
</script>

{#if sections.includes("sql")}
  <DatabaseSQLSettings {client} {database} {onUpdated} />
{/if}
{#if sections.includes("compaction")}
  <DatabaseCompactionSettings {client} {database} {onUpdated} />
{/if}
{#if sections.includes("raft")}
  <DatabaseRaftSettings {client} {database} {onUpdated} />
{/if}
{#if sections.includes("barrier")}
  <DatabaseBarrierSettings {database} />
{/if}
{#if sections.includes("connection")}
  <DatabaseConnectionSettings {client} {database} {onUpdated} />
{/if}
