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

  DatabaseSQLSettings.svelte
  ==========================
  The default concurrency mode of a database's SQL transactions.
-->
<script lang="ts">
  import type { Client, DatabaseInfo, SQLConcurrency } from "@qrdb/sdk";
  import { showToast } from "../../stores/toast.svelte.ts";
  import { Field, Select } from "../ui/index.ts";
  import type { Option } from "../ui/index.ts";
  import SettingsSection from "./SettingsSection.svelte";
  import { errorMessage, type Outcome } from "./settings-validation.ts";

  let {
    client,
    database,
    onUpdated,
  }: {
    client: Client;
    database: DatabaseInfo;
    onUpdated: (db: DatabaseInfo) => void;
  } = $props();

  const MODES: readonly Option[] = [
    { value: "", label: "Default (optimistic)" },
    { value: "optimistic", label: "Optimistic" },
    { value: "pessimistic", label: "Pessimistic" },
  ];

  let concurrency: string = $state("");
  let saving = $state(false);
  let outcome: Outcome = $state(null);

  // Plain marker: reload only when the database switches, not on each
  // snapshot a save returns.
  let loadedFor: string | null = null;
  $effect(() => {
    if (database.name !== loadedFor) {
      loadedFor = database.name;
      concurrency = database.sql?.concurrency ?? "";
      outcome = null;
    }
  });

  async function save(): Promise<void> {
    outcome = null;
    try {
      saving = true;
      const db = concurrency === ""
        ? await client.database.updateSQL(database.name)
        : await client.database.updateSQL(database.name, { concurrency: concurrency as SQLConcurrency });
      onUpdated(db);
      outcome = { kind: "success", message: "SQL settings saved." };
      showToast("success", "SQL settings saved");
    } catch (err: unknown) {
      const msg = errorMessage(err, "Failed to update SQL settings");
      outcome = { kind: "error", message: msg };
      showToast("error", msg);
    } finally {
      saving = false;
    }
  }
</script>

<SettingsSection
  testid="db-settings-sql"
  title="SQL settings"
  description="The default concurrency mode of SQL transactions on this database."
  saveLabel="Save SQL settings"
  {saving}
  {outcome}
  onsave={save}
>
  <div class="max-w-xs">
    <Field label="Concurrency">
      {#snippet control(a)}<Select {...a} size="sm" options={MODES} bind:value={concurrency} disabled={saving} />{/snippet}
    </Field>
  </div>
</SettingsSection>
