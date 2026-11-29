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

  DatabaseCompactionSettings.svelte
  =================================
  A database's scheduled compaction: off, keep the last N revisions, or keep
  the history newer than a period.
-->
<script lang="ts">
  import type { Client, CompactionMode, DatabaseCompactionConfig, DatabaseInfo } from "@qrdb/sdk";
  import { showToast } from "../../stores/toast.svelte.ts";
  import { Field, Select, TextInput } from "../ui/index.ts";
  import type { Option } from "../ui/index.ts";
  import SettingsSection from "./SettingsSection.svelte";
  import { durationSeconds, errorMessage, intOf, isIntAtLeast, type Outcome } from "./settings-validation.ts";

  let {
    client,
    database,
    onUpdated,
  }: {
    client: Client;
    database: DatabaseInfo;
    onUpdated: (db: DatabaseInfo) => void;
  } = $props();

  const MODES: readonly Option<CompactionMode>[] = [
    { value: "off", label: "Off" },
    { value: "revision", label: "Keep last N revisions" },
    { value: "period", label: "Keep history newer than" },
  ];

  let mode: string = $state("off");
  let revisions: string = $state("");
  let period: string = $state("");
  let saving = $state(false);
  let outcome: Outcome = $state(null);

  let loadedFor: string | null = null;
  $effect(() => {
    if (database.name !== loadedFor) {
      loadedFor = database.name;
      mode = database.compaction?.mode ?? "off";
      const keep = database.compaction?.retainRevisions;
      revisions = keep === undefined ? "" : String(keep);
      period = database.compaction?.retainPeriod ?? "";
      outcome = null;
    }
  });

  let error = $derived.by((): string => {
    if (mode === "revision" && !isIntAtLeast(revisions, 1)) {
      return "Revisions to keep must be a whole number of at least 1.";
    }
    if (mode === "period") {
      const secs = durationSeconds(period.trim());
      if (secs === null) return 'Retention period must be a duration such as "24h" or "90m".';
      if (secs < 1) return "Retention period must be at least 1s.";
    }
    return "";
  });

  async function save(): Promise<void> {
    outcome = null;
    let policy: DatabaseCompactionConfig | undefined;
    if (mode === "revision") {
      policy = { mode: "revision", retainRevisions: intOf(revisions) };
    } else if (mode === "period") {
      policy = { mode: "period", retainPeriod: period.trim() };
    }
    try {
      saving = true;
      const db = policy === undefined
        ? await client.database.updateCompaction(database.name)
        : await client.database.updateCompaction(database.name, policy);
      onUpdated(db);
      outcome = { kind: "success", message: "Compaction policy saved." };
      showToast("success", "Compaction policy saved");
    } catch (err: unknown) {
      const msg = errorMessage(err, "Failed to update compaction policy");
      outcome = { kind: "error", message: msg };
      showToast("error", msg);
    } finally {
      saving = false;
    }
  }
</script>

<SettingsSection
  testid="db-settings-compaction"
  title="Scheduled compaction"
  description="Compact this database's revision history automatically, by revision count or by age."
  saveLabel="Save compaction policy"
  {error}
  {saving}
  {outcome}
  onsave={save}
>
  {#if database.compactionUnavailable}
    <p class="text-xs text-brass">Compaction is unavailable on this database's state machine.</p>
  {/if}
  <div class="flex flex-wrap items-end gap-3">
    <div class="w-48">
      <Field label="Mode">
        {#snippet control(a)}<Select {...a} size="sm" options={MODES} bind:value={mode} disabled={saving} />{/snippet}
      </Field>
    </div>
    {#if mode === "revision"}
      <div class="w-40">
        <Field label="Revisions to keep">
          {#snippet control(a)}<TextInput {...a} size="sm" type="number" min="1" mono bind:value={revisions} disabled={saving} />{/snippet}
        </Field>
      </div>
    {:else if mode === "period"}
      <div class="w-40">
        <Field label="Retention period">
          {#snippet control(a)}<TextInput {...a} size="sm" mono placeholder="24h" bind:value={period} disabled={saving} />{/snippet}
        </Field>
      </div>
    {/if}
  </div>
</SettingsSection>
