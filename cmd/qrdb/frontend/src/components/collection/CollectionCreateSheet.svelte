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

  Create collection: a name, the ID strategy, and for field_hash the
  document field the ID is hashed from.
-->
<script lang="ts">
  import { untrack } from "svelte";
  import { Button, Field, Select, Sheet, TextInput } from "../ui/index.ts";
  import type { Option } from "../ui/index.ts";
  import { showToast } from "../../stores/toast.svelte.ts";
  import type { CollectionClient } from "./types.ts";

  let {
    open,
    collections,
    database,
    onclose,
    oncreated,
  }: {
    open: boolean;
    collections: CollectionClient;
    database: string;
    onclose: () => void;
    oncreated: (name: string) => void;
  } = $props();

  const STRATEGIES: Option[] = [
    { value: "unix_nano", label: "unix_nano" },
    { value: "increment", label: "increment" },
    { value: "field_hash", label: "field_hash" },
  ];
  const STRATEGY_HINTS: Record<string, string> = {
    unix_nano: "IDs are generated from Unix nanosecond timestamps.",
    increment: "IDs are auto-incrementing integers.",
    field_hash: "IDs are derived from a hash of the specified field.",
  };

  let name = $state("");
  let strategy = $state("unix_nano");
  let fieldHash = $state("");
  let busy = $state(false);

  $effect(() => {
    if (!open) return;
    untrack(() => {
      name = "";
      strategy = "unix_nano";
      fieldHash = "";
      busy = false;
    });
  });

  async function submit(e: SubmitEvent): Promise<void> {
    e.preventDefault();
    const trimmed = name.trim();
    if (trimmed === "") {
      showToast("warning", "Collection name is required.");
      return;
    }
    if (strategy === "field_hash" && fieldHash.trim() === "") {
      showToast("warning", "Field hash is required when using the field_hash ID strategy.");
      return;
    }
    busy = true;
    try {
      await collections.create({
        database,
        name: trimmed,
        id_strategy: strategy,
        ...(strategy === "field_hash" ? { field_hash: fieldHash.trim() } : {}),
      });
      showToast("success", `Collection "${trimmed}" created.`);
      oncreated(trimmed);
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : String(err));
    } finally {
      busy = false;
    }
  }
</script>

<Sheet {open} title="Create collection" {onclose} data-testid="collection-create-sheet">
  <form id="collection-create-form" class="flex flex-col gap-4" novalidate onsubmit={submit}>
    <Field label="Name" required>
      {#snippet control(a)}
        <TextInput {...a} mono placeholder="Enter collection name" bind:value={name} />
      {/snippet}
    </Field>
    <Field label="ID strategy" hint={STRATEGY_HINTS[strategy] ?? ""}>
      {#snippet control(a)}
        <Select {...a} options={STRATEGIES} bind:value={strategy} />
      {/snippet}
    </Field>
    {#if strategy === "field_hash"}
      <Field label="Field hash" hint="The document field used to generate the ID hash." required>
        {#snippet control(a)}
          <TextInput {...a} mono placeholder="e.g. email, username" bind:value={fieldHash} />
        {/snippet}
      </Field>
    {/if}
  </form>
  {#snippet footer()}
    <Button onclick={onclose} disabled={busy}>Cancel</Button>
    <Button variant="primary" type="submit" form="collection-create-form" {busy}>Create</Button>
  {/snippet}
</Sheet>
