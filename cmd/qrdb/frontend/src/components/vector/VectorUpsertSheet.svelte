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

  The upsert sheet (?sheet=vec-upsert): one vector into the selected
  namespace.
-->
<script lang="ts">
  import { Button, Field, Sheet, TextInput } from "../ui/index.ts";
  import { showToast } from "../../stores/toast.svelte.ts";
  import { errMessage, parseJsonObject, parseVectorValues, type VectorClient } from "./vector.ts";

  let {
    open,
    vector,
    namespace,
    onclose,
    onupserted,
  }: {
    open: boolean;
    vector: VectorClient;
    namespace: string;
    onclose: () => void;
    onupserted: () => void;
  } = $props();

  let id = $state("");
  let values = $state("");
  let metadata = $state("{}");
  let busy = $state(false);

  $effect(() => {
    if (!open) return;
    id = "";
    values = "";
    metadata = "{}";
  });

  async function upsert(): Promise<void> {
    if (namespace.trim() === "" || id.trim() === "" || values.trim() === "") {
      showToast("warning", "Namespace, vector ID, and values are required.");
      return;
    }
    const parsed = parseVectorValues(values);
    if (parsed.length === 0) {
      showToast("warning", "Values must be a comma-separated list of numbers.");
      return;
    }
    const md = metadata.trim() === "" ? {} : parseJsonObject(metadata, "Metadata");
    if (typeof md === "string") {
      showToast("warning", md);
      return;
    }
    busy = true;
    try {
      await vector.upsertVector({ namespace, id, vector: parsed, metadata: md });
      showToast("success", `Vector "${id}" upserted in namespace "${namespace}".`);
      onupserted();
    } catch (err: unknown) {
      showToast("error", errMessage(err));
    } finally {
      busy = false;
    }
  }
</script>

<Sheet {open} title="Upsert vector" description={`Insert or replace one vector in "${namespace}".`} {onclose} data-testid="vec-upsert-sheet">
  <form
    id="vec-upsert-form"
    class="flex flex-col gap-4"
    onsubmit={(e) => {
      e.preventDefault();
      void upsert();
    }}
  >
    <Field label="Vector ID">
      {#snippet control(a)}<TextInput {...a} mono placeholder="Unique ID" bind:value={id} data-testid="vec-upsert-id" />{/snippet}
    </Field>
    <Field label="Values" hint="Comma-separated numbers, one per dimension.">
      {#snippet control(a)}
        <textarea
          {...a}
          rows="4"
          class="w-full rounded-sm border border-outline bg-basalt p-2 font-mono text-sm text-bone placeholder:text-lichen hover:border-lichen focus-visible:border-verdigris"
          placeholder="0.1, 0.5, -0.3, 0.8, ..."
          bind:value={values}
          data-testid="vec-upsert-values"
        ></textarea>
      {/snippet}
    </Field>
    <Field label="Metadata" hint="A JSON object.">
      {#snippet control(a)}
        <textarea
          {...a}
          rows="6"
          class="w-full rounded-sm border border-outline bg-basalt p-2 font-mono text-sm text-bone placeholder:text-lichen hover:border-lichen focus-visible:border-verdigris"
          placeholder={'{"label": "example"}'}
          bind:value={metadata}
          data-testid="vec-upsert-metadata"
        ></textarea>
      {/snippet}
    </Field>
  </form>
  {#snippet footer()}
    <Button onclick={onclose} disabled={busy}>Cancel</Button>
    <Button variant="primary" type="submit" form="vec-upsert-form" {busy}>Upsert</Button>
  {/snippet}
</Sheet>
