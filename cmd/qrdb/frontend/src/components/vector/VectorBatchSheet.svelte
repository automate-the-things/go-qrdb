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

  The batch upsert sheet (?sheet=vec-batch): a JSON array of
  {id, vector, metadata?} objects into the selected namespace, and the
  per-item outcome of the last batch.
-->
<script lang="ts">
  import type { BatchUpsertResponse } from "@qrdb/sdk";
  import { Button, Field, Sheet } from "../ui/index.ts";
  import { showToast } from "../../stores/toast.svelte.ts";
  import { errMessage, parseBatchVectors, type VectorClient } from "./vector.ts";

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

  const SAMPLE = '[\n  {"id": "v1", "vector": [0.1, 0.2, 0.3], "metadata": {}}\n]';

  let input = $state(SAMPLE);
  let result: BatchUpsertResponse | null = $state(null);
  let busy = $state(false);

  // Each opening shows no earlier outcome; the input stays for a retry.
  $effect(() => {
    if (open) result = null;
  });

  async function upsert(): Promise<void> {
    if (namespace.trim() === "") {
      showToast("warning", "Select a namespace first.");
      return;
    }
    const vectors = parseBatchVectors(input);
    if (typeof vectors === "string") {
      showToast("warning", vectors);
      return;
    }
    busy = true;
    result = null;
    try {
      const resp = await vector.batchUpsert({ namespace, vectors });
      result = resp;
      if (resp.failed > 0) {
        showToast("warning", `Batch upsert: ${resp.succeeded} succeeded, ${resp.failed} failed.`);
      } else {
        showToast("success", `Batch upsert: ${resp.succeeded} succeeded.`);
      }
      onupserted();
    } catch (err: unknown) {
      showToast("error", errMessage(err));
    } finally {
      busy = false;
    }
  }
</script>

<Sheet {open} title="Batch upsert" description={`Insert or replace many vectors in "${namespace}".`} {onclose} data-testid="vec-batch-sheet">
  <form
    id="vec-batch-form"
    class="flex flex-col gap-4"
    onsubmit={(e) => {
      e.preventDefault();
      void upsert();
    }}
  >
    <Field label="Vectors" hint={"A JSON array of {id, vector, metadata?} objects."}>
      {#snippet control(a)}
        <textarea
          {...a}
          rows="12"
          class="w-full rounded-sm border border-outline bg-basalt p-2 font-mono text-sm text-bone placeholder:text-lichen hover:border-lichen focus-visible:border-verdigris"
          bind:value={input}
          data-testid="batch-upsert-input"
        ></textarea>
      {/snippet}
    </Field>
  </form>
  {#if result}
    <div class="flex flex-col gap-2 rounded-lg border border-pewter bg-felt p-3 text-sm text-bone" data-testid="batch-upsert-result">
      <dl class="grid grid-cols-[auto_1fr] gap-x-6 gap-y-1">
        <dt class="text-lichen">Succeeded</dt>
        <dd class="font-mono tabular-nums" data-testid="batch-upsert-succeeded">{result.succeeded}</dd>
        <dt class="text-lichen">Failed</dt>
        <dd class="font-mono tabular-nums" data-testid="batch-upsert-failed">{result.failed}</dd>
      </dl>
      {#if (result.errors ?? []).length > 0}
        <ul class="flex flex-col gap-1 font-mono text-xs text-wax-fg" data-testid="batch-upsert-errors">
          {#each result.errors ?? [] as e, i (i)}
            <li>{e.id}: {e.error}</li>
          {/each}
        </ul>
      {/if}
    </div>
  {/if}
  {#snippet footer()}
    <Button onclick={onclose} disabled={busy}>Close</Button>
    <Button variant="primary" type="submit" form="vec-batch-form" {busy}>Upsert batch</Button>
  {/snippet}
</Sheet>
