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

  The batch page: the server's value codecs, the batch operations section
  and the import wizard at ?sheet=import.
-->
<script lang="ts">
  import type { Client } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { FileUp } from "@lucide/svelte";
  import { Button } from "../../components/ui/index.ts";
  import { closeSheet, openSheet, routerStore } from "../../lib/router/index.ts";
  import { showToast } from "../../stores/toast.svelte.ts";
  import BatchImportSheet from "../../components/batch/BatchImportSheet.svelte";
  import BatchOperationsSection from "../../components/batch/BatchOperationsSection.svelte";

  let { client }: { client: Client } = $props();

  const IMPORT_SHEET = "import";

  /** Shown when the server's codec list cannot be fetched. */
  const FALLBACK_CODECS: readonly string[] = ["json"];
  let codecs: readonly string[] = $state(FALLBACK_CODECS);
  let codecsFallback = $state(false);

  onMount(() => {
    client.batch
      .availableCodecs()
      .then((list) => {
        codecs = list.length > 0 ? list : FALLBACK_CODECS;
        codecsFallback = list.length === 0;
      })
      .catch((err: unknown) => {
        codecs = FALLBACK_CODECS;
        codecsFallback = true;
        showToast("error", err instanceof Error ? err.message : String(err));
      });
  });
</script>

<div class="flex flex-col gap-6">
  <header class="flex flex-wrap items-start justify-between gap-4">
    <div>
      <h1 class="text-2xl font-semibold text-bone">Batch</h1>
      <p class="mt-1 text-sm text-lichen">Run several key-value operations atomically, or import records from a file.</p>
    </div>
    <Button icon={FileUp} onclick={() => openSheet(IMPORT_SHEET)} data-testid="batch-import-open">Import data</Button>
  </header>

  <div class="flex flex-wrap items-center gap-2 text-sm" data-testid="batch-codecs">
    <span class="text-lichen" title="Codecs the server can encode and decode batch values with">Value codecs</span>
    {#each codecs as codec (codec)}
      <span class="rounded-sm border border-pewter px-2 py-0.5 font-mono text-xs text-bone" data-testid="batch-codec">{codec}</span>
    {/each}
    {#if codecsFallback}
      <span class="text-xs text-lichen" data-testid="batch-codecs-fallback">(server list unavailable; default shown)</span>
    {/if}
  </div>

  <BatchOperationsSection {client} />

  <BatchImportSheet {client} open={routerStore.sheet === IMPORT_SHEET} onclose={closeSheet} />
</div>
