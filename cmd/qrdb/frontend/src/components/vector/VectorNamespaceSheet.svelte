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

  The create namespace sheet (?sheet=vec-ns-create): a name, the vector
  width and the distance metric.
-->
<script lang="ts">
  import type { DistanceMetric, VectorIndexType } from "@qrdb/sdk";
  import { Button, Field, Select, Sheet, TextInput } from "../ui/index.ts";
  import { showToast } from "../../stores/toast.svelte.ts";
  import { METRIC_OPTIONS, errMessage, type VectorClient } from "./vector.ts";

  let {
    open,
    vector,
    onclose,
    oncreated,
  }: {
    open: boolean;
    vector: VectorClient;
    onclose: () => void;
    oncreated: (namespace: string) => void;
  } = $props();

  let name = $state("");
  let dimensions = $state("128");
  let metric = $state("0");
  let busy = $state(false);

  // A fresh form each time the sheet opens.
  $effect(() => {
    if (!open) return;
    name = "";
    dimensions = "128";
    metric = "0";
  });

  async function create(): Promise<void> {
    const namespace = name.trim();
    if (namespace === "") {
      showToast("warning", "Namespace name is required.");
      return;
    }
    // A number input binds a number, or null when empty.
    const dims = parseInt(String(dimensions ?? ""), 10);
    if (Number.isNaN(dims) || dims <= 0) {
      showToast("warning", "Dimensions must be a positive integer.");
      return;
    }
    busy = true;
    try {
      await vector.createNamespace({
        namespace,
        dimension: dims,
        distanceMetric: Number(metric) as DistanceMetric,
        indexType: 0 as VectorIndexType,
      });
      showToast("success", `Namespace "${namespace}" created.`);
      oncreated(namespace);
    } catch (err: unknown) {
      showToast("error", errMessage(err));
    } finally {
      busy = false;
    }
  }
</script>

<Sheet {open} title="Create namespace" description="A namespace holds vectors of one width." {onclose} data-testid="vec-ns-create-sheet">
  <form
    id="vec-ns-create-form"
    class="flex flex-col gap-4"
    onsubmit={(e) => {
      e.preventDefault();
      void create();
    }}
  >
    <!-- The required checks are the toasts on create, not the browser's. -->
    <Field label="Name">
      {#snippet control(a)}<TextInput {...a} mono placeholder="Namespace name" bind:value={name} data-testid="vec-ns-name" />{/snippet}
    </Field>
    <Field label="Dimensions" hint="The width of every vector in the namespace.">
      {#snippet control(a)}<TextInput {...a} type="number" mono placeholder="128" bind:value={dimensions} data-testid="vec-ns-dimensions" />{/snippet}
    </Field>
    <Field label="Distance metric">
      {#snippet control(a)}<Select {...a} options={METRIC_OPTIONS} bind:value={metric} data-testid="vec-ns-metric" />{/snippet}
    </Field>
  </form>
  {#snippet footer()}
    <Button onclick={onclose} disabled={busy}>Cancel</Button>
    <Button variant="primary" type="submit" form="vec-ns-create-form" {busy}>Create</Button>
  {/snippet}
</Sheet>
