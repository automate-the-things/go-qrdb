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

  The batch operations section: an ordered list of put, get, delete and
  delete-range operations, executed atomically, and the per-operation
  results.
-->
<script lang="ts">
  import type { BatchResponse, Client, Op, OpResponse, OpType } from "@qrdb/sdk";
  import { ChevronDown, ChevronUp, ListPlus, Play, Trash2 } from "@lucide/svelte";
  import { Button, EmptyState, IconButton, Select, Table, TextInput } from "../ui/index.ts";
  import type { Column } from "../ui/index.ts";
  import { showToast } from "../../stores/toast.svelte.ts";

  let { client }: { client: Client } = $props();

  const OP_PUT: OpType = 0;
  const OP_RANGE: OpType = 3;

  const TYPE_OPTIONS = [
    { value: "0", label: "put" },
    { value: "1", label: "get" },
    { value: "2", label: "delete" },
    { value: "3", label: "delete_range" },
  ];
  const typeLabel = (t: OpType): string => TYPE_OPTIONS[t]?.label ?? "?";

  interface OpRow {
    readonly id: number;
    type: string;
    key: string;
    value: string;
    rangeEnd: string;
  }

  interface ResultRow {
    index: number;
    type: string;
    key: string;
    result: string;
  }

  const resultColumns: Column<ResultRow>[] = [
    { id: "index", label: "#", numeric: true, width: "w-12", sortable: true },
    { id: "type", label: "Type", sortable: true },
    { id: "key", label: "Key", mono: true, sortable: true },
    { id: "result", label: "Result", mono: true },
  ];

  let nextId = 0;
  let ops: OpRow[] = $state([]);
  // The operations the response answers, frozen at execution.
  let executed: Op[] = $state([]);
  let response: BatchResponse | null = $state(null);
  let busy = $state(false);

  const resultRows: ResultRow[] = $derived(
    (response === null ? [] : ((response as BatchResponse).responses ?? [])).map((r: OpResponse, i: number) => ({
      index: i + 1,
      type: executed[i] !== undefined ? typeLabel(executed[i].type) : "?",
      key: executed[i]?.key ?? "?",
      result: JSON.stringify(r),
    })),
  );

  // The one revision every write of the batch committed at; 0 or absent
  // when the batch held no put or delete.
  const committedRevision: number = $derived(response === null ? 0 : ((response as BatchResponse).revision ?? 0));

  function addOp(): void {
    ops = [...ops, { id: nextId++, type: "0", key: "", value: "", rangeEnd: "" }];
  }

  function removeOp(id: number): void {
    ops = ops.filter((o) => o.id !== id);
  }

  function move(index: number, by: -1 | 1): void {
    const to = index + by;
    if (to < 0 || to >= ops.length) return;
    const next = [...ops];
    [next[index], next[to]] = [next[to]!, next[index]!];
    ops = next;
  }

  function buildOps(): Op[] {
    return ops.map((o): Op => {
      const type = Number(o.type) as OpType;
      if (type === OP_PUT) return { type, key: o.key, value: o.value };
      if (type === OP_RANGE) return { type, key: o.key, rangeEnd: o.rangeEnd };
      return { type, key: o.key };
    });
  }

  async function execute(): Promise<void> {
    if (ops.length === 0) {
      showToast("warning", "Add at least one operation to the batch.");
      return;
    }
    if (ops.some((o) => o.key.trim() === "")) {
      showToast("warning", "All operations must have a key.");
      return;
    }
    busy = true;
    // Cleared before the call, so a failed batch never shows the results
    // or the revision of an earlier one.
    response = null;
    try {
      const built = buildOps();
      response = await client.batch.execute(built);
      executed = built;
      showToast("success", "Batch executed successfully.");
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : String(err));
    } finally {
      busy = false;
    }
  }

  function reset(): void {
    ops = [];
    executed = [];
    response = null;
  }
</script>

<section class="flex flex-col gap-3 rounded-lg border border-pewter bg-felt p-4" aria-labelledby="batch-ops-h" data-testid="batch-operations">
  <div class="flex items-center gap-2">
    <h2 id="batch-ops-h" class="text-sm font-semibold text-bone">Batch operations ({ops.length})</h2>
    <div class="ml-auto flex items-center gap-2">
      <Button size="sm" icon={ListPlus} onclick={addOp}>Add operation</Button>
    </div>
  </div>

  {#if ops.length === 0}
    <EmptyState icon={ListPlus} title="No operations defined" description="Add an operation to build the batch." />
  {:else}
    <ol class="flex flex-col gap-2" data-testid="batch-op-list">
      {#each ops as op, index (op.id)}
        <li class="flex flex-wrap items-end gap-2 rounded-md border border-pewter p-3" data-testid="batch-op">
          <span class="w-6 self-center font-mono text-xs text-lichen">{index + 1}.</span>
          <label class="flex w-36 flex-col gap-1 text-xs text-lichen">
            <span>Type</span>
            <Select options={TYPE_OPTIONS} bind:value={op.type} data-testid="batch-op-type" />
          </label>
          <label class="flex w-48 flex-col gap-1 text-xs text-lichen">
            <span>Key</span>
            <TextInput mono placeholder="Key" bind:value={op.key} data-testid="batch-op-key" />
          </label>
          {#if Number(op.type) === OP_PUT}
            <label class="flex w-48 flex-col gap-1 text-xs text-lichen">
              <span>Value</span>
              <TextInput placeholder="Value" bind:value={op.value} data-testid="batch-op-value" />
            </label>
          {/if}
          {#if Number(op.type) === OP_RANGE}
            <label class="flex w-48 flex-col gap-1 text-xs text-lichen">
              <span>Range end</span>
              <TextInput mono placeholder="End key (exclusive)" bind:value={op.rangeEnd} data-testid="batch-op-range-end" />
            </label>
          {/if}
          <div class="ml-auto flex gap-1">
            <IconButton icon={ChevronUp} label="Move up" disabled={index === 0} onclick={() => move(index, -1)} />
            <IconButton icon={ChevronDown} label="Move down" disabled={index === ops.length - 1} onclick={() => move(index, 1)} />
            <IconButton icon={Trash2} label="Remove operation" variant="danger" onclick={() => removeOp(op.id)} />
          </div>
        </li>
      {/each}
    </ol>
  {/if}

  <div class="flex gap-2">
    <Button variant="primary" size="sm" icon={Play} {busy} onclick={() => void execute()}>Execute batch</Button>
    <Button variant="ghost" size="sm" onclick={reset}>Reset</Button>
  </div>

  {#if response !== null}
    {#if committedRevision > 0}
      <p class="flex flex-col gap-0.5 text-sm text-bone" data-testid="batch-revision">
        <span>Committed at revision <span class="font-mono tabular-nums" data-testid="batch-revision-value">{String(committedRevision)}</span></span>
        <span class="text-xs text-lichen">The single store revision every put and delete in this batch committed at.</span>
      </p>
    {:else}
      <p class="text-sm text-lichen" data-testid="batch-revision-none">No put or delete in this batch; nothing was committed.</p>
    {/if}
  {/if}
</section>

{#if response !== null}
  <section class="flex flex-col gap-3" aria-labelledby="batch-results-h" data-testid="batch-results">
    <h2 id="batch-results-h" class="text-sm font-semibold text-bone">Batch results</h2>
    <Table caption="Batch results" columns={resultColumns} rows={resultRows} rowkey={(r) => String(r.index)} pageSize={10} data-testid="batch-result-table">
      {#snippet empty()}
        <EmptyState title="No individual results" description="The batch ran with no per-operation results." />
      {/snippet}
    </Table>
  </section>
{/if}
