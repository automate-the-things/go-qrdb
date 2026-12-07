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

  The vector store page: the namespace picker and its info, then the browse,
  search and maintenance sections. Sheets are deep links: ?sheet=vec-ns-create,
  vec-upsert, vec-batch and vec-v-<namespace>/<id>.
-->
<script lang="ts">
  import type { Client } from "@qrdb/sdk";
  import { untrack } from "svelte";
  import { Hexagon, Plus, RefreshCw, Trash2 } from "@lucide/svelte";
  import { Button, ConfirmDialog, EmptyState, IconButton, Select, Table, Tabs } from "../../components/ui/index.ts";
  import type { Column } from "../../components/ui/index.ts";
  import { closeSheet, openSheet, routerStore } from "../../lib/router/index.ts";
  import { showToast } from "../../stores/toast.svelte.ts";
  import VectorBatchSheet from "../../components/vector/VectorBatchSheet.svelte";
  import VectorBrowseSection from "../../components/vector/VectorBrowseSection.svelte";
  import VectorDetailSheet from "../../components/vector/VectorDetailSheet.svelte";
  import VectorMaintenanceSection from "../../components/vector/VectorMaintenanceSection.svelte";
  import VectorNamespaceSheet from "../../components/vector/VectorNamespaceSheet.svelte";
  import VectorSearchSection from "../../components/vector/VectorSearchSection.svelte";
  import VectorUpsertSheet from "../../components/vector/VectorUpsertSheet.svelte";
  import {
    BATCH_SHEET,
    CREATE_NS_SHEET,
    UPSERT_SHEET,
    errMessage,
    namespaceInfoView,
    parseVectorSheet,
    unsafeNumericId,
    vectorSheet,
    type NamespaceInfoView,
  } from "../../components/vector/vector.ts";

  let { client }: { client: Client } = $props();

  const vector = $derived(client.vector);

  const TABS = [
    { value: "browse", label: "Browse" },
    { value: "search", label: "Search" },
    { value: "maintenance", label: "Maintenance" },
  ];

  interface NamespaceRow {
    index: number;
    namespace: string;
  }

  const nsColumns: Column<NamespaceRow>[] = [
    { id: "index", label: "#", numeric: true, mono: true, width: "w-12", sortable: true, value: (r) => r.index },
    { id: "namespace", label: "Namespace", sortable: true, mono: true, value: (r) => r.namespace },
  ];

  let tab = $state("browse");
  let namespaces: string[] = $state([]);
  let selected = $state("");
  let info: NamespaceInfoView | null = $state(null);
  let loading = $state(false);
  let deleteNsOpen = $state(false);
  let deleteVectorId: string | null = $state(null);
  let browse: VectorBrowseSection | undefined = $state();

  const nsRows = $derived(namespaces.map((namespace, i) => ({ index: i + 1, namespace })));
  const nsOptions = $derived(namespaces.map((n) => ({ value: n, label: n })));

  /** The vector sheet's target; an id past 2^53 never reaches getVector. */
  const target = $derived.by(() => {
    const t = parseVectorSheet(routerStore.sheet);
    if (t === null || unsafeNumericId(t.id) !== null) return null;
    return t;
  });

  // infoGen counts namespace selections; an info read applies only while
  // its selection is current.
  let infoGen = 0;

  async function loadNamespaces(): Promise<void> {
    if (vector === null) return;
    loading = true;
    try {
      const resp = await vector.listNamespaces({});
      namespaces = resp.namespaces.map((ns) =>
        typeof ns === "string" ? ns : String((ns as unknown as Record<string, unknown>).namespace ?? JSON.stringify(ns)),
      );
    } catch (err: unknown) {
      showToast("error", errMessage(err));
    } finally {
      loading = false;
    }
  }

  async function loadInfo(): Promise<void> {
    const namespace = selected;
    if (vector === null || namespace === "") return;
    const g = infoGen;
    try {
      const raw = await vector.getNamespaceInfo({ namespace });
      if (g !== infoGen || selected !== namespace) return;
      info = namespaceInfoView(raw);
    } catch (err: unknown) {
      if (g !== infoGen || selected !== namespace) return;
      showToast("error", errMessage(err));
    }
  }

  async function refresh(): Promise<void> {
    await loadNamespaces();
    if (selected !== "") await browse?.load();
  }

  async function deleteNamespace(): Promise<void> {
    deleteNsOpen = false;
    const namespace = selected;
    if (vector === null || namespace === "") return;
    loading = true;
    try {
      await vector.deleteNamespace({ namespace });
      showToast("success", `Namespace "${namespace}" deleted.`);
      selected = "";
      if (routerStore.sheet !== "") closeSheet();
      await loadNamespaces();
    } catch (err: unknown) {
      showToast("error", errMessage(err));
    } finally {
      loading = false;
    }
  }

  async function deleteVector(): Promise<void> {
    const id = deleteVectorId;
    deleteVectorId = null;
    const namespace = selected;
    if (vector === null || id === null || namespace === "") return;
    try {
      await vector.deleteVector({ namespace, id });
      showToast("success", `Vector "${id}" deleted from namespace "${namespace}".`);
      if (target !== null) closeSheet();
      await browse?.load();
    } catch (err: unknown) {
      showToast("error", errMessage(err));
    }
  }

  function openVector(rawId: unknown): void {
    const unsafe = unsafeNumericId(rawId);
    if (unsafe !== null) {
      showToast(
        "error",
        `Vector id ${unsafe} exceeds the largest exact numeric id (${Number.MAX_SAFE_INTEGER}); the list cannot identify it exactly, so it cannot be opened for editing.`,
      );
      return;
    }
    openSheet(vectorSheet(selected, String(rawId)));
  }

  async function created(): Promise<void> {
    closeSheet();
    await loadNamespaces();
  }

  async function upserted(close: boolean): Promise<void> {
    if (close) closeSheet();
    await browse?.load();
  }

  // The URL leads: a vector sheet selects its namespace; the upsert and batch
  // sheets need a selected namespace, and an unsafe id never opens.
  function followSheet(sheet: string): void {
    const t = parseVectorSheet(sheet);
    if (t !== null) {
      if (unsafeNumericId(t.id) !== null) {
        showToast(
          "error",
          `Vector id ${t.id} exceeds the largest exact numeric id (${Number.MAX_SAFE_INTEGER}); it cannot be opened for editing.`,
        );
        closeSheet();
        return;
      }
      if (selected !== t.namespace) selected = t.namespace;
      tab = "browse";
      return;
    }
    if ((sheet === UPSERT_SHEET || sheet === BATCH_SHEET) && selected === "") closeSheet();
  }

  $effect(() => {
    if (vector !== null) untrack(() => void loadNamespaces());
  });

  // Every selection change, to a namespace or to none, drops the old info.
  $effect(() => {
    void selected;
    untrack(() => {
      infoGen++;
      info = null;
      // The browse section loads the info once its list arrives; the other
      // tabs have no list, so they load it at selection.
      if (tab !== "browse") void loadInfo();
    });
  });

  $effect(() => {
    const sheet = routerStore.sheet;
    untrack(() => followSheet(sheet));
  });
</script>

<div class="flex flex-col gap-6">
  <header class="flex flex-wrap items-start justify-between gap-4">
    <div>
      <h1 class="text-2xl font-semibold text-bone">Vector store</h1>
      <p class="mt-1 text-sm text-lichen">Manage namespaces and vectors, and run similarity searches.</p>
    </div>
    <div class="flex items-center gap-2">
      <Button icon={RefreshCw} busy={loading} disabled={vector === null} onclick={() => void refresh()}>Refresh</Button>
    </div>
  </header>

  {#if vector === null}
    <EmptyState icon={Hexagon} title="No vector API" description="Vector database support is not enabled on the connected QRDB server." />
  {:else}
    <div class="flex flex-wrap items-end gap-2">
      <label class="flex w-72 flex-col gap-1 text-sm text-lichen">
        <span>Namespace</span>
        <Select options={nsOptions} placeholder="Select a namespace" bind:value={selected} disabled={loading} data-testid="vector-namespace-select" />
      </label>
      <IconButton icon={Plus} label="Create namespace" variant="secondary" size="md" onclick={() => openSheet(CREATE_NS_SHEET)} />
      {#if selected !== ""}
        <IconButton icon={Trash2} label="Delete namespace" variant="danger" size="md" onclick={() => (deleteNsOpen = true)} />
      {/if}
    </div>

    {#if selected !== "" && info !== null}
      <dl class="grid grid-cols-2 gap-4 rounded-lg border border-pewter bg-felt p-4 md:grid-cols-4" data-testid="vector-namespace-info">
        <div>
          <dt class="text-xs text-lichen">Vectors</dt>
          <dd class="font-mono text-xl text-bone tabular-nums" data-testid="vector-info-count">{info.vectorCount}</dd>
        </div>
        <div>
          <dt class="text-xs text-lichen">Dimensions</dt>
          <dd class="font-mono text-xl text-bone tabular-nums" data-testid="vector-info-dimension">{info.dimension}</dd>
        </div>
        <div>
          <dt class="text-xs text-lichen">Distance metric</dt>
          <dd class="text-xl text-bone" data-testid="vector-info-metric">{info.distanceMetric}</dd>
        </div>
        <div>
          <dt class="text-xs text-lichen">Index type</dt>
          <dd class="text-xl text-bone" data-testid="vector-info-index">{info.indexType}</dd>
        </div>
      </dl>
    {/if}

    <Tabs label="Vector store" tabs={TABS} bind:value={tab}>
      {#snippet panel(value)}
        {#if selected === ""}
          {#if value === "browse"}
            <Table
              caption="Namespaces"
              columns={nsColumns}
              rows={nsRows}
              rowkey={(r) => r.namespace}
              onrowclick={(r) => (selected = r.namespace)}
              data-testid="vector-namespace-table"
            >
              {#snippet empty()}
                {#if !loading}
                  <EmptyState
                    icon={Hexagon}
                    title="No namespaces found"
                    description="Create a namespace to get started."
                    actionLabel="Create namespace"
                    actionIcon={Plus}
                    onaction={() => openSheet(CREATE_NS_SHEET)}
                  />
                {/if}
              {/snippet}
            </Table>
          {:else}
            <EmptyState icon={Hexagon} title="No namespace selected" description="Select a namespace above to work with its vectors." />
          {/if}
        {:else}
          {#key selected}
            {#if value === "browse"}
              <VectorBrowseSection
                bind:this={browse}
                {vector}
                namespace={selected}
                dimension={info?.dimension ?? 0}
                onopen={openVector}
                onupsert={() => openSheet(UPSERT_SHEET)}
                onbatch={() => openSheet(BATCH_SHEET)}
                onlisted={() => void loadInfo()}
              />
            {:else if value === "search"}
              <VectorSearchSection {vector} namespace={selected} />
            {:else}
              <VectorMaintenanceSection {vector} namespace={selected} />
            {/if}
          {/key}
        {/if}
      {/snippet}
    </Tabs>

    <VectorNamespaceSheet open={routerStore.sheet === CREATE_NS_SHEET} {vector} onclose={closeSheet} oncreated={() => void created()} />
    <VectorUpsertSheet
      open={routerStore.sheet === UPSERT_SHEET && selected !== ""}
      {vector}
      namespace={selected}
      onclose={closeSheet}
      onupserted={() => void upserted(true)}
    />
    <VectorBatchSheet
      open={routerStore.sheet === BATCH_SHEET && selected !== ""}
      {vector}
      namespace={selected}
      onclose={closeSheet}
      onupserted={() => void upserted(false)}
    />
    <VectorDetailSheet
      target={target !== null && target.namespace === selected ? target : null}
      {vector}
      onclose={closeSheet}
      onchanged={() => void browse?.load()}
      ondelete={(id) => (deleteVectorId = id)}
    />

    <ConfirmDialog
      open={deleteNsOpen}
      title="Delete namespace"
      message={`Are you sure you want to delete namespace "${selected}"? This will permanently remove all vectors in this namespace.`}
      confirmLabel="Delete"
      danger
      onconfirm={deleteNamespace}
      oncancel={() => (deleteNsOpen = false)}
      data-testid="vector-namespace-delete-confirm"
    />
    <ConfirmDialog
      open={deleteVectorId !== null}
      title="Delete vector"
      message={`Are you sure you want to delete vector "${deleteVectorId ?? ""}" from namespace "${selected}"?`}
      confirmLabel="Delete"
      danger
      onconfirm={deleteVector}
      oncancel={() => (deleteVectorId = null)}
      data-testid="vector-delete-confirm"
    />
  {/if}
</div>
