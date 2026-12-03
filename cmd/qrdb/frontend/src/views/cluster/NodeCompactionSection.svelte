<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Node compaction section of the Cluster page: the policy that compacts the
  node keyspace (cluster metadata, not any database), by revision count or by
  age.
-->
<script lang="ts">
  import type { Client, DatabaseCompactionConfig } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { showToast } from "$stores/toast.svelte.ts";
  import { Button, Field, Select, Skeleton, TextInput } from "../../components/ui/index.ts";
  import { errorText, parseId } from "./cluster-form.ts";

  let { client }: { client: Client } = $props();

  let loaded = $state(false);
  let loadError = $state("");
  let mode = $state("off");
  let revisions = $state("");
  let period = $state("");
  let formError = $state("");
  let busy = $state(false);

  const modes = [
    { value: "off", label: "Off" },
    { value: "revision", label: "Keep recent revisions" },
    { value: "period", label: "Keep recent history" },
  ] as const;

  function apply(policy: DatabaseCompactionConfig | undefined): void {
    mode = policy?.mode ?? "off";
    revisions = policy?.retainRevisions === undefined ? "" : String(policy.retainRevisions);
    period = policy?.retainPeriod ?? "";
  }

  async function load(): Promise<void> {
    try {
      apply(await client.admin.nodeCompaction());
      loadError = "";
      loaded = true;
    } catch (err: unknown) {
      loadError = `The node did not return its compaction policy: ${errorText(err)}. Check the connection, then reload the page.`;
    }
  }

  function policy(): DatabaseCompactionConfig | undefined | null {
    if (mode === "revision") {
      const n = parseId(revisions);
      return n === null ? null : { mode: "revision", retainRevisions: n };
    }
    if (mode === "period") {
      const p = period.trim();
      return /^(\d+(\.\d+)?(ns|us|µs|ms|s|m|h))+$/.test(p) ? { mode: "period", retainPeriod: p } : null;
    }
    return undefined;
  }

  async function save(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    const next = policy();
    if (next === null) {
      formError =
        mode === "revision"
          ? "Enter how many revisions to keep, 1 or more."
          : "Enter how much history to keep as a duration, for example 24h.";
      return;
    }
    formError = "";
    busy = true;
    try {
      apply(await client.admin.setNodeCompaction(next));
      showToast("success", "Node compaction saved");
    } catch (err: unknown) {
      showToast("error", `${errorText(err)}.`);
    } finally {
      busy = false;
    }
  }

  onMount(() => {
    void load();
  });
</script>

<section
  aria-labelledby="cluster-compaction-title"
  class="rounded-lg border border-pewter bg-felt"
  data-testid="node-compaction-card"
>
  <h2 id="cluster-compaction-title" class="border-b border-pewter px-4 py-3 text-base font-medium">
    Node compaction
  </h2>
  <div class="flex flex-col gap-4 px-4 py-4">
    <p class="text-sm text-lichen">
      Compacts the node keyspace, the cluster's own metadata. Each database keeps its own policy.
    </p>
    {#if loadError !== ""}
      <p role="alert" class="text-sm" data-testid="node-compaction-error">{loadError}</p>
    {:else if !loaded}
      <Skeleton lines={2} label="Loading node compaction" />
    {:else}
      <form class="flex flex-col gap-4 sm:flex-row sm:items-end" onsubmit={(e) => void save(e)} novalidate>
        <Field label="Node compaction mode">
          {#snippet control(c)}<Select {...c} options={modes} bind:value={mode} data-testid="node-compaction-mode" />{/snippet}
        </Field>
        {#if mode === "revision"}
          <Field label="Node retain revisions" required error={formError}>
            {#snippet control(c)}<TextInput {...c} type="number" bind:value={revisions} data-testid="node-compaction-revisions" />{/snippet}
          </Field>
        {:else if mode === "period"}
          <Field label="Node retain period" hint="A duration, for example 24h." required error={formError}>
            {#snippet control(c)}<TextInput {...c} mono bind:value={period} data-testid="node-compaction-period" />{/snippet}
          </Field>
        {/if}
        <Button variant="primary" type="submit" {busy} data-testid="node-compaction-save">Save node compaction</Button>
      </form>
    {/if}
  </div>
</section>
