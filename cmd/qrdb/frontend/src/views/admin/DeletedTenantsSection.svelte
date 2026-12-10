<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Deleted tenants section of the Tenants page: the retired tenant ids (a
  deleted tenant's id can never be used again), a page at a time, and
  Reconcile, which removes from the connected node the directories those
  tenants left behind and reports what it removed, skipped and could not
  remove.
-->
<script lang="ts">
  import type { Client, DeletedTenant, ReconcileDeletedTenantsResponse } from "@qrdb/sdk";
  import { DEFAULT_TENANT_ISOLATION_TYPE, TransportError } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { ChevronRight, RefreshCw, Trash2 } from "@lucide/svelte";
  import { showToast } from "$stores/toast.svelte.ts";
  import { Button, ConfirmDialog, Table } from "../../components/ui/index.ts";
  import type { Column } from "../../components/ui/index.ts";
  import { errorText } from "./tenantDefault.ts";

  let { client, pageSize = 50 }: { client: Client; pageSize?: number } = $props();

  let tombstones = $state<DeletedTenant[]>([]);
  let nextPageToken = $state("");
  let loading = $state(false);
  let listError = $state("");
  /** True once a first page has been read: only then may the list say it is empty. */
  let listed = $state(false);
  /**
   * True while the last first-page read answered 404/501: the server has no
   * tenant service, so there is nothing to reconcile and Reconcile is hidden.
   */
  let noTenantService = $state(false);

  let confirmReconcile = $state(false);
  let reconciling = $state(false);
  let report = $state<ReconcileDeletedTenantsResponse | null>(null);
  let reconcileError = $state("");

  const columns: Column<DeletedTenant>[] = [
    { id: "id", label: "Tenant", mono: true, sortable: true },
    { id: "name", label: "Name", sortable: true, value: (d) => d.name ?? "" },
    { id: "isolationType", label: "Isolation", value: (d) => d.isolationType ?? DEFAULT_TENANT_ISOLATION_TYPE },
    { id: "volumePool", label: "Volume pool", mono: true, value: (d) => d.volumePool ?? "" },
    { id: "deletedAt", label: "Deleted", sortable: true },
  ];

  /**
   * Reads the first page (`more` false) or appends the next one. Only a
   * successful answer says what the list holds: a refusal keeps the pages
   * already shown and the continuation token, so Show more can retry.
   */
  async function load(more: boolean): Promise<void> {
    loading = true;
    try {
      const page = await client.tenants.listDeleted(
        more ? { pageSize, pageToken: nextPageToken } : { pageSize },
      );
      tombstones = more ? [...tombstones, ...page.tombstones] : [...page.tombstones];
      nextPageToken = page.nextPageToken ?? "";
      listError = "";
      listed = true;
      noTenantService = false;
    } catch (err: unknown) {
      // A server without the tenant service (404/501) has no deleted
      // tenants to list: the empty state says so, as the tenant list does.
      if (!more && err instanceof TransportError && (err.statusCode === 404 || err.statusCode === 501)) {
        tombstones = [];
        nextPageToken = "";
        listError = "";
        listed = true;
        noTenantService = true;
        return;
      }
      if (!more) listed = false;
      // 503 is the sealed window (SEALED, SEAL_STATE_UNCONFIRMED): the
      // tombstones are there, the node will not read them yet.
      if (err instanceof TransportError && err.statusCode === 503) {
        listError = `Deleted tenants are unavailable: ${errorText(err, "the node is sealed")}. Unseal the node or wait until it has confirmed its seal state, then select ${more ? "Show more" : "Refresh"}.`;
        return;
      }
      listError = `Could not list deleted tenants: ${errorText(err, "the server refused")}. Check that you may list tenants and that the node is reachable, then select ${more ? "Show more" : "Refresh"}.`;
    } finally {
      loading = false;
    }
  }

  async function reconcile(): Promise<void> {
    reconciling = true;
    try {
      const r = await client.tenants.reconcileDeleted();
      report = r;
      reconcileError = "";
      const failed = r.failed?.length ?? 0;
      const reclaimed = r.reclaimed?.length ?? 0;
      if (failed > 0) {
        showToast("error", `Reconciled with ${failed} failure${failed === 1 ? "" : "s"}: see the report below`);
      } else {
        showToast("success", `Reconciled: ${reclaimed} director${reclaimed === 1 ? "y" : "ies"} removed`);
      }
    } catch (err: unknown) {
      report = null;
      reconcileError = `Could not reconcile deleted tenants: ${errorText(err, "the server refused")}. Check that you may reconcile deleted tenants on this node, then retry.`;
      showToast("error", reconcileError);
    } finally {
      reconciling = false;
      confirmReconcile = false;
    }
  }

  onMount(() => {
    void load(false);
  });
</script>

<section
  aria-labelledby="deleted-tenants-title"
  class="flex flex-col gap-3 rounded-lg border border-pewter bg-felt px-4 py-4"
  data-testid="deleted-tenants"
>
  <div class="flex flex-wrap items-start justify-between gap-3">
    <div>
      <h2 id="deleted-tenants-title" class="text-base font-medium">Deleted tenants</h2>
      <p class="text-sm text-lichen">
        A deleted tenant's id is retired and can never be used again. Reconcile removes the
        directories they left on this node.
      </p>
    </div>
    <div class="flex flex-wrap gap-2">
      <Button
        icon={RefreshCw}
        busy={loading}
        onclick={() => void load(false)}
        data-testid="deleted-tenants-refresh">Refresh</Button
      >
      {#if !noTenantService}
        <Button
          variant="danger"
          icon={Trash2}
          onclick={() => (confirmReconcile = true)}
          data-testid="deleted-tenants-reconcile">Reconcile</Button
        >
      {/if}
    </div>
  </div>

  {#if listError !== ""}
    <p role="alert" class="text-sm text-wax" data-testid="deleted-tenants-error">{listError}</p>
  {/if}

  <Table
    {columns}
    rows={tombstones}
    rowkey={(d) => d.id}
    caption="Deleted tenants"
    data-testid="deleted-tenants-table"
  >
    {#snippet empty()}{#if listed}No tenants have been deleted.{:else if listError !== ""}The deleted tenants could not be read.{:else}Reading deleted tenants…{/if}{/snippet}
  </Table>

  {#if nextPageToken !== ""}
    <div>
      <Button
        size="sm"
        icon={ChevronRight}
        busy={loading}
        onclick={() => void load(true)}
        data-testid="deleted-tenants-more">Show more</Button
      >
    </div>
  {/if}

  {#if reconcileError !== ""}
    <p role="alert" class="text-sm text-wax" data-testid="deleted-tenants-reconcile-error">
      {reconcileError}
    </p>
  {/if}

  {#if report !== null}
    <div
      role="status"
      class="flex flex-col gap-2 border-t border-pewter pt-3 text-sm"
      data-testid="deleted-tenants-report"
    >
      <p data-testid="deleted-tenants-report-summary">
        Reconciled {report.inspected} deleted tenant{report.inspected === 1 ? "" : "s"}:
        <span class="tabular-nums">{report.reclaimed?.length ?? 0}</span> removed,
        <span class="tabular-nums">{report.skipped?.length ?? 0}</span> skipped,
        <span class="tabular-nums">{report.failed?.length ?? 0}</span> failed.
      </p>
      {#if (report.reclaimed?.length ?? 0) > 0}
        <h3 class="font-medium">Removed</h3>
        <ul class="flex flex-col gap-1" data-testid="deleted-tenants-report-reclaimed">
          {#each report.reclaimed ?? [] as r (`${r.tenantId}:${r.path}`)}
            <li><span class="font-mono">{r.tenantId}</span> <span class="font-mono text-lichen">{r.path}</span></li>
          {/each}
        </ul>
      {/if}
      {#if (report.skipped?.length ?? 0) > 0}
        <h3 class="font-medium">Skipped</h3>
        <ul class="flex flex-col gap-1" data-testid="deleted-tenants-report-skipped">
          {#each report.skipped ?? [] as s, i (`${s.tenantId}:${s.path ?? ""}:${i}`)}
            <li>
              <span class="font-mono">{s.tenantId}</span>
              {#if s.path}<span class="font-mono text-lichen">{s.path}</span>{/if}: {s.reason}
            </li>
          {/each}
        </ul>
      {/if}
      {#if (report.failed?.length ?? 0) > 0}
        <h3 class="font-medium text-wax">Could not remove</h3>
        <ul class="flex flex-col gap-1" data-testid="deleted-tenants-report-failed">
          {#each report.failed ?? [] as f, i (`${f.tenantId}:${f.op}:${i}`)}
            <li>
              <span class="font-mono">{f.tenantId}</span>
              {#if f.path}<span class="font-mono text-lichen">{f.path}</span>{/if}: {f.op} failed: {f.error}
            </li>
          {/each}
        </ul>
        <p class="text-lichen">
          Fix the cause named for each one on this node, such as a permission or a directory still
          in use, then reconcile again.
        </p>
      {/if}
    </div>
  {/if}
</section>

<ConfirmDialog
  bind:open={confirmReconcile}
  title="Reconcile deleted tenants"
  message="Remove from this node every directory a deleted tenant left behind. Their data cannot be recovered afterwards."
  confirmLabel="Reconcile"
  busy={reconciling}
  onconfirm={reconcile}
  data-testid="deleted-tenants-reconcile-confirm"
/>
