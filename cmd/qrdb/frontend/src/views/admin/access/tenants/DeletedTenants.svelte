<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  DeletedTenants: the retired tenant ids (GET /v1/tenants/deleted/list), a
  page at a time, and reconcile (POST /v1/tenants/deleted/reconcile), which
  removes what deleted tenants left on this node. Both are REST only: the
  desktop client has no binding for them, so the section says so.
-->
<script lang="ts">
  import type { Client, DeletedTenant, ReconcileDeletedTenantsReport } from "@qrdb/sdk";
  import { NotImplementedError, TransportError } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { RefreshCw } from "@lucide/svelte";
  import { Button, ConfirmDialog, Table, type Column } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { errorText } from "../../tenantDefault.ts";
  import Panel from "../Panel.svelte";

  let { client }: { client: Client } = $props();

  const PAGE_SIZE = 50;

  let rows: DeletedTenant[] = $state([]);
  let nextToken = $state("");
  let loading = $state(true);
  let error = $state("");
  let unsupported = $state(false);
  let confirmReconcile = $state(false);
  let reconciling = $state(false);
  let report: ReconcileDeletedTenantsReport | null = $state(null);

  const columns: readonly Column<DeletedTenant>[] = [
    { id: "id", label: "ID", sortable: true },
    { id: "name", label: "Name", sortable: true },
    { id: "isolationType", label: "Isolation", value: (t) => t.isolationType ?? "prefix" },
    { id: "deletedAt", label: "Deleted", sortable: true },
    { id: "state", label: "State", value: (t) => (t.state === "undone" ? "Undone create" : "Retired") },
  ];

  async function load(more = false): Promise<void> {
    loading = true;
    try {
      const page = await client.tenants.listDeleted(more ? { pageSize: PAGE_SIZE, pageToken: nextToken } : { pageSize: PAGE_SIZE });
      rows = more ? [...rows, ...page.tombstones] : [...page.tombstones];
      nextToken = page.nextPageToken ?? "";
      error = "";
    } catch (err: unknown) {
      if (err instanceof NotImplementedError) {
        unsupported = true;
      } else if (err instanceof TransportError && [404, 501, 503].includes(err.statusCode ?? 0)) {
        // A daemon without tenancy has no deleted tenants: an empty list.
        rows = [];
        nextToken = "";
        error = "";
      } else {
        error = errorText(err, "The deleted tenants did not load. Check the connection and refresh.");
      }
    } finally {
      loading = false;
    }
  }

  async function reconcile(): Promise<void> {
    reconciling = true;
    try {
      report = await client.tenants.reconcileDeleted();
      const failed = report.failed?.length ?? 0;
      showToast(
        failed > 0 ? "warning" : "success",
        `Reconciled ${report.inspected} deleted tenant${report.inspected === 1 ? "" : "s"}: ${report.reclaimed?.length ?? 0} reclaimed, ${failed} failed.`,
      );
      confirmReconcile = false;
    } catch (err: unknown) {
      showToast("error", errorText(err, "The reconcile did not run. Check the connection and try again."));
    } finally {
      reconciling = false;
    }
  }

  onMount(() => void load());
</script>

<Panel title="Deleted tenants" data-testid="deleted-tenants">
  {#snippet actions()}
    {#if !unsupported}
      <Button size="sm" variant="ghost" icon={RefreshCw} busy={loading} onclick={() => void load()} aria-label="Refresh the deleted tenants">
        Refresh
      </Button>
      <Button size="sm" onclick={() => (confirmReconcile = true)} data-testid="deleted-tenants-reconcile">Reconcile</Button>
    {/if}
  {/snippet}
  {#if unsupported}
    <p class="text-sm text-lichen" data-testid="deleted-tenants-unsupported">
      The deleted tenants are listed over the REST API only. Use the qrdb CLI or the web client.
    </p>
  {:else if error !== ""}
    <p class="text-sm text-wax" role="alert" data-testid="deleted-tenants-error">{error}</p>
  {:else}
    <div class="flex flex-col gap-3">
      <p class="text-sm text-lichen">A deleted tenant's ID is retired for good. Reconcile removes what deleted tenants left on this node.</p>
      <Table {columns} {rows} rowkey={(t) => t.id} caption="Deleted tenants" data-testid="deleted-tenants-table">
        {#snippet cell(t, col)}
          {#if col.id === "id"}
            <span class="font-mono">{t.id}</span>
          {:else if col.id === "name"}
            {t.name ?? ""}
          {:else if col.id === "isolationType"}
            {t.isolationType ?? "prefix"}
          {:else if col.id === "deletedAt"}
            <span class="tabular text-lichen">{t.deletedAt}</span>
          {:else}
            {t.state === "undone" ? "Undone create" : "Retired"}
          {/if}
        {/snippet}
        {#snippet empty()}No deleted tenants.{/snippet}
      </Table>
      {#if nextToken !== ""}
        <div class="flex justify-end">
          <Button size="sm" busy={loading} onclick={() => void load(true)} data-testid="deleted-tenants-more">Load more</Button>
        </div>
      {/if}
      {#if report !== null}
        <div class="flex flex-col gap-1 text-sm text-bone" data-testid="deleted-tenants-report">
          <p>Inspected {report.inspected}; reclaimed {report.reclaimed?.length ?? 0}; skipped {report.skipped?.length ?? 0}; failed {report.failed?.length ?? 0}.</p>
          {#each report.failed ?? [] as f (f.tenantId + f.op + (f.path ?? ""))}
            <p class="text-wax"><span class="font-mono">{f.tenantId}</span>: {f.op} {f.path ?? ""} failed: {f.error}</p>
          {/each}
        </div>
      {/if}
    </div>
  {/if}
</Panel>

<ConfirmDialog
  bind:open={confirmReconcile}
  title="Reconcile deleted tenants"
  message="Remove the directories and data that deleted tenants left on this node. Live tenants are not touched."
  confirmLabel="Reconcile"
  busy={reconciling}
  onconfirm={reconcile}
  data-testid="deleted-tenants-reconcile-confirm"
/>
