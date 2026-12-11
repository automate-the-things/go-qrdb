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
-->
<script lang="ts">
  import type { Client, TenantInfo, ListTenantsResponse } from "@qrdb/sdk";
  import { TransportError } from "@qrdb/sdk";
  import type { Column, RowClickEvent } from "../../components/core/DataTable/types.ts";
  import { onMount } from "svelte";
  import { CrudTable } from "../../components/core/CrudTable";
  import { showToast } from "$stores/toast.svelte.ts";
  import { errorText } from "./tenantDefault.ts";
  import PageHeader from "../../components/PageHeader.svelte";
  import TenantDetail from "./TenantDetail.svelte";
  import TenantLifecycleSection from "./TenantLifecycleSection.svelte";
  import DeletedTenantsSection from "./DeletedTenantsSection.svelte";
  import TenantCreateSheet from "./tenants/TenantCreateSheet.svelte";
  import TenantBarrierActions from "./tenants/TenantBarrierActions.svelte";
  import TenantBarrierInitSheet from "./tenants/TenantBarrierInitSheet.svelte";
  import TenantHoldersSheet from "./tenants/TenantHoldersSheet.svelte";
  import TenantUnsealSheet from "./tenants/TenantUnsealSheet.svelte";
  import TenantEnableEncryptionSheet from "./tenants/TenantEnableEncryptionSheet.svelte";
  import { CREATE_TENANT_SHEET, parseBarrierSheet } from "./tenants/tenant-sheets.ts";
  import { closeSheet, openSheet, routerStore } from "../../lib/router/index.ts";

  let { client }: { client: Client } = $props();

  /** The open sheet named by the URL's `?sheet=`, or "". */
  let sheet = $derived(routerStore.sheet ?? "");

  /** The per-tenant barrier sheet `?sheet=<kind>-<tenant id>` names, or null. */
  let barrierSheet = $derived(parseBarrierSheet(sheet));
  let barrierTenant = $derived(barrierSheet?.tenantId ?? "");

  // ---------------------------------------------------------------------------
  // State
  // ---------------------------------------------------------------------------

  let tenants: TenantInfo[] = $state([]);
  let loading: boolean = $state(true);

  /** Controls visibility of the quota detail panel. */
  let showQuotaDetail: boolean = $state(false);

  /** The tenant ID whose quotas are being edited. */
  let quotaDetailTenantId: string = $state("");

  // ---------------------------------------------------------------------------
  // Columns
  // ---------------------------------------------------------------------------

  const columns: Column<TenantInfo>[] = [
    {
      id: "id",
      header: "ID",
      accessor: "id",
      sortable: true,
      width: "25%",
    },
    {
      id: "name",
      header: "Name",
      accessor: "name",
      sortable: true,
      filterable: true,
      filterType: "text",
    },
    {
      // Operator text: no render callback, which the DataTable would pass
      // to {@html}; the plain accessor value is escaped.
      id: "description",
      header: "Description",
      accessor: (row) => row.description ?? "",
      sortable: true,
      filterable: true,
      filterType: "text",
    },
    {
      id: "isolationType",
      header: "Isolation",
      accessor: (row: TenantInfo) => row.isolationType ?? "prefix",
      sortable: true,
      render: (value: unknown) => {
        switch (value) {
          case "barrier":
            return `<span class="badge badge-secondary badge-sm">barrier</span>`;
          case "volume":
            return `<span class="badge badge-accent badge-sm">volume</span>`;
          case "raft":
            return `<span class="badge badge-primary badge-sm">raft</span>`;
          default:
            return `<span class="badge badge-info badge-sm">prefix</span>`;
        }
      },
    },
    {
      id: "createdAt",
      header: "Created At",
      accessor: "createdAt",
      sortable: true,
    },
    {
      id: "updatedAt",
      header: "Updated At",
      accessor: "updatedAt",
      sortable: true,
    },
    {
      id: "quotas",
      header: "Quotas",
      accessor: (row: TenantInfo) => (row.quotas != null ? "Custom" : "Default"),
      sortable: false,
      render: (value: unknown) =>
        value === "Custom"
          ? `<span class="badge badge-accent badge-sm">Custom</span>`
          : `<span class="badge badge-ghost badge-sm">Default</span>`,
    },
  ];

  // ---------------------------------------------------------------------------
  // Actions
  // ---------------------------------------------------------------------------

  /**
   * Why the server refused the tenant list, shown in place of the empty state:
   * "No tenants found." under a refusal would say the list is empty when the
   * server never gave it.
   */
  let listError = $state<string | null>(null);

  /** Fetches the tenant list from the server. */
  async function fetchTenants(): Promise<void> {
    try {
      loading = true;
      const response: ListTenantsResponse = await client.tenants.list();
      tenants = [...(response.tenants ?? [])];
      listError = null;
    } catch (err: unknown) {
      if (err instanceof TransportError && (err.statusCode === 404 || err.statusCode === 501 || err.statusCode === 503)) {
        tenants = [];
        listError = null;
      } else {
        const msg = errorText(err, "Failed to fetch tenants");
        tenants = [];
        listError = msg;
        showToast("error", msg);
      }
    } finally {
      loading = false;
    }
  }

  /** Opens the create sheet; its URL is `#/access/tenants?sheet=create-tenant`. */
  function handleCreate(): void {
    openSheet(CREATE_TENANT_SHEET);
  }

  /** Deletes selected tenants by their row indices. */
  async function handleDeleteSelected(indices: Set<number>): Promise<void> {
    const selected = [...indices]
      .map((i) => tenants[i])
      .filter((t): t is TenantInfo => t !== undefined);
    const failed: string[] = [];
    let deletedCount = 0;
    for (const tenant of selected) {
      try {
        await client.tenants.delete(tenant.id);
        deletedCount++;
      } catch {
        failed.push(tenant.id);
      }
    }
    if (failed.length === 0) {
      showToast("success", `Deleted ${deletedCount} tenant${deletedCount !== 1 ? "s" : ""}.`);
    } else {
      const msg = `Deleted ${deletedCount} tenant${deletedCount !== 1 ? "s" : ""} (${failed.length} failed: ${failed.join(", ")}).`;
      showToast("error", msg);
    }
    // A deleted tenant's id is now retired: re-read the deleted list too.
    if (deletedCount > 0) deletedListVersion++;
    await fetchTenants();
  }

  /** Bumped to re-mount the deleted-tenants section so it re-reads its list. */
  let deletedListVersion: number = $state(0);

  /** Opens the quota detail panel for a tenant row that was clicked. */
  function handleSelectRow(event: RowClickEvent<TenantInfo>): void {
    quotaDetailTenantId = event.row.id;
    showQuotaDetail = true;
  }

  /** Closes the quota detail panel and refreshes the tenant list. */
  function handleQuotaDetailBack(): void {
    showQuotaDetail = false;
    quotaDetailTenantId = "";
    void fetchTenants();
  }

  // ---------------------------------------------------------------------------
  // Lifecycle
  // ---------------------------------------------------------------------------

  onMount(() => {
    void fetchTenants();
  });
</script>

{#if showQuotaDetail}
  <TenantDetail {client} tenantId={quotaDetailTenantId} onBack={handleQuotaDetailBack} />

{:else}
  <!-- Tenant list -->
  <PageHeader title="Tenants" description="Manage tenant isolation, quotas, and encryption barriers" />
  <div class="flex flex-col gap-6">
    <CrudTable
      title="Tenants"
      data={tenants}
      {columns}
      {loading}
      pageSize={10}
      showCreate={true}
      showDelete={true}
      createLabel="Create Tenant"
      deleteLabel="Delete Selected"
      emptyMessage={listError ?? "No tenants found."}
      oncreateclick={handleCreate}
      ondeleteselected={handleDeleteSelected}
      onrowclick={handleSelectRow}
    />

    <!-- Per-tenant barrier actions: each opens its sheet by URL. -->
    {#if tenants.length > 0}
      <TenantBarrierActions {tenants} />
    {/if}

    {#if tenants.length > 0}
      <TenantLifecycleSection {client} {tenants} onchanged={fetchTenants} />
    {/if}

    {#key deletedListVersion}
      <DeletedTenantsSection {client} />
    {/key}
  </div>
{/if}

<TenantCreateSheet
  {client}
  open={sheet === CREATE_TENANT_SHEET}
  onclose={closeSheet}
  oncreated={() => void fetchTenants()}
/>

<TenantBarrierInitSheet
  {client}
  open={barrierSheet?.kind === "barrier-init"}
  tenantId={barrierTenant}
  onclose={closeSheet}
  onchanged={() => void fetchTenants()}
/>

<TenantHoldersSheet
  {client}
  open={barrierSheet?.kind === "holders"}
  tenantId={barrierTenant}
  onclose={closeSheet}
/>

<TenantUnsealSheet
  {client}
  open={barrierSheet?.kind === "unseal"}
  tenantId={barrierTenant}
  onclose={closeSheet}
  onchanged={() => void fetchTenants()}
/>

<TenantEnableEncryptionSheet
  {client}
  open={barrierSheet?.kind === "enable-encryption"}
  tenantId={barrierTenant}
  onclose={closeSheet}
  onchanged={() => void fetchTenants()}
/>
