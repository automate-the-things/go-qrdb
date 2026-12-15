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
<!--
  RoleReconcileReport: renders the server's built-in role reconcile report,
  either one tenant's (RoleClient.reconcileBuiltIn) or the all-tenant pass's
  (RoleClient.reconcileBuiltInAllTenants). It shows what the server says
  and decides nothing.
-->
<script lang="ts" module>
  import type { ReconcileAllTenantsRolesResponse, ReconcileRolesResponse } from "@qrdb/sdk";

  export type RoleReconcileReportData =
    | { kind: "tenant"; report: ReconcileRolesResponse }
    | { kind: "all"; report: ReconcileAllTenantsRolesResponse };
</script>

<script lang="ts">
  let { data, onclose }: { data: RoleReconcileReportData; onclose: () => void } = $props();

  const tenants: readonly ReconcileRolesResponse[] = $derived(
    data.kind === "tenant" ? [data.report] : data.report.tenants,
  );
  const skipped = $derived(data.kind === "all" ? data.report.skipped : []);
  const failed = $derived(data.kind === "all" ? data.report.failed : []);
</script>

<section
  class="flex flex-col gap-4 rounded-lg border border-base-300 p-4"
  aria-label="Reconcile report"
  data-testid="role-reconcile-report"
>
  <div class="flex items-center justify-between">
    <h2 class="text-lg font-semibold">
      {data.kind === "all" ? "Reconcile report: every tenant" : "Reconcile report"}
    </h2>
    <button class="btn btn-ghost btn-sm" onclick={onclose} data-testid="role-reconcile-report-close">Close</button>
  </div>

  {#if failed.length > 0}
    <div class="alert alert-warning" role="status" data-testid="role-reconcile-partial">
      Partial pass: {failed.length} {failed.length === 1 ? "tenant" : "tenants"} failed
    </div>
  {/if}

  {#each tenants as t (t.tenantId)}
    <div class="flex flex-col gap-2" data-testid="role-reconcile-tenant" data-tenant-id={t.tenantId}>
      <h3 class="font-semibold">Tenant <span class="font-mono">{t.tenantId}</span></h3>
      {#if t.roles.length === 0}
        <p class="text-sm text-base-content/70" data-testid="role-reconcile-agree">
          Built-in roles already agree with this server
        </p>
      {:else}
        <table class="table table-sm">
          <thead>
            <tr><th>Role</th><th>ID</th><th>Change</th><th>Added</th><th>Removed</th></tr>
          </thead>
          <tbody>
            {#each t.roles as r (r.roleId)}
              <tr data-testid="role-reconcile-row" data-role-id={r.roleId}>
                <td>{r.name}</td>
                <td class="font-mono">{r.roleId}</td>
                <td>{r.created ? "created" : "updated"}</td>
                <td class="font-mono">{r.added.join(", ")}</td>
                <td class="font-mono">{r.removed.join(", ")}</td>
              </tr>
            {/each}
          </tbody>
        </table>
      {/if}
    </div>
  {/each}

  {#if skipped.length > 0}
    <div class="flex flex-col gap-2" data-testid="role-reconcile-skipped">
      <h3 class="font-semibold">Skipped</h3>
      <table class="table table-sm">
        <thead><tr><th>Tenant</th><th>Reason</th><th>Detail</th></tr></thead>
        <tbody>
          {#each skipped as s (s.tenantId)}
            <tr>
              <td class="font-mono">{s.tenantId}</td>
              <td>{s.reason}</td>
              <td>{s.detail ?? ""}</td>
            </tr>
          {/each}
        </tbody>
      </table>
    </div>
  {/if}

  {#if failed.length > 0}
    <div class="flex flex-col gap-2" data-testid="role-reconcile-failed">
      <h3 class="font-semibold">Failed</h3>
      <table class="table table-sm">
        <thead><tr><th>Tenant</th><th>Error</th></tr></thead>
        <tbody>
          {#each failed as f (f.tenantId)}
            <tr>
              <td class="font-mono">{f.tenantId}</td>
              <td>{f.error}</td>
            </tr>
          {/each}
        </tbody>
      </table>
    </div>
  {/if}
</section>
