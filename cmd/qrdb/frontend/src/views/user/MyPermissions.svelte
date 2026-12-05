<!--
  MyPermissions: the authenticated caller's own effective permissions
  (roles.listOwnPermissions; GET /permissions/own in the browser,
  RoleBinding.ListOwnPermissions on the desktop), wildcards expanded, each
  with its tenancy scope. Read-only and identity-gated: every authenticated
  caller may open it, and it shows that caller's grants and no one else's.
-->
<script lang="ts">
  import type { Client, PermissionInfo, PermissionScope } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { CircleAlert, RefreshCw, ShieldCheck } from "@lucide/svelte";
  import { Button, EmptyState, Skeleton, Table } from "../../components/ui/index.ts";
  import type { Column } from "../../components/ui/index.ts";

  let { client }: { client: Client } = $props();

  let permissions = $state<PermissionInfo[] | null>(null);
  let loading = $state(false);
  let error = $state("");

  // Every scope but cross confines a grant to a tenant, never to records:
  // the RBAC check compares the caller's tenant with the target tenant and
  // makes no record-ownership check (pkg/auth/rbac/rbac.go). self-strict
  // confines every caller, the system tenant included, to its own tenant.
  const SCOPE_LABELS: Readonly<Record<PermissionScope, string>> = {
    self: "Own tenant",
    cross: "All tenants",
    "tenant-only": "Own tenant (strict)",
    "self-strict": "Own tenant only",
  };

  function scopeLabel(scope: string): string {
    return SCOPE_LABELS[scope as PermissionScope] ?? scope;
  }

  const columns: readonly Column<PermissionInfo>[] = [
    { id: "name", label: "Permission", sortable: true, mono: true },
    { id: "resource", label: "Resource", sortable: true },
    { id: "action", label: "Action", sortable: true },
    { id: "scope", label: "Scope", sortable: true, value: (p) => scopeLabel(p.scope) },
  ];

  async function refresh(): Promise<void> {
    loading = true;
    error = "";
    try {
      permissions = await client.roles.listOwnPermissions();
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      error = `The server did not return your permissions: ${msg}. Check the connection, then retry.`;
      permissions = null;
    } finally {
      loading = false;
    }
  }

  onMount(() => {
    void refresh();
  });
</script>

<div class="flex flex-col gap-6" data-testid="my-permissions-page">
  <header class="flex items-start justify-between gap-4">
    <div>
      <h1 class="text-2xl font-semibold">My permissions</h1>
      <p class="text-sm text-lichen">
        What you may do, and in which tenants, as the server resolves your roles.
      </p>
    </div>
    <Button
      icon={RefreshCw}
      busy={loading}
      onclick={() => void refresh()}
      data-testid="my-permissions-refresh">Refresh</Button
    >
  </header>

  {#if error !== ""}
    <div
      role="alert"
      class="flex items-start gap-3 rounded-lg border border-wax px-4 py-3 text-sm"
      data-testid="my-permissions-error"
    >
      <CircleAlert class="h-5 w-5 shrink-0 text-wax" aria-hidden="true" />
      <p class="flex-1">{error}</p>
    </div>
  {/if}

  {#if permissions === null}
    {#if error === ""}<Skeleton lines={4} label="Loading your permissions" />{/if}
  {:else if permissions.length === 0}
    <EmptyState
      icon={ShieldCheck}
      title="You hold no permissions"
      description="No role grants you a permission yet. Ask a tenant admin to assign you a role."
      data-testid="my-permissions-empty"
    />
  {:else}
    <Table
      {columns}
      rows={permissions}
      rowkey={(p) => `${p.name}|${p.scope}`}
      caption="My permissions"
      filterable
      filterLabel="Filter permissions"
      data-testid="my-permissions-table"
    >
      {#snippet cell(p, col)}
        {#if col.id === "scope"}
          <span data-testid="my-permissions-scope">{scopeLabel(p.scope)}</span>
        {:else}
          {String((p as unknown as Record<string, unknown>)[col.id] ?? "")}
        {/if}
      {/snippet}
    </Table>
  {/if}
</div>
