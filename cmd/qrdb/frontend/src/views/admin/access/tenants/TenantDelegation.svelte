<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  TenantDelegation: the tenant's standing delegation policies, each naming a
  service principal, a scope that only narrows the principal's own grants
  and a maximum lifetime (/certs/delegate/policies, certs:delegate). The
  server reads and writes only the caller's own tenant, so the tab is enabled
  only when the caller's tenant is confirmed as the sheet's (the signed-in
  identity, or the tenant the server's own list names); any other sheet,
  and an unconfirmed caller, says so instead of listing. REST only.
-->
<script lang="ts">
  import type { Client, DelegationPolicy } from "@qrdb/sdk";
  import { NotImplementedError } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { Trash2 } from "@lucide/svelte";
  import { Button, ConfirmDialog, Field, IconButton, Table, TextInput, type Column } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { identityStore } from "$stores/identity.svelte.ts";
  import { errorText } from "../../tenantDefault.ts";
  import Panel from "../Panel.svelte";

  let { client, tenantId }: { client: Client; tenantId: string } = $props();

  // The tenant the server's own policy list names: the list is always the
  // caller tenant's, so a policy in it confirms which tenant signed in.
  let listedTenant: string | null = $state(null);
  // Delegation is enabled only on a confirmed match: the signed-in identity
  // names this tenant, or the server's list does. An unknown caller tenant
  // never owns a sheet, since the server writes the caller's tenant and not
  // the sheet's.
  const own = $derived(
    (identityStore.loaded && identityStore.tenantId !== "" && identityStore.tenantId === tenantId) ||
      listedTenant === tenantId,
  );

  let policies: DelegationPolicy[] = $state([]);
  let loading = $state(true);
  let unsupported = $state(false);
  let principal = $state("");
  let scope = $state("");
  let ttl = $state("");
  let principalError = $state("");
  let saving = $state(false);
  let removing: string | null = $state(null);

  const columns: readonly Column<DelegationPolicy>[] = [
    { id: "principal", label: "Principal", sortable: true },
    { id: "scope", label: "Scope", value: (p) => p.scope.join(", ") },
    { id: "ttl", label: "Max lifetime" },
    { id: "actions", label: "" },
  ];

  async function load(): Promise<void> {
    loading = true;
    try {
      const listed = await client.certs.listDelegationPolicies();
      if (listed.length > 0) listedTenant = listed[0]!.tenantId;
      policies = listed;
    } catch (err: unknown) {
      if (err instanceof NotImplementedError) unsupported = true;
      else showToast("error", errorText(err, "The delegation policies did not load. Check the connection and refresh."));
    } finally {
      loading = false;
    }
  }

  async function put(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    if (principal.trim() === "") {
      principalError = "Enter the service principal the policy is for.";
      return;
    }
    saving = true;
    try {
      const p = await client.certs.putDelegationPolicy({
        principal: principal.trim(),
        scope: scope
          .split(",")
          .map((s) => s.trim())
          .filter((s) => s !== ""),
        ...(ttl.trim() !== "" ? { ttl: ttl.trim() } : {}),
      });
      showToast("success", `Saved the delegation policy for ${p.principal}`);
      principal = "";
      scope = "";
      ttl = "";
      await load();
    } catch (err: unknown) {
      showToast("error", errorText(err, "The policy was not saved. Check the scope and lifetime and try again."));
    } finally {
      saving = false;
    }
  }

  async function remove(): Promise<void> {
    if (removing === null) return;
    const name = removing;
    try {
      await client.certs.deleteDelegationPolicy(name);
      showToast("success", `Deleted the delegation policy for ${name}`);
      await load();
    } catch (err: unknown) {
      showToast("error", errorText(err, "The policy was not deleted. Try again."));
    } finally {
      removing = null;
    }
  }

  // The list is the caller tenant's own, so reading it is safe on any sheet;
  // it is shown only once it confirms this sheet's tenant.
  onMount(() => {
    void load();
  });
</script>

{#if loading && !own}
  <p class="text-sm text-lichen" data-testid="tenant-delegation-loading">Loading delegation policies…</p>
{:else if unsupported}
  <p class="text-sm text-lichen" data-testid="tenant-delegation-unsupported">
    Delegation policies run over the REST API only. Use the web client or qrdb ca delegate policy.
  </p>
{:else if !own}
  <p class="text-sm text-lichen" data-testid="tenant-delegation-other">
    Delegation policies are written by the tenant itself, and this session is not confirmed as tenant {tenantId}. Sign in to
    tenant {tenantId} to manage its policies.
  </p>
{:else}
  <div class="flex flex-col gap-4">
    <Panel title="Delegation policies" description="Service principals this tenant lets act inside it, within a scope and a lifetime.">
      {#if policies.length === 0}
        <p class="text-sm text-lichen" data-testid="tenant-delegation-empty">No delegation policies. No service can act in this tenant.</p>
      {:else}
        <Table {columns} rows={policies} rowkey={(p) => p.principal} caption="Delegation policies" data-testid="tenant-delegation-table">
          {#snippet cell(p, col)}
            {#if col.id === "scope"}
              <span class="font-mono text-xs">{p.scope.join(", ")}</span>
            {:else if col.id === "ttl"}
              {p.ttl}
            {:else if col.id === "actions"}
              <IconButton icon={Trash2} label="Delete the policy for {p.principal}" onclick={() => (removing = p.principal)} />
            {:else}
              <span class="font-mono">{p.principal}</span>
            {/if}
          {/snippet}
        </Table>
      {/if}
    </Panel>

    <Panel title="Put a policy" description="Writing a principal's policy again replaces it.">
      <form novalidate class="grid gap-3 md:grid-cols-3" onsubmit={(e) => void put(e)}>
        <Field label="Principal" required error={principalError}>
          {#snippet control(a)}
            <TextInput {...a} bind:value={principal} oninput={() => (principalError = "")} data-testid="tenant-delegation-principal" />
          {/snippet}
        </Field>
        <Field label="Scope" hint="Permissions, separated by commas, such as users:read.">
          {#snippet control(a)}
            <TextInput {...a} bind:value={scope} data-testid="tenant-delegation-scope" />
          {/snippet}
        </Field>
        <Field label="Max lifetime" hint="A duration, such as 1h. Empty means the server default.">
          {#snippet control(a)}
            <TextInput {...a} bind:value={ttl} data-testid="tenant-delegation-ttl" />
          {/snippet}
        </Field>
        <div>
          <Button variant="primary" type="submit" busy={saving} data-testid="tenant-delegation-save">Save policy</Button>
        </div>
      </form>
    </Panel>
  </div>

  <ConfirmDialog
    open={removing !== null}
    title="Delete delegation policy"
    message="Delete the policy for {removing ?? ''}. Its next delegation mint is refused. Delegations already minted run to their expiry unless revoked."
    confirmLabel="Delete policy"
    danger
    onconfirm={remove}
    oncancel={() => (removing = null)}
    data-testid="tenant-delegation-delete-confirm"
  />
{/if}
