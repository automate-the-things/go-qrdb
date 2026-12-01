<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  DelegationPolicies: the signed-in tenant's own standing delegation
  policies, each naming a service principal, a scope that only narrows the
  principal's own grants and a maximum lifetime (/certs/delegate/policies,
  certs:delegate). The server lists and writes only the caller's own tenant,
  so the panel belongs to the caller and not to any one tenant's sheet: the
  form is always shown, including for the first policy, and a refusal (403
  for a caller without certs:delegate, or any other error) is the server's,
  shown as a toast.
-->
<script lang="ts">
  import type { Client, DelegationPolicy } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { Trash2 } from "@lucide/svelte";
  import { Button, ConfirmDialog, Field, IconButton, Table, TextInput, type Column } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { errorText } from "../../tenantDefault.ts";
  import Panel from "../Panel.svelte";

  let { client }: { client: Client } = $props();

  let policies: DelegationPolicy[] = $state([]);
  let loading = $state(true);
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
      policies = await client.certs.listDelegationPolicies();
    } catch (err: unknown) {
      showToast("error", errorText(err, "The delegation policies did not load. Check the connection and refresh."));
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

  onMount(() => {
    void load();
  });
</script>

<div class="flex flex-col gap-4" data-testid="delegation-policies">
  <Panel
    title="Your delegation policies"
    description="Policies you create apply to your own tenant: each lets a service principal act inside it, within a scope and a lifetime."
  >
    {#if loading && policies.length === 0}
      <p class="text-sm text-lichen" data-testid="delegation-loading">Loading delegation policies…</p>
    {:else if policies.length === 0}
      <p class="text-sm text-lichen" data-testid="delegation-empty">No delegation policies. No service can act in your tenant.</p>
    {:else}
      <Table {columns} rows={policies} rowkey={(p) => p.principal} caption="Your delegation policies" data-testid="delegation-table">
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
          <TextInput {...a} bind:value={principal} oninput={() => (principalError = "")} data-testid="delegation-principal" />
        {/snippet}
      </Field>
      <Field label="Scope" hint="Permissions, separated by commas, such as users:read.">
        {#snippet control(a)}
          <TextInput {...a} bind:value={scope} data-testid="delegation-scope" />
        {/snippet}
      </Field>
      <Field label="Max lifetime" hint="A duration, such as 1h. Empty means the server default.">
        {#snippet control(a)}
          <TextInput {...a} bind:value={ttl} data-testid="delegation-ttl" />
        {/snippet}
      </Field>
      <div>
        <Button variant="primary" type="submit" busy={saving} data-testid="delegation-save">Save policy</Button>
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
  data-testid="delegation-delete-confirm"
/>
