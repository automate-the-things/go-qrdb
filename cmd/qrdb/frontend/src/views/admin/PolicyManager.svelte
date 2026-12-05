<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Policies (Access > Policies): the tenant's ABAC policies, creating one
  (?sheet=create-policy), and a policy's detail with enable/disable and
  delete (?sheet=policy-<name>).
-->
<script lang="ts">
  import type { ABACEffect, ABACPolicy, Client } from "@qrdb/sdk";
  import { isABACPolicyEnabled } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { FilePlus, RefreshCw } from "@lucide/svelte";
  import { showToast } from "$stores/toast.svelte.ts";
  import { Button, ConfirmDialog, Field, Select, Sheet, Table, TextInput, Toggle } from "../../components/ui/index.ts";
  import type { Column } from "../../components/ui/index.ts";
  import { closeSheet, openSheet, routerStore } from "../../lib/router/index.ts";
  import { errorText } from "../cluster/cluster-form.ts";

  let { client }: { client: Client } = $props();

  let policies = $state<ABACPolicy[]>([]);
  let listError = $state("");
  let listBusy = $state(false);
  let busy = $state(false);

  let detail = $state<ABACPolicy | null>(null);
  let detailError = $state("");
  let confirmDelete = $state(false);
  // Identity of the latest detail lookup; a newer one or closing drops it.
  let detailRequest = 0;

  let name = $state("");
  let description = $state("");
  let priority = $state("");
  let enabled = $state(true);
  let roles = $state("");
  let users = $state("");
  let groups = $state("");
  let ruleName = $state("");
  let ruleEffect = $state<ABACEffect>("allow");
  let actions = $state("");
  let resources = $state("");
  let nameError = $state("");
  let priorityError = $state("");
  let actionsError = $state("");
  let resourcesError = $state("");

  let sheet = $derived(routerStore.sheet ?? "");
  let createOpen = $derived(sheet === "create-policy");
  let detailName = $derived(sheet.startsWith("policy-") ? sheet.slice("policy-".length) : null);

  const columns: Column<ABACPolicy>[] = [
    { id: "name", label: "Policy", mono: true, sortable: true, value: (p) => p.metadata.name },
    { id: "status", label: "Status", sortable: true, value: (p) => (isABACPolicyEnabled(p) ? "Enabled" : "Disabled") },
    { id: "priority", label: "Priority", numeric: true, sortable: true, value: (p) => p.metadata.priority ?? 0 },
    { id: "rules", label: "Rules", numeric: true, sortable: true, value: (p) => p.spec.rules?.length ?? 0 },
    { id: "description", label: "Description", value: (p) => p.metadata.description ?? "" },
  ];

  const effects = [
    { value: "allow", label: "Allow" },
    { value: "deny", label: "Deny" },
  ];

  /** Comma-separated entries, trimmed, blanks dropped. */
  function parseList(text: string): string[] {
    return text
      .split(",")
      .map((s) => s.trim())
      .filter((s) => s !== "");
  }

  function listText(values: readonly string[] | undefined): string {
    return values && values.length > 0 ? values.join(", ") : "None";
  }

  async function loadPolicies(): Promise<void> {
    listBusy = true;
    try {
      policies = await client.abacPolicies.list();
      listError = "";
    } catch (err: unknown) {
      listError = `The server did not return the policies: ${errorText(err)}. Check the connection and that you may manage policies, then refresh.`;
      showToast("error", `Policies were not loaded: ${errorText(err)}.`);
    } finally {
      listBusy = false;
    }
  }

  async function loadDetail(policyName: string): Promise<void> {
    const request = ++detailRequest;
    const known = policies.find((p) => p.metadata.name === policyName) ?? null;
    detail = known;
    detailError = "";
    try {
      const got = await client.abacPolicies.get(policyName, known?.metadata.tenant || undefined);
      if (request === detailRequest) detail = got;
    } catch (err: unknown) {
      if (request === detailRequest) {
        detailError = `The server did not return policy ${policyName}: ${errorText(err)}. Refresh the list; it may have been deleted.`;
      }
    }
  }

  $effect(() => {
    const n = detailName;
    if (n === null) {
      detailRequest++;
      return;
    }
    void loadDetail(n);
  });

  function openCreate(): void {
    name = "";
    description = "";
    priority = "";
    enabled = true;
    roles = "";
    users = "";
    groups = "";
    ruleName = "";
    ruleEffect = "allow";
    actions = "";
    resources = "";
    nameError = "";
    priorityError = "";
    actionsError = "";
    resourcesError = "";
    openSheet("create-policy");
  }

  async function create(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    const policyName = name.trim();
    const actionList = parseList(actions);
    const resourceList = parseList(resources);
    const prio = priority.trim();
    nameError = policyName === "" ? "Enter a name for the policy, unique within the tenant." : "";
    priorityError = prio !== "" && !/^-?\d+$/.test(prio) ? "Enter a whole number, or leave it empty." : "";
    actionsError = actionList.length === 0 ? "Enter at least one action, for example read or *." : "";
    resourcesError = resourceList.length === 0 ? "Enter at least one resource pattern, for example /secrets/**." : "";
    if (nameError || priorityError || actionsError || resourcesError) return;

    const roleList = parseList(roles);
    const userList = parseList(users);
    const groupList = parseList(groups);
    const policy: ABACPolicy = {
      apiVersion: "abac.qrdb.io/v1",
      kind: "Policy",
      metadata: {
        name: policyName,
        ...(description.trim() !== "" ? { description: description.trim() } : {}),
        ...(prio !== "" ? { priority: Number(prio) } : {}),
      },
      spec: {
        ...(enabled ? {} : { enabled: false }),
        subjects: {
          ...(roleList.length > 0 ? { roles: roleList } : {}),
          ...(userList.length > 0 ? { users: userList } : {}),
          ...(groupList.length > 0 ? { groups: groupList } : {}),
        },
        rules: [
          {
            name: ruleName.trim() !== "" ? ruleName.trim() : policyName,
            effect: ruleEffect,
            actions: actionList,
            resources: resourceList,
          },
        ],
      },
    };
    busy = true;
    try {
      const stored = await client.abacPolicies.create(policy);
      showToast("success", `Policy ${stored.metadata.name} created${isABACPolicyEnabled(stored) ? "" : " (disabled)"}`);
      closeSheet();
      await loadPolicies();
    } catch (err: unknown) {
      showToast("error", `Policy ${policyName} was not created: ${errorText(err)}.`);
    } finally {
      busy = false;
    }
  }

  async function setEnabled(on: boolean): Promise<void> {
    if (detail === null) return;
    // A plain copy: the document goes to the client verbatim, not as reactive state.
    const current: ABACPolicy = $state.snapshot(detail);
    const spec = { ...current.spec };
    if (on) delete spec.enabled;
    else spec.enabled = false;
    busy = true;
    try {
      detail = await client.abacPolicies.update({ ...current, spec });
      showToast("success", `Policy ${current.metadata.name} ${on ? "enabled" : "disabled"}`);
      await loadPolicies();
    } catch (err: unknown) {
      // Show the stored state again: the switch did not take.
      detail = { ...current };
      showToast("error", `Policy ${current.metadata.name} was not ${on ? "enabled" : "disabled"}: ${errorText(err)}.`);
    } finally {
      busy = false;
    }
  }

  async function remove(): Promise<void> {
    const current = detail;
    const n = detailName;
    if (n === null) return;
    busy = true;
    try {
      await client.abacPolicies.delete(n, current?.metadata.tenant || undefined);
      showToast("success", `Policy ${n} deleted`);
      confirmDelete = false;
      closeSheet();
      await loadPolicies();
    } catch (err: unknown) {
      confirmDelete = false;
      showToast("error", `Policy ${n} was not deleted: ${errorText(err)}.`);
    } finally {
      busy = false;
    }
  }

  onMount(() => {
    void loadPolicies();
  });
</script>

<div class="flex flex-col gap-8" data-testid="policies-page">
  <header class="flex flex-wrap items-start justify-between gap-3">
    <div>
      <h1 class="text-2xl font-semibold">Policies</h1>
      <p class="text-sm text-lichen">Allow or deny actions on resources by role, user or group with ABAC policies.</p>
    </div>
    <div class="flex flex-wrap gap-2">
      <Button icon={RefreshCw} busy={listBusy} onclick={() => void loadPolicies()} data-testid="policies-refresh">Refresh</Button>
      <Button variant="primary" icon={FilePlus} onclick={openCreate} data-testid="policies-create">Create policy</Button>
    </div>
  </header>

  {#if listError !== "" && policies.length === 0}
    <p role="alert" class="text-sm" data-testid="policies-error">{listError}</p>
  {/if}
  <Table
    {columns}
    rows={policies}
    rowkey={(p) => p.metadata.name}
    caption="Policies"
    filterable
    onrowclick={(p) => openSheet(`policy-${p.metadata.name}`)}
    data-testid="policies-table"
  >
    {#snippet empty()}No policies yet. Create a policy to allow or deny access beyond the roles.{/snippet}
  </Table>
</div>

<Sheet
  open={createOpen}
  title="Create policy"
  description="A policy with one rule: who it applies to, what it allows or denies, and on which resources."
  onclose={closeSheet}
  data-testid="policy-create-sheet"
>
  <form id="policy-create-form" class="flex flex-col gap-4" onsubmit={(e) => void create(e)} novalidate>
    <Field label="Name" hint="Unique within the tenant." required error={nameError}>
      {#snippet control(c)}<TextInput {...c} mono bind:value={name} placeholder="deny-secrets" data-testid="policy-name" />{/snippet}
    </Field>
    <Field label="Description">
      {#snippet control(c)}<TextInput {...c} bind:value={description} data-testid="policy-description" />{/snippet}
    </Field>
    <Field label="Priority" hint="Higher is evaluated first; empty is 0." error={priorityError}>
      {#snippet control(c)}<TextInput {...c} mono bind:value={priority} placeholder="0" data-testid="policy-priority" />{/snippet}
    </Field>
    <Toggle bind:checked={enabled} label="Enabled" hint="A disabled policy is stored but not evaluated." data-testid="policy-enabled" />
    <Field label="Roles" hint="Role names separated by commas.">
      {#snippet control(c)}<TextInput {...c} mono bind:value={roles} placeholder="auditor" data-testid="policy-roles" />{/snippet}
    </Field>
    <Field label="Users" hint="Usernames separated by commas.">
      {#snippet control(c)}<TextInput {...c} mono bind:value={users} data-testid="policy-users" />{/snippet}
    </Field>
    <Field label="Groups" hint="Group names separated by commas.">
      {#snippet control(c)}<TextInput {...c} mono bind:value={groups} data-testid="policy-groups" />{/snippet}
    </Field>
    <Field label="Rule name" hint="Empty uses the policy name.">
      {#snippet control(c)}<TextInput {...c} mono bind:value={ruleName} data-testid="policy-rule-name" />{/snippet}
    </Field>
    <Field label="Effect">
      {#snippet control(c)}<Select {...c} options={effects} bind:value={ruleEffect} data-testid="policy-effect" />{/snippet}
    </Field>
    <Field label="Actions" hint="Separated by commas; * matches every action." required error={actionsError}>
      {#snippet control(c)}<TextInput {...c} mono bind:value={actions} placeholder="read, write" data-testid="policy-actions" />{/snippet}
    </Field>
    <Field label="Resources" hint="Glob patterns separated by commas." required error={resourcesError}>
      {#snippet control(c)}<TextInput {...c} mono bind:value={resources} placeholder="/secrets/**" data-testid="policy-resources" />{/snippet}
    </Field>
  </form>
  {#snippet footer()}
    <Button variant="primary" type="submit" form="policy-create-form" {busy} data-testid="policy-create-submit"
      >Create policy</Button
    >
  {/snippet}
</Sheet>

<Sheet
  open={detailName !== null}
  title={detailName === null ? "" : `Policy ${detailName}`}
  description="The policy as the server stores it."
  onclose={closeSheet}
  data-testid="policy-detail-sheet"
>
  {#if detailError !== ""}
    <p role="alert" class="text-sm" data-testid="policy-detail-error">{detailError}</p>
  {/if}
  {#if detail !== null}
    {@const p = detail}
    <div class="flex flex-col gap-4" data-testid="policy-detail">
      <Toggle
        checked={isABACPolicyEnabled(p)}
        label="Enabled"
        hint="A disabled policy is stored but not evaluated."
        disabled={busy}
        onchange={(on) => void setEnabled(on)}
        data-testid="policy-detail-enabled"
      />
      <dl class="flex flex-col gap-3 text-sm">
        <div><dt class="text-lichen">Tenant</dt><dd class="break-all font-mono">{p.metadata.tenant ?? ""}</dd></div>
        <div><dt class="text-lichen">Description</dt><dd>{p.metadata.description ?? ""}</dd></div>
        <div><dt class="text-lichen">Priority</dt><dd class="font-mono">{p.metadata.priority ?? 0}</dd></div>
        <div><dt class="text-lichen">Roles</dt><dd class="font-mono">{listText(p.spec.subjects?.roles)}</dd></div>
        <div><dt class="text-lichen">Users</dt><dd class="font-mono">{listText(p.spec.subjects?.users)}</dd></div>
        <div><dt class="text-lichen">Groups</dt><dd class="font-mono">{listText(p.spec.subjects?.groups)}</dd></div>
        <div><dt class="text-lichen">Created</dt><dd>{p.metadata.created ?? ""}</dd></div>
        <div><dt class="text-lichen">Updated</dt><dd>{p.metadata.updated ?? ""}</dd></div>
      </dl>
      <section class="flex flex-col gap-2" aria-label="Rules">
        <h2 class="text-base font-semibold">Rules</h2>
        {#each p.spec.rules ?? [] as rule (rule.name)}
          <div class="rounded border border-pewter p-3 text-sm" data-testid="policy-rule">
            <div class="font-mono">{rule.name}</div>
            <div>{rule.effect === "deny" ? "Deny" : "Allow"} <span class="font-mono">{rule.actions.join(", ")}</span></div>
            <div class="break-all font-mono text-lichen">{rule.resources.join(", ")}</div>
          </div>
        {/each}
      </section>
    </div>
  {/if}
  {#snippet footer()}
    {#if detailName !== null}
      <Button variant="danger" disabled={detail === null} onclick={() => (confirmDelete = true)} data-testid="policy-delete"
        >Delete policy</Button
      >
    {/if}
  {/snippet}
</Sheet>

<ConfirmDialog
  bind:open={confirmDelete}
  title="Delete policy"
  message={detailName === null
    ? ""
    : `Delete policy ${detailName}. Its rules stop applying at once and it cannot be recovered.`}
  confirmLabel="Delete policy"
  {busy}
  onconfirm={remove}
  data-testid="policy-delete-confirm"
/>
