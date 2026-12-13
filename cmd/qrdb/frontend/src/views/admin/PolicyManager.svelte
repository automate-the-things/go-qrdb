<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Policies (Access > Policies): the tenant's stored ABAC policy documents,
  which the evaluator does not read (docs/auth/abac.md, Enabled), creating one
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
  // The detail switch. A click flips it at once; every new detail document,
  // the stored one reloaded after a refused update included, sets it back to
  // what that document says, even when the value is the same as before.
  let detailEnabled = $derived(detail !== null && isABACPolicyEnabled(detail));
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
  let rolesError = $state("");
  let usersError = $state("");
  let groupsError = $state("");

  // Upper bound on the pages read when resolving subject names.
  const MAX_PAGES = 100;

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
    rolesError = "";
    usersError = "";
    groupsError = "";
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
    rolesError = "";
    usersError = "";
    groupsError = "";
    if (nameError || priorityError || actionsError || resourcesError) return;

    busy = true;
    try {
      await submitPolicy(policyName, prio, actionList, resourceList);
    } finally {
      busy = false;
    }
  }

  /**
   * Every item of a paged listing, page by page until the server reports no
   * further page (bounded, so a server that never says so cannot spin).
   */
  async function allPages<T>(
    fetchPage: (page: number) => Promise<{ items: readonly T[] | null | undefined; hasMore?: boolean }>,
  ): Promise<T[]> {
    const out: T[] = [];
    for (let page = 1; page <= MAX_PAGES; page++) {
      const { items, hasMore } = await fetchPage(page);
      out.push(...(items ?? []));
      if (!hasMore || (items ?? []).length === 0) break;
    }
    return out;
  }

  /** The IDs of the named entries, and the names no entry carries. */
  function idsFor(names: string[], known: readonly { id: string; name: string }[]): { ids: string[]; missing: string[] } {
    const byName = new Map(known.map((k) => [k.name, k.id]));
    const ids: string[] = [];
    const missing: string[] = [];
    for (const n of names) {
      const id = byName.get(n);
      if (id === undefined) missing.push(n);
      else if (!ids.includes(id)) ids.push(id);
    }
    return { ids, missing };
  }

  /**
   * Resolves the role, user and group names the form takes to the IDs the
   * evaluator matches (it compares a caller's subject, role and group IDs
   * literally and never resolves a name), so a policy names its subjects by
   * ID. Returns null after naming every unknown entry in its field.
   */
  async function resolveSubjects(
    roleNames: string[],
    userNames: string[],
    groupNames: string[],
  ): Promise<ABACPolicy["spec"]["subjects"] | null> {
    const [knownRoles, knownUsers, knownGroups] = await Promise.all([
      roleNames.length === 0
        ? []
        : allPages(async (page) => {
            const r = await client.roles.list({ page });
            return { items: r.roles, hasMore: r.hasMore };
          }),
      userNames.length === 0
        ? []
        : allPages(async (page) => {
            const r = await client.users.list({ page });
            return { items: r.users, hasMore: r.hasMore };
          }),
      groupNames.length === 0
        ? []
        : allPages(async (page) => {
            const r = await client.groups.list({ page });
            return { items: r.groups, hasMore: r.hasMore };
          }),
    ]);
    const r = idsFor(roleNames, knownRoles);
    const u = idsFor(
      userNames,
      knownUsers.map((x) => ({ id: x.id, name: x.username })),
    );
    const g = idsFor(groupNames, knownGroups);
    rolesError = r.missing.length > 0 ? `No role named ${r.missing.join(", ")}. Enter role names as Access > Roles lists them.` : "";
    usersError = u.missing.length > 0 ? `No user named ${u.missing.join(", ")}. Enter usernames as Access > Users lists them.` : "";
    groupsError = g.missing.length > 0 ? `No group named ${g.missing.join(", ")}. Enter group names as Access > Groups lists them.` : "";
    if (rolesError || usersError || groupsError) return null;
    return {
      ...(r.ids.length > 0 ? { roles: r.ids } : {}),
      ...(u.ids.length > 0 ? { users: u.ids } : {}),
      ...(g.ids.length > 0 ? { groups: g.ids } : {}),
    };
  }

  async function submitPolicy(policyName: string, prio: string, actionList: string[], resourceList: string[]): Promise<void> {
    let subjects: ABACPolicy["spec"]["subjects"] | null;
    try {
      subjects = await resolveSubjects(parseList(roles), parseList(users), parseList(groups));
    } catch (err: unknown) {
      showToast("error", `Policy ${policyName} was not created: its roles, users or groups were not looked up: ${errorText(err)}.`);
      return;
    }
    if (subjects === null) return;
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
        subjects,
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
    try {
      const stored = await client.abacPolicies.create(policy);
      showToast("success", `Policy ${stored.metadata.name} created${isABACPolicyEnabled(stored) ? "" : " (disabled)"}`);
      closeSheet();
      await loadPolicies();
    } catch (err: unknown) {
      showToast("error", `Policy ${policyName} was not created: ${errorText(err)}.`);
    }
  }

  /**
   * Switches the policy shown on or off. The document sent is the one the
   * panel shows, metadata.updated included: the server replaces only that
   * version, so an edit another administrator made since is refused rather
   * than overwritten with this older copy, and the panel then shows the
   * stored policy again.
   */
  async function setEnabled(on: boolean): Promise<void> {
    if (detail === null) return;
    // A plain copy: the document goes to the client verbatim, not as reactive state.
    const current: ABACPolicy = $state.snapshot(detail);
    const spec = { ...current.spec };
    if (on) delete spec.enabled;
    else spec.enabled = false;
    // The list stays usable while the update is pending: once another policy
    // is selected, this response must not land in its panel.
    const request = detailRequest;
    busy = true;
    try {
      const stored = await client.abacPolicies.update({ ...current, spec });
      if (request === detailRequest) detail = stored;
      showToast("success", `Policy ${current.metadata.name} ${on ? "enabled" : "disabled"}`);
      await loadPolicies();
    } catch (err: unknown) {
      showToast(
        "error",
        `Policy ${current.metadata.name} was not ${on ? "enabled" : "disabled"}: ${errorText(err)}. The panel shows the stored policy again.`,
      );
      // The switch did not take: show what the server stores now, which may
      // be another administrator's newer version.
      if (request === detailRequest) {
        detail = { ...current };
        await loadPolicies();
        if (request === detailRequest) await loadDetail(current.metadata.name);
      }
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
      <p class="text-sm text-lichen">The tenant's stored ABAC policy documents: create, inspect, switch off and delete them.</p>
      <p class="text-sm" data-testid="policies-activation-note">
        Stored policies are not enforced. The server authorizes requests only with the policies in its policy_dir and those
        set through the SDK, so creating, switching or deleting a policy here changes the stored document, not who may do
        what.
      </p>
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
    {#snippet empty()}No policies yet. Create a policy to store an ABAC policy document for this tenant.{/snippet}
  </Table>
</div>

<Sheet
  open={createOpen}
  title="Create policy"
  description="A stored policy document with one rule: who it names, what it allows or denies, and on which resources. Storing it does not enforce it."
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
    <Toggle bind:checked={enabled} label="Enabled" hint="Sets the stored document's enabled field; like the rest of the document, it is not enforced." data-testid="policy-enabled" />
    <Field label="Roles" hint="Role names separated by commas; the policy stores each role's ID." error={rolesError}>
      {#snippet control(c)}<TextInput {...c} mono bind:value={roles} placeholder="auditor" data-testid="policy-roles" />{/snippet}
    </Field>
    <Field label="Users" hint="Usernames separated by commas; the policy stores each user's ID." error={usersError}>
      {#snippet control(c)}<TextInput {...c} mono bind:value={users} data-testid="policy-users" />{/snippet}
    </Field>
    <Field label="Groups" hint="Group names separated by commas; the policy stores each group's ID." error={groupsError}>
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
        bind:checked={detailEnabled}
        label="Enabled"
        hint="Sets the stored document's enabled field; like the rest of the document, it is not enforced."
        disabled={busy}
        onchange={(on) => void setEnabled(on)}
        data-testid="policy-detail-enabled"
      />
      <dl class="flex flex-col gap-3 text-sm">
        <div><dt class="text-lichen">Tenant</dt><dd class="break-all font-mono">{p.metadata.tenant ?? ""}</dd></div>
        <div><dt class="text-lichen">Description</dt><dd>{p.metadata.description ?? ""}</dd></div>
        <div><dt class="text-lichen">Priority</dt><dd class="font-mono">{p.metadata.priority ?? 0}</dd></div>
        <div><dt class="text-lichen">Role IDs</dt><dd class="font-mono">{listText(p.spec.subjects?.roles)}</dd></div>
        <div><dt class="text-lichen">User IDs</dt><dd class="font-mono">{listText(p.spec.subjects?.users)}</dd></div>
        <div><dt class="text-lichen">Group IDs</dt><dd class="font-mono">{listText(p.spec.subjects?.groups)}</dd></div>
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
    : `Delete policy ${detailName}. The stored document cannot be recovered. Deleting it does not change enforcement: the server authorizes only with its policy_dir and SDK policies.`}
  confirmLabel="Delete policy"
  {busy}
  onconfirm={remove}
  data-testid="policy-delete-confirm"
/>
