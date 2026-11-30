<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  PolicySheet: one ABAC policy (or the create form when name is null),
  edited as its JSON document, keys exactly as the server reads them. Its
  URL is #/access/policies?sheet=policy-<policy name> (or ?sheet=new).
-->
<script lang="ts">
  import type { AbacPolicy, Client } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { Button, ConfirmDialog, Field, Sheet, Skeleton } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { defaultTenantId, errorText } from "../../tenantDefault.ts";
  import PemInput from "../PemInput.svelte";
  import { formatPolicy, newPolicyDocument, parsePolicy } from "./policyDocument.ts";

  let {
    client,
    name,
    onclose,
    onsaved,
  }: {
    client: Client;
    name: string | null;
    onclose: () => void;
    /** Called after a change the list must show (create, save, delete). */
    onsaved: () => void;
  } = $props();

  let open = $state(true);
  let loading = $state(true);
  let saving = $state(false);
  let deleting = $state(false);
  let confirmDelete = $state(false);
  let documentError = $state("");

  let policy = $state<AbacPolicy | null>(null);
  let text = $state("");

  const isCreate = $derived(name === null);

  async function load(): Promise<void> {
    try {
      if (name === null) {
        text = newPolicyDocument(await defaultTenantId(client));
      } else {
        policy = await client.policies.get(name);
        text = formatPolicy(policy);
      }
    } catch (err: unknown) {
      showToast("error", errorText(err, "The policy did not load. Check the connection and reopen it."));
    } finally {
      loading = false;
    }
  }

  async function save(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    const parsed = parsePolicy(text);
    if (!parsed.ok) {
      documentError = parsed.error;
      return;
    }
    if (!isCreate && parsed.policy.metadata.name !== name) {
      documentError = `A policy cannot be renamed here: keep metadata.name as ${name}.`;
      return;
    }
    saving = true;
    try {
      if (isCreate) {
        await client.policies.create(parsed.policy);
        showToast("success", `Created policy ${parsed.policy.metadata.name}`);
      } else {
        await client.policies.update(name!, parsed.policy);
        showToast("success", `Saved policy ${name}`);
      }
      onsaved();
      close();
    } catch (err: unknown) {
      showToast("error", errorText(err, "The policy was not saved. Check the document and try again."));
    } finally {
      saving = false;
    }
  }

  async function remove(): Promise<void> {
    if (name === null) return;
    deleting = true;
    try {
      await client.policies.delete(name);
      showToast("success", `Deleted policy ${name}`);
      confirmDelete = false;
      onsaved();
      close();
    } catch (err: unknown) {
      confirmDelete = false;
      showToast("error", errorText(err, "The policy was not deleted. Try again."));
    } finally {
      deleting = false;
    }
  }

  function close(): void {
    open = false;
    onclose();
  }

  onMount(() => void load());
</script>

<Sheet
  bind:open
  title={isCreate ? "Create policy" : (name ?? "Policy")}
  description={isCreate ? "An ABAC policy document: subjects, then rules that allow or deny actions on resources." : (policy?.metadata.description || "An ABAC policy document.")}
  onclose={close}
  data-testid="policy-sheet"
>
  {#if loading}
    <Skeleton lines={8} />
  {:else}
    <form id="policy-form" novalidate class="flex flex-col gap-3" onsubmit={(e) => void save(e)}>
      <Field label="Policy document" required error={documentError} hint="JSON, with apiVersion, kind, metadata and spec.">
        {#snippet control(a)}
          <PemInput {...a} bind:value={text} rows={22} oninput={() => (documentError = "")} data-testid="policy-document" />
        {/snippet}
      </Field>
    </form>
  {/if}

  {#snippet footer()}
    <div class="flex w-full items-center gap-2">
      {#if !isCreate}
        <Button variant="danger" disabled={deleting} data-testid="policy-delete" onclick={() => (confirmDelete = true)}>
          Delete policy
        </Button>
      {/if}
      <span class="flex-1"></span>
      <Button variant="ghost" onclick={close} data-testid="policy-cancel">Cancel</Button>
      <Button variant="primary" type="submit" form="policy-form" busy={saving} data-testid="policy-save">
        {isCreate ? "Create policy" : "Save"}
      </Button>
    </div>
  {/snippet}
</Sheet>

{#if name !== null}
  <ConfirmDialog
    bind:open={confirmDelete}
    title="Delete policy {name}"
    message="Delete policy {name}. Requests it allowed are decided by the remaining policies. This cannot be undone."
    confirmLabel="Delete policy"
    danger
    busy={deleting}
    onconfirm={remove}
    data-testid="policy-delete-confirm"
  />
{/if}
