<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  FactorSheet: one sign-in factor (relabel, revoke, delete), or the add form
  when factorId is null. Its URL is #/access/auth-factors?sheet=factor-<factor id>
  (or ?sheet=new for the user picked on the page).
-->
<script lang="ts">
  import type { Client, UserAuthFactor } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { Button, ConfirmDialog, Field, Select, Sheet, Skeleton, StatusDot, TextInput, Toggle } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { errorText } from "../../tenantDefault.ts";
  import PemInput from "../PemInput.svelte";
  import { FACTOR_TYPE_OPTIONS, factorTime, isBase64 } from "./factorTypes.ts";

  let {
    client,
    factorId,
    userId,
    factorSetVersion,
    onclose,
    onsaved,
  }: {
    client: Client;
    factorId: string | null;
    /** The user a new factor is added for (from the page's picker). */
    /** The uint64 user ID as decimal digits, never a JS number (2^53-1 would round). */
    userId: string | null;
    /** The version of the user's factor set the page read. */
    factorSetVersion: number;
    onclose: () => void;
    /** Called after a change the list must show. */
    onsaved: () => void;
  } = $props();

  let open = $state(true);
  let loading = $state(true);
  let saving = $state(false);
  let confirm: "revoke" | "delete" | null = $state(null);
  let force = $state(false);

  let factor = $state<UserAuthFactor | null>(null);
  let type = $state("mtls");
  let label = $state("");
  let credential = $state("");
  let onlyIfNone = $state(true);
  let credentialError = $state("");

  const isCreate = $derived(factorId === null);

  async function load(): Promise<void> {
    try {
      if (factorId !== null) {
        factor = await client.userFactors.get(factorId);
        label = factor.label ?? "";
      }
    } catch (err: unknown) {
      showToast("error", errorText(err, "The factor did not load. Check the connection and reopen it."));
    } finally {
      loading = false;
    }
  }

  async function save(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    if (isCreate) {
      const cred = credential.replace(/\s+/g, "");
      if (cred === "" || !isBase64(cred)) {
        credentialError = "Paste the factor's credential as base64.";
        return;
      }
      if (userId === null) {
        showToast("error", "Choose a user on the page first.");
        return;
      }
      saving = true;
      try {
        await client.userFactors.add({
          userId,
          type,
          credential: cred,
          ...(label.trim() !== "" ? { label: label.trim() } : {}),
          ifNoActiveType: onlyIfNone,
          expectedFactorSetVersion: factorSetVersion,
        });
        showToast("success", `Added ${type} factor`);
        onsaved();
        close();
      } catch (err: unknown) {
        showToast("error", errorText(err, "The factor was not added. List the factors again and retry."));
      } finally {
        saving = false;
      }
      return;
    }
    saving = true;
    try {
      factor = await client.userFactors.setLabel(factorId!, label.trim());
      showToast("success", "Saved the factor label");
      onsaved();
    } catch (err: unknown) {
      showToast("error", errorText(err, "The label was not saved. Try again."));
    } finally {
      saving = false;
    }
  }

  async function run(): Promise<void> {
    if (factorId === null || confirm === null) return;
    const op = confirm;
    saving = true;
    try {
      if (op === "revoke") await client.userFactors.revoke(factorId, force);
      else await client.userFactors.delete(factorId, force);
      showToast("success", op === "revoke" ? "Revoked the factor" : "Deleted the factor");
      confirm = null;
      onsaved();
      close();
    } catch (err: unknown) {
      confirm = null;
      showToast("error", errorText(err, `The factor was not ${op === "revoke" ? "revoked" : "deleted"}. Try again.`));
    } finally {
      saving = false;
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
  title={isCreate ? "Add factor" : (factor?.label || factor?.type || "Factor")}
  description={isCreate ? "Enrol a sign-in factor for the user." : `Factor ${factorId}`}
  onclose={close}
  data-testid="factor-sheet"
>
  {#if loading}
    <Skeleton lines={6} />
  {:else}
    <form id="factor-form" novalidate class="flex flex-col gap-3" onsubmit={(e) => void save(e)}>
      {#if isCreate}
        <Field label="Type" required>
          {#snippet control(a)}
            <Select {...a} bind:value={type} options={FACTOR_TYPE_OPTIONS} data-testid="factor-type" />
          {/snippet}
        </Field>
      {:else if factor !== null}
        <dl class="grid grid-cols-[8rem_1fr] gap-x-3 gap-y-1 text-sm" data-testid="factor-details">
          <dt class="text-lichen">Type</dt>
          <dd class="font-mono">{factor.type}</dd>
          <dt class="text-lichen">Status</dt>
          <dd><StatusDot tone={factor.revokedAt ? "neutral" : "ok"} label={factor.revokedAt ? "Revoked" : "Active"} /></dd>
          <dt class="text-lichen">Registered</dt>
          <dd>{factorTime(factor.registeredAt)}</dd>
          <dt class="text-lichen">Last used</dt>
          <dd>{factorTime(factor.lastUsedAt)}</dd>
          {#if factor.createdBy}
            <dt class="text-lichen">Created by</dt>
            <dd>{factor.createdBy}</dd>
          {/if}
          {#each Object.entries(factor.metadata ?? {}) as [k, v] (k)}
            <dt class="font-mono text-lichen">{k}</dt>
            <dd class="font-mono break-all">{v}</dd>
          {/each}
        </dl>
      {/if}
      <Field label="Label" hint="A name the user recognises, such as Work YubiKey.">
        {#snippet control(a)}
          <TextInput {...a} bind:value={label} data-testid="factor-label" />
        {/snippet}
      </Field>
      {#if isCreate}
        <Field label="Credential" required error={credentialError} hint="The factor's lookup credential, base64.">
          {#snippet control(a)}
            <PemInput {...a} bind:value={credential} rows={5} oninput={() => (credentialError = "")} data-testid="factor-credential" />
          {/snippet}
        </Field>
        <Toggle bind:checked={onlyIfNone} label="Refuse if the user already holds an active factor of this type" data-testid="factor-if-none" />
      {:else}
        <Toggle bind:checked={force} label="Allow removing the user's last active factor" data-testid="factor-force" />
      {/if}
    </form>
  {/if}

  {#snippet footer()}
    <div class="flex w-full items-center gap-2">
      {#if !isCreate}
        <Button variant="danger" disabled={saving || factor?.revokedAt !== undefined} onclick={() => (confirm = "revoke")} data-testid="factor-revoke">
          Revoke
        </Button>
        <Button variant="ghost" disabled={saving} onclick={() => (confirm = "delete")} data-testid="factor-delete">Delete record</Button>
      {/if}
      <span class="flex-1"></span>
      <Button variant="ghost" onclick={close} data-testid="factor-cancel">Cancel</Button>
      <Button variant="primary" type="submit" form="factor-form" busy={saving} data-testid="factor-save">
        {isCreate ? "Add factor" : "Save label"}
      </Button>
    </div>
  {/snippet}
</Sheet>

{#if factorId !== null}
  <ConfirmDialog
    open={confirm !== null}
    title={confirm === "delete" ? "Delete factor record" : "Revoke factor"}
    message={confirm === "delete"
      ? "Delete this factor's record. The user can no longer sign in with it, and its history is removed. This cannot be undone."
      : "Revoke this factor. The user can no longer sign in with it. This cannot be undone."}
    confirmLabel={confirm === "delete" ? "Delete record" : "Revoke factor"}
    danger
    busy={saving}
    onconfirm={run}
    oncancel={() => (confirm = null)}
    data-testid="factor-confirm"
  />
{/if}
