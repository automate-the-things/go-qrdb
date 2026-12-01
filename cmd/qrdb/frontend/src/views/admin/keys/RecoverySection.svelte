<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Recovery holders of a Shamir system barrier: they hold the recovery-key
  shares that authorize a rekey or a root-token generation when the unseal
  quorum is out of reach. Enrolment is from a CSR, as for share holders.
  The recovery key itself is generated (one share sealed to each enrolled
  recovery holder) or destroyed here.
-->
<script lang="ts">
  import type { Client } from "@qrdb/sdk";
  import { KeyRound, Trash2, UserPlus } from "@lucide/svelte";
  import { onMount } from "svelte";
  import { Button, Field, StatusDot, TextInput } from "../../../components/ui/index.ts";
  import { showToast } from "$stores/toast.svelte.ts";
  import HolderEnrolForm from "./HolderEnrolForm.svelte";
  import KeysNotice from "./KeysNotice.svelte";
  import KeysSection from "./KeysSection.svelte";

  let { client }: { client: Client } = $props();

  let enrolling = $state(false);
  /** null while unread or when this client cannot read it. */
  let hasKeys = $state<boolean | null>(null);
  let unavailable = $state(false);
  /** A status read that failed for another reason than "not available here". */
  let statusError = $state("");
  let generating = $state(false);
  let threshold = $state("2");
  let soPin = $state("");
  let confirmDelete = $state(false);
  let deletePin = $state("");
  let busy = $state(false);

  function isUnavailable(err: unknown): boolean {
    if (!(err instanceof Error)) return false;
    return err.name === "NotImplementedError" || (err as { statusCode?: number }).statusCode === 501;
  }

  async function loadStatus(): Promise<void> {
    statusError = "";
    try {
      hasKeys = await client.seal.hasRecoveryKeys();
      unavailable = false;
    } catch (err: unknown) {
      hasKeys = null;
      unavailable = isUnavailable(err);
      if (!unavailable) {
        statusError = err instanceof Error && err.message !== "" ? err.message : "The recovery-key status could not be read";
      }
    }
  }

  async function generate(): Promise<void> {
    const t = Number.parseInt(threshold, 10);
    if (!Number.isInteger(t) || t < 1) {
      showToast("warning", "Enter a threshold of 1 or more.");
      return;
    }
    busy = true;
    try {
      const res = await client.seal.generateRecoveryKeys({ threshold: t, ...(soPin === "" ? {} : { soPin }) });
      showToast("success", `Recovery key generated: ${res.threshold} of ${res.total} shares`);
      generating = false;
      soPin = "";
      await loadStatus();
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : "The recovery key could not be generated");
    } finally {
      busy = false;
    }
  }

  async function destroy(): Promise<void> {
    busy = true;
    try {
      await client.seal.deleteRecoveryKeys(deletePin === "" ? undefined : deletePin);
      showToast("success", "Recovery key destroyed");
      confirmDelete = false;
      deletePin = "";
      await loadStatus();
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : "The recovery key could not be destroyed");
    } finally {
      busy = false;
    }
  }

  onMount(() => {
    void loadStatus();
  });
</script>

<KeysSection
  title="Recovery holders"
  description="Recovery holders hold the recovery-key shares; they claim and submit from the qrdb CLI or the desktop app."
  data-testid="recovery-officers-card"
>
  <div class="flex flex-wrap items-center gap-2">
    <Button
      variant="secondary"
      size="sm"
      icon={UserPlus}
      onclick={() => (enrolling = !enrolling)}
      data-testid="toggle-register-recovery-officer-btn"
    >
      {enrolling ? "Cancel" : "Enrol recovery holder"}
    </Button>
    {#if hasKeys === false}
      <Button variant="secondary" size="sm" icon={KeyRound} onclick={() => (generating = !generating)} data-testid="recovery-generate-toggle">
        {generating ? "Cancel" : "Generate recovery key"}
      </Button>
    {:else if hasKeys === true}
      <Button variant="danger" size="sm" icon={Trash2} onclick={() => (confirmDelete = true)} data-testid="recovery-delete-btn">
        Destroy recovery key
      </Button>
    {/if}
  </div>

  {#if hasKeys !== null}
    <div data-testid="recovery-key-status">
      <StatusDot tone={hasKeys ? "ok" : "neutral"} label={hasKeys ? "Recovery key generated" : "No recovery key"} />
    </div>
  {:else if unavailable}
    <KeysNotice tone="info">This client cannot manage the recovery key. Use the web console or the qrdb CLI.</KeysNotice>
  {:else if statusError !== ""}
    <div class="flex flex-col items-start gap-2" data-testid="recovery-status-error">
      <KeysNotice tone="danger">{statusError}</KeysNotice>
      <Button variant="secondary" size="sm" onclick={() => void loadStatus()} data-testid="recovery-status-retry">Retry</Button>
    </div>
  {/if}

  {#if generating && hasKeys === false}
    <form
      class="flex max-w-md flex-col gap-3"
      onsubmit={(e) => {
        e.preventDefault();
        void generate();
      }}
    >
      <Field label="Threshold" hint="Recovery shares needed to use the key; one share goes to each enrolled recovery holder." required>
        {#snippet control(c)}
          <TextInput {...c} type="number" min="1" bind:value={threshold} data-testid="recovery-threshold" />
        {/snippet}
      </Field>
      <Field label="SO PIN" hint="Required once a Security Officer PIN is provisioned.">
        {#snippet control(c)}
          <TextInput {...c} type="password" autocomplete="off" bind:value={soPin} data-testid="recovery-so-pin" />
        {/snippet}
      </Field>
      <div>
        <Button type="submit" variant="primary" size="sm" {busy} disabled={busy} data-testid="recovery-generate-btn">Generate</Button>
      </div>
    </form>
  {/if}

  {#if confirmDelete}
    <KeysNotice tone="warn">
      Destroy the recovery key? Every recovery share stops working, and a rekey or root-token generation then needs the unseal quorum.
    </KeysNotice>
    <div class="max-w-md">
      <Field label="SO PIN" hint="Required once a Security Officer PIN is provisioned.">
        {#snippet control(c)}
          <TextInput {...c} type="password" autocomplete="off" bind:value={deletePin} data-testid="recovery-delete-so-pin" />
        {/snippet}
      </Field>
    </div>
    <div class="flex gap-2">
      <Button variant="danger" size="sm" {busy} disabled={busy} onclick={() => void destroy()} data-testid="recovery-delete-confirm">
        Destroy recovery key
      </Button>
      <Button variant="ghost" size="sm" onclick={() => { confirmDelete = false; deletePin = ""; }}>Cancel</Button>
    </div>
  {/if}

  {#if enrolling}
    <HolderEnrolForm
      prefix="ro"
      placeholder="recovery-officer-alice"
      filename="recovery-officer-cert.pem"
      register={(req) => client.officers.registerRecoveryOfficer(req)}
    />
  {/if}
</KeysSection>
