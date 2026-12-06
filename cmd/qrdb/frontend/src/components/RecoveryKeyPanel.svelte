<!--
  RecoveryKeyPanel — generate, report and delete the barrier recovery key.

  The recovery key is an independent M-of-N key held by the recovery holders
  (enrolled with domain "recovery"). Generating it seals one envelope to each
  recovery holder; nobody, including this page, ever sees a share. Holders
  claim their envelopes with the CLI or the desktop app
  (docs/shamir-custody/user.md: the web UI never claims or submits).

  The server refuses generation while a recovery key exists; replacing it is
  a rekey of the recovery domain, offered by the holder rekey panel.
-->
<script lang="ts" module>
  import { TransportError } from "@qrdb/sdk";

  /**
   * recoveryErrorMessage names what failed and how to fix it.
   * Wails errors carry no status code; their message is shown as is.
   */
  export function recoveryErrorMessage(action: string, err: unknown): string {
    const detail = err instanceof Error ? err.message : String(err);
    if (err instanceof TransportError) {
      switch (err.statusCode) {
        case 400:
          return `${action} failed: ${detail}. Use a threshold of at least 2 and no more than the enrolled recovery holders, and enrol recovery holders first.`;
        case 401:
        case 403:
          return `${action} failed: ${detail}. Check the Security Officer PIN and that you are signed in as a system administrator.`;
        case 409:
          return `${action} failed: ${detail}. A recovery key already exists or a ceremony is running; refresh and try again.`;
        case 503:
          return `${action} failed: ${detail}. The node is sealed; unseal it and try again.`;
      }
    }
    return `${action} failed: ${detail}`;
  }
</script>

<script lang="ts">
  import type { Client, FactorPolicy, RecoveryKeysInfo } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { Info, KeyRound, RefreshCw } from "@lucide/svelte";
  import { showToast } from "$stores/toast.svelte.ts";
  import ConfirmModal from "./ConfirmModal.svelte";

  let { client }: { client: Client } = $props();

  let hasKeys = $state<boolean | null>(null);
  let loading = $state(false);
  let statusError = $state("");

  let threshold = $state(2);
  let policy = $state<FactorPolicy>("designated");
  let soPin = $state("");
  let generating = $state(false);
  let generateError = $state("");
  let generated = $state<RecoveryKeysInfo | null>(null);

  let confirmDelete = $state(false);
  let deleting = $state(false);
  // Deletion is seal:generate_recovery: the SO dual factor wants the PIN.
  let deletePin = $state("");
  let deleteError = $state("");

  // statusSeq numbers status reads. A mutation bumps it when it starts, so a
  // read that was in flight then cannot overwrite what the mutation set: an
  // old "has keys" answer must never undo a deletion (or a generation).
  let statusSeq = 0;
  const mutating = $derived(generating || deleting);

  function invalidateStatusReads() {
    statusSeq++;
    loading = false;
  }

  async function refresh() {
    if (mutating) return;
    const seq = ++statusSeq;
    loading = true;
    statusError = "";
    try {
      const status = await client.seal.recoveryStatus();
      if (seq !== statusSeq) return;
      hasKeys = status.hasKeys;
    } catch (err) {
      if (seq !== statusSeq) return;
      hasKeys = null;
      statusError = recoveryErrorMessage("Reading the recovery key status", err);
    } finally {
      if (seq === statusSeq) loading = false;
    }
  }

  async function generate(e: SubmitEvent) {
    e.preventDefault();
    generateError = "";
    if (!Number.isInteger(threshold) || threshold < 2) {
      generateError = "The threshold must be a whole number of at least 2.";
      return;
    }
    generating = true;
    invalidateStatusReads();
    try {
      generated = await client.seal.generateRecoveryKeys({
        threshold,
        policy,
        ...(soPin ? { soPin } : {}),
      });
      soPin = "";
      hasKeys = true;
      showToast("success", `Recovery key generated: ${generated.threshold} of ${generated.total} recovery holders`);
    } catch (err) {
      generateError = recoveryErrorMessage("Generating the recovery key", err);
    } finally {
      generating = false;
    }
  }

  async function doDelete() {
    confirmDelete = false;
    deleting = true;
    invalidateStatusReads();
    deleteError = "";
    try {
      await client.seal.deleteRecoveryKeys(deletePin);
      deletePin = "";
      hasKeys = false;
      generated = null;
      showToast("success", "Recovery key deleted: recovery holders can no longer unseal");
    } catch (err) {
      deleteError = recoveryErrorMessage("Deleting the recovery key", err);
    } finally {
      deleting = false;
    }
  }

  onMount(() => {
    void refresh();
  });
</script>

<div class="divider"></div>
<div class="space-y-3" data-testid="recovery-key-panel">
  <div class="flex items-center justify-between">
    <h3 class="font-semibold flex items-center gap-2"><KeyRound class="w-4 h-4" /> Recovery Key</h3>
    <button
      type="button"
      class="btn btn-ghost btn-xs"
      onclick={refresh}
      disabled={loading || mutating}
      data-testid="recovery-key-refresh-btn"
      aria-label="Refresh recovery key status"
    >
      <RefreshCw class="w-3 h-3" />
    </button>
  </div>

  <p class="text-sm opacity-70" data-testid="recovery-key-status">
    {#if loading && hasKeys === null}
      Checking for a recovery key…
    {:else if hasKeys === true}
      A recovery key exists. Its recovery holders can unseal this node with <code>quorum submit --domain recovery --op recover</code>.
    {:else if hasKeys === false}
      No recovery key. Only the unseal holders can open this node.
    {:else}
      Recovery key status unknown.
    {/if}
  </p>

  {#if statusError}
    <div class="alert alert-error text-sm" role="alert" data-testid="recovery-key-status-error">{statusError}</div>
  {/if}

  {#if generated}
    <div class="alert alert-info text-sm" data-testid="recovery-key-result">
      <Info class="w-4 h-4 shrink-0" />
      <div>
        <p>
          Recovery key generated: {generated.threshold} of {generated.total} recovery holders must take part to recover.
          {generated.shareCount} sealed envelopes are waiting to be claimed; no share was shown here.
        </p>
        <p class="mt-1">
          Each recovery holder claims once, with the CLI or the desktop app:
          <code>qrdb barrier officer claim --domain recovery --username NAME --key NAME.key --out NAME.env</code>
        </p>
      </div>
    </div>
  {/if}

  {#if hasKeys === false}
    <form class="grid grid-cols-1 md:grid-cols-3 gap-3" onsubmit={generate} data-testid="recovery-key-generate-form">
      <label class="form-control">
        <span class="label-text text-sm">Threshold (M)</span>
        <input
          type="number"
          min="2"
          class="input input-bordered input-sm"
          bind:value={threshold}
          data-testid="recovery-key-threshold-input"
        />
      </label>
      <label class="form-control">
        <span class="label-text text-sm">Factor policy</span>
        <select class="select select-bordered select-sm" bind:value={policy} data-testid="recovery-key-policy-select">
          <option value="designated">designated</option>
          <option value="any-enrolled">any-enrolled</option>
        </select>
      </label>
      <label class="form-control">
        <span class="label-text text-sm">Security Officer PIN</span>
        <input
          type="password"
          autocomplete="off"
          class="input input-bordered input-sm"
          bind:value={soPin}
          data-testid="recovery-key-so-pin-input"
        />
      </label>
      <div class="md:col-span-3 flex items-center gap-3">
        <button type="submit" class="btn btn-primary btn-sm" disabled={generating} data-testid="recovery-key-generate-btn">
          {generating ? "Generating…" : "Generate Recovery Key"}
        </button>
        <span class="text-xs opacity-70">
          Seals one envelope to each enrolled recovery holder; M of them can later unseal this node.
        </span>
      </div>
    </form>
    {#if generateError}
      <div class="alert alert-error text-sm" role="alert" data-testid="recovery-key-generate-error">{generateError}</div>
    {/if}
  {/if}

  {#if hasKeys === true}
    <div class="flex items-center gap-3">
      <label class="form-control">
        <span class="label-text text-sm">Security Officer PIN</span>
        <input
          type="password"
          autocomplete="off"
          class="input input-bordered input-sm"
          bind:value={deletePin}
          data-testid="recovery-key-delete-so-pin-input"
        />
      </label>
      <button
        type="button"
        class="btn btn-error btn-sm"
        onclick={() => (confirmDelete = true)}
        disabled={deleting}
        data-testid="recovery-key-delete-btn"
      >
        {deleting ? "Deleting…" : "Delete Recovery Key"}
      </button>
      <span class="text-xs opacity-70">To replace the key, rekey the recovery domain instead.</span>
    </div>
    {#if deleteError}
      <div class="alert alert-error text-sm" role="alert" data-testid="recovery-key-delete-error">{deleteError}</div>
    {/if}
  {/if}
</div>

<ConfirmModal
  open={confirmDelete}
  title="Delete the recovery key?"
  message="Every recovery holder's share stops working at once, and nobody can recover this node with the recovery domain until a new recovery key is generated. The unseal holders are not affected."
  confirmLabel="Delete Recovery Key"
  variant="error"
  onconfirm={doDelete}
  oncancel={() => (confirmDelete = false)}
/>
