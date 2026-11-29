<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Unseal the node barrier. A passphrase barrier unseals here; a Shamir
  barrier opens through a quorum of its holders, whose keys never enter
  this page.
-->
<script lang="ts">
  import type { Client, UnsealProgress } from "@qrdb/sdk";
  import { Button, Field, TextInput } from "../../../components/ui/index.ts";
  import { sealStore } from "$stores/seal.svelte.ts";
  import { showToast } from "$stores/toast.svelte.ts";
  import KeysSection from "./KeysSection.svelte";

  let {
    client,
    isShamir,
    onchanged,
  }: {
    client: Client;
    isShamir: boolean;
    /** Re-reads the seal status after an attempt. */
    onchanged: () => Promise<void>;
  } = $props();

  let passphrase = $state("");
  let busy = $state(false);

  /**
   * Whether an unseal error is a bad credential (the server's 403
   * decryption-failure signature) rather than a transport failure.
   */
  function isCredentialFailure(message: string): boolean {
    return (
      /decryption failed/i.test(message) ||
      /invalid credentials/i.test(message) ||
      /\b403\b/.test(message) ||
      /forbidden/i.test(message)
    );
  }

  async function unseal(event?: SubmitEvent): Promise<void> {
    event?.preventDefault();
    if (passphrase === "") return;
    busy = true;
    try {
      const progress: UnsealProgress = await client.seal.unseal(passphrase);
      passphrase = "";
      if (!progress.sealed) showToast("success", "Unsealed");
    } catch (err: unknown) {
      const raw = err instanceof Error ? err.message : "The unseal failed";
      showToast("error", isCredentialFailure(raw) ? "Incorrect passphrase. Check it and enter it again." : raw);
    } finally {
      busy = false;
      await onchanged();
    }
  }
</script>

{#if isShamir}
  <KeysSection title="Unseal" description="This barrier opens through a quorum of its share holders.">
    <p class="max-w-[80ch] text-sm text-lichen" data-testid="unseal-quorum-note">
      This barrier is held by its share holders: {sealStore.sharesRequired}
      of {sealStore.sharesTotal} must submit. Each holder submits from the qrdb CLI
      (<code class="font-mono text-bone">qrdb barrier quorum submit --op unseal</code>) or the
      desktop app; this page updates when the quorum is met.
    </p>
  </KeysSection>
{:else}
  <KeysSection title="Unseal" description="Enter the barrier passphrase to unseal the encryption barrier.">
    <form class="flex max-w-md flex-col gap-3" onsubmit={(e) => void unseal(e)}>
      <Field label="Passphrase" required>
        {#snippet control(c)}
          <TextInput {...c} type="password" autocomplete="current-password" placeholder="Enter passphrase" bind:value={passphrase} data-testid="unseal-passphrase" />
        {/snippet}
      </Field>
      <div>
        <Button type="submit" variant="primary" {busy} disabled={busy || passphrase === ""} data-testid="unseal-submit">Unseal</Button>
      </div>
    </form>
  </KeysSection>
{/if}
