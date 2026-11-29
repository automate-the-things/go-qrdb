<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Seal the node barrier. A passphrase barrier seals here under the Security
  Officer PIN; a Shamir barrier seals through a quorum of its holders; a
  node held by a cluster seal offers only the cluster clear.
-->
<script lang="ts">
  import type { Client, ClusterMigration, ClusterSeal } from "@qrdb/sdk";
  import { Lock } from "@lucide/svelte";
  import { Button, Field, TextInput } from "../../../components/ui/index.ts";
  import { sealStore } from "$stores/seal.svelte.ts";
  import { showToast } from "$stores/toast.svelte.ts";
  import ClusterSealStatus from "./ClusterSealStatus.svelte";
  import KeysNotice from "./KeysNotice.svelte";
  import KeysSection from "./KeysSection.svelte";

  let {
    client,
    isShamir,
    clusterHeld,
    clusterSeal,
    clusterMigration,
    onchanged,
    onclusterclear,
  }: {
    client: Client;
    isShamir: boolean;
    clusterHeld: boolean;
    clusterSeal: ClusterSeal | null;
    clusterMigration: ClusterMigration | null;
    /** Re-reads the seal status after a change. */
    onchanged: () => Promise<void>;
    /** Clears the cluster seal record. */
    onclusterclear: () => Promise<void>;
  } = $props();

  let confirming = $state(false);
  let soPin = $state("");
  let busy = $state(false);
  let clearing = $state(false);

  function cancel(): void {
    confirming = false;
    soPin = "";
  }

  async function seal(): Promise<void> {
    busy = true;
    try {
      await client.seal.seal(soPin === "" ? undefined : soPin);
      showToast("success", "Sealed");
      cancel();
      await onchanged();
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : "The seal failed. Check the SO PIN and try again.");
    } finally {
      busy = false;
    }
  }

  async function clearClusterSeal(): Promise<void> {
    clearing = true;
    try {
      await onclusterclear();
    } finally {
      clearing = false;
    }
  }
</script>

<KeysSection title="Seal" description="Seal the encryption barrier. New operations are refused until it is unsealed again." data-testid="seal-card">
  {#if clusterHeld}
    <!-- A cluster-held node admits only the cluster unseal: the clear is below. -->
  {:else if isShamir}
    <p class="max-w-[80ch] text-sm text-lichen" data-testid="seal-quorum-note">
      Sealing a Shamir barrier needs a quorum of its share holders:
      {sealStore.sharesRequired} of {sealStore.sharesTotal} must submit
      (<code class="font-mono text-bone">qrdb barrier quorum submit --op seal</code>, or the desktop app).
    </p>
  {:else if confirming}
    <KeysNotice tone="warn">
      Are you sure? In-flight operations finish, then the server refuses every operation until it is unsealed.
    </KeysNotice>
    <form
      class="flex max-w-md flex-col gap-3"
      onsubmit={(e) => {
        e.preventDefault();
        void seal();
      }}
    >
      <Field label="SO PIN" hint="Required once a Security Officer PIN is provisioned (qrdb init provisions one).">
        {#snippet control(c)}
          <TextInput {...c} type="password" autocomplete="off" bind:value={soPin} data-testid="seal-so-pin" />
        {/snippet}
      </Field>
      <div class="flex gap-2">
        <Button type="submit" variant="danger" size="sm" {busy} disabled={busy}>Confirm seal</Button>
        <Button variant="ghost" size="sm" onclick={cancel}>Cancel</Button>
      </div>
    </form>
  {:else}
    <div>
      <Button variant="danger" size="sm" icon={Lock} onclick={() => (confirming = true)}>Seal</Button>
    </div>
  {/if}

  <ClusterSealStatus {clusterSeal} {clusterMigration} {clusterHeld} busy={clearing} onclear={() => void clearClusterSeal()} />
</KeysSection>
