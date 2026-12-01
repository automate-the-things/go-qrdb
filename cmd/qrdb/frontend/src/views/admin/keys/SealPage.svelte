<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Keys and seal (#/keys/seal): the system barrier's seal state, unseal and
  seal, encryption set-up, the share and recovery holders, the passphrase
  and the initialization ceremony. The page owns the seal status, its poll
  and the cluster-held state; each section owns its own form.
-->
<script lang="ts">
  import type { Client, ClusterMigration, ClusterSeal } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { isClusterHeldError } from "../../../lib/clusterHeld.ts";
  import { sealStore, setOfficersLoading, updateOfficers, updateSealStatus } from "$stores/seal.svelte.ts";
  import { showToast } from "$stores/toast.svelte.ts";
  import CeremonySection from "./CeremonySection.svelte";
  import ChangePassphraseSection from "./ChangePassphraseSection.svelte";
  import ConfigureEncryptionForm from "./ConfigureEncryptionForm.svelte";
  import EnableEncryptionForm from "./EnableEncryptionForm.svelte";
  import KeysNotice from "./KeysNotice.svelte";
  import KeysSection from "./KeysSection.svelte";
  import OfficersSection from "./OfficersSection.svelte";
  import RecoverySection from "./RecoverySection.svelte";
  import SealSection from "./SealSection.svelte";
  import SealStatusSection from "./SealStatusSection.svelte";
  import TenantKeysSection from "./TenantKeysSection.svelte";
  import UnsealSection from "./UnsealSection.svelte";

  let {
    client,
    onClusterReleased,
  }: {
    client: Client;
    /**
     * Called once a cleared cluster seal lets this node serve again. App
     * passes it when it mounts this page alone for a node held at startup,
     * so the full app shell loads once the hold is gone.
     */
    onClusterReleased?: () => void;
  } = $props();

  let statusLoading = $state(true);
  let clusterSeal: ClusterSeal | null = $state(null);
  let clusterMigration: ClusterMigration | null = $state(null);
  /** True while this node answers status with 503 SEALED: held by a cluster seal. */
  let clusterHeld = $state(false);
  let enableInProgress = $state(false);
  let enableSuccess = $state(false);
  let pollTimer: ReturnType<typeof setInterval> | null = null;

  /** A Shamir barrier seals and unseals through a quorum of its holders. */
  const isShamir = $derived(sealStore.strategy === "shamir" || sealStore.sharesRequired > 0);
  const hasHolders = $derived(sealStore.strategy === "shamir" || sealStore.sharesTotal > 0);

  /**
   * Only a keyed barrier has a sealed state. A sealed server reports no
   * strategy (the key material that names it is behind the barrier), and
   * only a keyed barrier can be held by a cluster seal; some transports
   * report the share counts without the strategy.
   */
  const encryptionConfigured = $derived(
    sealStore.sealed ||
      clusterHeld ||
      sealStore.strategy === "passphrase" ||
      sealStore.strategy === "shamir" ||
      sealStore.sharesRequired > 0 ||
      sealStore.sharesTotal > 0,
  );

  /** A barrier not yet initialized can still choose its strategy in place. */
  const canConfigureInPlace = $derived(!encryptionConfigured && !sealStore.initialized);
  const unsealed = $derived(!sealStore.sealed && sealStore.initialized && encryptionConfigured);

  /**
   * The node barrier is unsealed but a cluster seal holds it (or it cannot
   * confirm the seal records): it admits only the cluster unseal. A cluster
   * seal holds only an initialized keyed barrier, so the store is marked so.
   */
  function enterClusterHeld(): void {
    sealStore.sealed = false;
    sealStore.initialized = true;
    clusterHeld = true;
    clusterSeal = { active: true, sealed: true, epoch: 0 };
    clusterMigration = null;
  }

  /** Reads the seal status; a release from a cluster hold fires onClusterReleased once. */
  async function fetchSealStatus(): Promise<void> {
    try {
      const status = await client.seal.status();
      if (status.clusterHeld === true) {
        enterClusterHeld();
        return;
      }
      const released = clusterHeld;
      updateSealStatus(status);
      clusterSeal = status.clusterSeal ?? null;
      clusterMigration = status.clusterMigration ?? null;
      clusterHeld = false;
      if (released) onClusterReleased?.();
    } catch (err: unknown) {
      if (isClusterHeldError(err)) {
        enterClusterHeld();
        return;
      }
      showToast("error", err instanceof Error ? err.message : "The seal status could not be read");
    } finally {
      statusLoading = false;
    }
  }

  async function fetchOfficers(): Promise<void> {
    setOfficersLoading(true);
    try {
      updateOfficers(await client.officers.listOfficers());
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : "The share holders could not be read");
    } finally {
      setOfficersLoading(false);
    }
  }

  /** Clears the cluster seal record; one clear lets every held node serve again. */
  async function clearClusterSeal(): Promise<void> {
    try {
      clusterSeal = await client.seal.clusterUnseal();
      showToast("success", "Cluster seal cleared");
      await fetchSealStatus();
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : "The cluster seal could not be cleared");
    }
  }

  async function changed(): Promise<void> {
    await fetchSealStatus();
    if (hasHolders) await fetchOfficers();
  }

  onMount(() => {
    void fetchSealStatus().then(() => {
      if (hasHolders) void fetchOfficers();
    });
    pollTimer = setInterval(() => void fetchSealStatus(), 5000);
    return () => {
      if (pollTimer !== null) clearInterval(pollTimer);
      pollTimer = null;
    };
  });
</script>

<div class="flex flex-col gap-6" data-testid="seal-page">
  <header class="flex flex-col gap-1">
    <h1 class="text-xl font-semibold text-bone">Keys and seal</h1>
    <p class="max-w-[80ch] text-sm text-lichen">The encryption barrier's seal state, its key holders and the initialization ceremony.</p>
  </header>

  <SealStatusSection loading={statusLoading} configured={encryptionConfigured} />

  {#if sealStore.sealed && sealStore.initialized && encryptionConfigured}
    <UnsealSection {client} {isShamir} onchanged={fetchSealStatus} />
  {/if}

  {#if unsealed}
    <SealSection
      {client}
      {isShamir}
      {clusterHeld}
      {clusterSeal}
      {clusterMigration}
      onchanged={fetchSealStatus}
      onclusterclear={clearClusterSeal}
    />
  {/if}

  {#if (!encryptionConfigured || enableInProgress || enableSuccess) && !statusLoading}
    <KeysSection
      title={enableSuccess ? "Encryption enabled" : "Encryption not configured"}
      data-testid="encryption-not-configured-card"
    >
      {#if !encryptionConfigured && !enableInProgress && !enableSuccess}
        <KeysNotice tone="warn">
          This server has no encryption barrier: all data is stored unencrypted on disk, and there is nothing to seal
          or unseal. Configure an encryption barrier before production use.
        </KeysNotice>
      {/if}
      {#if canConfigureInPlace}
        <ConfigureEncryptionForm {client} onchanged={changed} />
      {:else}
        <EnableEncryptionForm {client} bind:inProgress={enableInProgress} bind:success={enableSuccess} />
      {/if}
    </KeysSection>
  {/if}

  {#if hasHolders}
    <OfficersSection {client} onrefresh={fetchOfficers} />
    <RecoverySection {client} />
  {/if}

  {#if unsealed}
    <ChangePassphraseSection {client} />
  {/if}
  <!-- Tenant key wrapping is independent of the barrier: its strategy (none
       included), its initialization and whether the seal subsystem exists at
       all (a 404 on /v1/barrier/status). The DEK service's own answer decides
       whether the section is available; only a sealed barrier hides it. -->
  {#if !statusLoading && !sealStore.sealed}
    <TenantKeysSection {client} />
  {/if}

  <CeremonySection {client} />
</div>
