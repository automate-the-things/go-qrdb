<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.

  DatabaseSealControls.svelte
  ===========================
  One database's seal: its barrier state (database.barrierStatus), Seal
  (POST /v1/databases/{name}/seal) behind a confirm, and Unseal
  (POST /v1/databases/{name}/unseal) with the database's passphrase, or with
  no secret for a strategy that holds none (none, or a registered
  hardware/KMS strategy whose device holds the key). Sealing touches this
  database only: the node and every other database stay as they are.

  A Shamir database is sealed and unseals through a quorum of its share
  holders (quorum submission with op seal or unseal), never by one caller:
  the service refuses a single caller's seal of a Shamir barrier
  (seal.ErrShamirBarrierRequiresQuorum), so the section offers no Seal or
  Unseal action for it and says what the holders do instead.

  A barrier never initialized (no strategy and no initialization time, as a
  Shamir database left by the wizard's "Finish later") holds no root key:
  StorageBarrier.Status reports an empty strategy for it, so the section
  takes the strategy from the database's configured barrier mode (the mode
  prop), offers no Seal or Unseal, and says what initializes it.

  After every seal or unseal attempt, failed ones included, the section
  reads the barrier state again and calls onchange, so the database page
  refreshes its status too: a seal can fail after the barrier sealed (the
  drain timeout), and the state shown must be the database's, not a guess.
  If that re-read fails, the section says so (database-seal-refresh-error,
  with a Retry) in place of the state and actions read before the attempt,
  which may no longer be current.
-->
<script lang="ts">
  import type { Client, DatabaseBarrierStatus } from "@qrdb/sdk";
  import { Lock, LockOpen } from "@lucide/svelte";
  import { onMount } from "svelte";
  import { showToast } from "../../stores/toast.svelte.ts";
  import { Button, ConfirmDialog, Field, Skeleton, StatusDot, TextInput } from "../ui/index.ts";
  import { errorMessage } from "./settings-validation.ts";

  let {
    client,
    database,
    mode = "",
    onchange,
  }: {
    client: Client;
    database: string;
    /**
     * The database's configured barrier mode (barrier.mode: "passphrase",
     * "shamir", ...). The barrier reports no strategy until it is
     * initialized (StorageBarrier.Status), so this is what names the
     * strategy of a barrier still pending, as after the wizard's "Finish later".
     */
    mode?: string;
    /** Called after each seal or unseal attempt, once the state is re-read. */
    onchange?: () => void | Promise<void>;
  } = $props();

  const headingId = $props.id();
  let status = $state<DatabaseBarrierStatus | null>(null);
  let loading = $state(true);
  let loadError = $state("");
  let confirmSeal = $state(false);
  let busy = $state(false);
  let passphrase = $state("");
  let actionError = $state("");
  /** Why the re-read after a seal or unseal failed; "" once a re-read succeeds. */
  let refreshError = $state("");
  let refreshing = $state(false);

  /**
   * A barrier never initialized: no strategy and no initialization time.
   * It holds no root key yet, so nothing seals or unseals it from here.
   */
  const uninitialized = $derived(status !== null && status.strategy === "" && status.initializedAt === undefined);
  /**
   * The strategy protecting this database: the barrier's own once it is
   * initialized, the configured mode while it is pending, and "none" for an
   * initialized barrier that reports no strategy.
   */
  const strategy = $derived(status === null ? "" : status.strategy !== "" ? status.strategy : uninitialized ? mode : "none");
  /** Shamir custody: a quorum of share holders seals and unseals it. */
  const quorum = $derived(strategy === "shamir");
  /** Strategies sealed and unsealed by one caller through this section. */
  const singleCaller = $derived(status !== null && !uninitialized && !quorum);
  /**
   * Only a passphrase barrier unseals with a secret the caller types. Every
   * other single-caller strategy (none, or a registered hardware/KMS
   * strategy, DatabaseBarrierManager's WithBarrierStrategyRegistry) unseals
   * with empty credentials: its key material is held by the device.
   */
  const needsSecret = $derived(strategy === "passphrase");

  async function load(): Promise<void> {
    loading = true;
    loadError = "";
    try {
      status = await client.database.barrierStatus(database);
    } catch (err: unknown) {
      loadError = errorMessage(err, "Failed to load the barrier state");
    } finally {
      loading = false;
    }
  }

  /**
   * Re-reads the barrier state and tells the parent the database changed. A
   * failed re-read is shown (refreshError), and the state read before the
   * attempt is no longer shown as current: the seal or unseal may have
   * changed it.
   */
  async function refresh(): Promise<void> {
    refreshing = true;
    try {
      status = await client.database.barrierStatus(database);
      refreshError = "";
    } catch (err: unknown) {
      refreshError = errorMessage(err, "Failed to load the barrier state");
    } finally {
      refreshing = false;
    }
    await onchange?.();
  }

  async function seal(): Promise<void> {
    busy = true;
    actionError = "";
    try {
      await client.database.seal(database);
      showToast("success", `Sealed database "${database}"`);
    } catch (err: unknown) {
      actionError = `Seal failed: ${errorMessage(err, "the server refused the seal")}`;
    } finally {
      confirmSeal = false;
      busy = false;
    }
    await refresh();
  }

  async function unseal(): Promise<void> {
    if (needsSecret && passphrase === "") return;
    busy = true;
    actionError = "";
    try {
      await client.database.unseal(database, needsSecret ? passphrase : "");
      passphrase = "";
      showToast("success", `Unsealed database "${database}"`);
    } catch (err: unknown) {
      const why = errorMessage(err, "the server refused the unseal");
      actionError = needsSecret ? `Unseal failed: ${why}. Check the passphrase and try again.` : `Unseal failed: ${why}.`;
    } finally {
      busy = false;
    }
    await refresh();
  }

  onMount(() => {
    void load();
  });
</script>

<section class="flex flex-col gap-3 rounded-lg border border-pewter bg-felt p-4" aria-labelledby={headingId} data-testid="database-seal">
  <h2 id={headingId} class="text-sm font-semibold text-bone">Seal</h2>
  {#if loading && status === null}
    <Skeleton lines={1} label="Loading the barrier state" />
  {:else if status === null}
    <div role="alert" class="flex items-center gap-3 text-sm text-bone" data-testid="database-seal-load-error">
      <span>Could not read the seal state of "{database}": {loadError}</span>
      <Button variant="ghost" size="sm" onclick={() => void load()}>Retry</Button>
    </div>
  {:else if refreshError !== ""}
    {#if actionError !== ""}
      <p role="alert" class="text-sm text-bone" data-testid="database-seal-error">{actionError}</p>
    {/if}
    <div role="alert" class="flex items-center gap-3 text-sm text-bone" data-testid="database-seal-refresh-error">
      <span>
        Could not re-read the seal state of "{database}": {refreshError}. Its seal state is unknown until it is read
        again.
      </span>
      <Button
        variant="ghost"
        size="sm"
        busy={refreshing}
        onclick={() => void refresh()}
        data-testid="database-seal-refresh-retry">Retry</Button
      >
    </div>
  {:else}
    <div data-testid="database-seal-state">
      <StatusDot tone={status.sealed ? "warn" : "ok"} label={status.sealed ? "Sealed" : "Unsealed"} />
    </div>
    <p class="text-sm text-lichen">
      {#if status.sealed}
        This database is sealed: its data stays on disk, and every read and write to it is refused until it is
        unsealed.
      {:else}
        Sealing refuses every read and write to this database until it is unsealed. The node and other databases
        are not affected.
      {/if}
      Strategy: <span class="font-mono text-bone">{strategy || "not configured"}</span>.
    </p>

    {#if actionError !== ""}
      <p role="alert" class="text-sm text-bone" data-testid="database-seal-error">{actionError}</p>
    {/if}

    {#if uninitialized}
      <p class="text-sm text-lichen" data-testid="database-seal-uninitialized">
        {#if quorum}
          This Shamir database's custody is not initialized yet, so it holds no root key to seal or unseal: it stays
          sealed until all its share holders are enrolled and custody is initialized (Share holders, below). From then
          on a quorum of its share holders unseals and seals it, each submitting their share to the database's barrier
          quorum.
        {:else}
          This database's barrier is not initialized yet, so it holds no root key to seal or unseal. Initialize its
          barrier first.
        {/if}
      </p>
    {:else if !singleCaller}
      <p class="text-sm text-lichen" data-testid="database-seal-shamir">
        A Shamir database is {status.sealed ? "unsealed" : "sealed"} by a quorum of its share holders, not from this
        page: each holder submits their share to the database's barrier quorum with op
        <span class="font-mono text-bone">{status.sealed ? "unseal" : "seal"}</span>.
      </p>
    {:else if !status.sealed}
      <div>
        <Button
          variant="danger"
          icon={Lock}
          onclick={() => {
            confirmSeal = true;
            actionError = "";
          }}
          disabled={busy}
          data-testid="database-seal-button">Seal database</Button
        >
      </div>
    {:else}
      <form
        class="flex items-end gap-3"
        onsubmit={(e) => {
          e.preventDefault();
          void unseal();
        }}
      >
        {#if needsSecret}
          <div class="w-72">
            <Field label="Passphrase">
              {#snippet control(a)}<TextInput {...a} type="password" autocomplete="off" bind:value={passphrase} disabled={busy} data-testid="database-unseal-passphrase" />{/snippet}
            </Field>
          </div>
        {/if}
        <Button
          variant="primary"
          type="submit"
          icon={LockOpen}
          {busy}
          disabled={needsSecret && passphrase === ""}
          data-testid="database-unseal-button">Unseal database</Button
        >
      </form>
    {/if}
  {/if}
</section>

<ConfirmDialog
  open={confirmSeal}
  title="Seal database"
  message={`Seal database "${database}"? Its data is unreadable, and every read and write is refused, until it is unsealed${needsSecret ? " with its passphrase" : ""}.`}
  confirmLabel="Seal database"
  danger
  {busy}
  onconfirm={() => void seal()}
  oncancel={() => (confirmSeal = false)}
  data-testid="database-seal-confirm"
/>
