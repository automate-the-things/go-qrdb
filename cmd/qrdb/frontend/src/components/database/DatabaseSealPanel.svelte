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

  DatabaseSealPanel.svelte
  ========================
  One database's seal: its barrier state (database.barrierStatus), Seal
  (POST /v1/databases/{name}/seal) behind a confirmation, and Unseal
  (POST /v1/databases/{name}/unseal) with the database's passphrase, or with
  no secret for a strategy that holds none (none, or a registered
  hardware/KMS strategy whose device holds the key). Sealing
  touches this database only: the node and every other database stay as
  they are.

  A Shamir database is sealed and unseals through a quorum of its share
  holders (quorum submission with op seal or unseal), never by one caller:
  the service refuses a single caller's seal of a Shamir barrier
  (seal.ErrShamirBarrierRequiresQuorum), so the panel offers no Seal or
  Unseal action for it and says what the holders do instead.

  A barrier never initialized (no strategy and no initialization time, as a
  Shamir database left by the wizard's "Finish later") holds no root key:
  StorageBarrier.Status reports an empty strategy for it, so the panel takes
  the strategy from the database's configured barrier mode (the mode prop),
  offers no Seal or Unseal, and says what initializes it.

  After every seal or unseal attempt, failed ones included, the panel reads
  the barrier state again and calls onchange, so the database detail
  refreshes its status too: a seal can fail after the barrier sealed (the
  drain timeout), and the state shown must be the database's, not the
  panel's guess.
-->
<script lang="ts">
  import type { Client, DatabaseBarrierStatus } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { showToast } from "$stores/toast.svelte.ts";
  import StatusBadge from "../StatusBadge.svelte";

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

  let status = $state<DatabaseBarrierStatus | null>(null);
  let loading: boolean = $state(true);
  let loadError: string = $state("");

  let confirmSeal: boolean = $state(false);
  let sealing: boolean = $state(false);
  let unsealing: boolean = $state(false);
  let secret: string = $state("");
  let actionError: string = $state("");

  /**
   * A barrier never initialized: no strategy and no initialization time.
   * It holds no root key yet, so nothing seals or unseals it from here.
   */
  let uninitialized = $derived(status !== null && status.strategy === "" && status.initializedAt === undefined);
  /**
   * The strategy protecting this database: the barrier's own once it is
   * initialized, the configured mode while it is pending, and "none" for an
   * initialized barrier that reports no strategy.
   */
  let strategy = $derived(status === null ? "" : status.strategy !== "" ? status.strategy : uninitialized ? mode : "none");
  /** Shamir custody: a quorum of share holders seals and unseals it. */
  let quorum = $derived(strategy === "shamir");
  /** Strategies unsealed with one secret (or none) through this panel. */
  let secretUnseal = $derived(status !== null && !uninitialized && !quorum);
  /**
   * Only a passphrase barrier unseals with a secret the caller types. Every
   * other single-caller strategy (none, or a registered hardware/KMS
   * strategy, DatabaseBarrierManager's WithBarrierStrategyRegistry) unseals
   * with empty credentials: its key material is held by the device.
   */
  let needsSecret = $derived(strategy === "passphrase");

  function message(err: unknown): string {
    return err instanceof Error ? err.message : String(err);
  }

  async function load(): Promise<void> {
    loading = true;
    loadError = "";
    try {
      status = await client.database.barrierStatus(database);
    } catch (err: unknown) {
      loadError = message(err);
    } finally {
      loading = false;
    }
  }

  /** Re-reads the barrier state and tells the parent the database changed. */
  async function refresh(): Promise<void> {
    try {
      status = await client.database.barrierStatus(database);
    } catch (err: unknown) {
      loadError = message(err);
    }
    await onchange?.();
  }

  async function seal(): Promise<void> {
    sealing = true;
    actionError = "";
    try {
      await client.database.seal(database);
      confirmSeal = false;
      showToast("success", `Sealed database "${database}"`);
    } catch (err: unknown) {
      actionError = `Seal failed: ${message(err)}`;
    } finally {
      sealing = false;
    }
    await refresh();
  }

  async function unseal(): Promise<void> {
    unsealing = true;
    actionError = "";
    try {
      await client.database.unseal(database, needsSecret ? secret : "");
      secret = "";
      showToast("success", `Unsealed database "${database}"`);
    } catch (err: unknown) {
      actionError = needsSecret
        ? `Unseal failed: ${message(err)}. Check the passphrase and try again.`
        : `Unseal failed: ${message(err)}.`;
    } finally {
      unsealing = false;
    }
    await refresh();
  }

  onMount(() => {
    void load();
  });
</script>

<div class="card bg-base-200 shadow" data-testid="db-seal-panel">
  <div class="card-body">
    <div class="flex items-center gap-3">
      <h3 class="card-title text-base">Seal</h3>
      {#if status !== null}
        <span data-testid="db-seal-state">
          <StatusBadge
            label={status.sealed ? "sealed" : "unsealed"}
            variant={status.sealed ? "error" : "success"}
          />
        </span>
      {/if}
    </div>

    {#if loading}
      <span class="loading loading-spinner loading-sm text-primary"></span>
    {:else if loadError !== ""}
      <div role="alert" class="alert alert-error text-sm" data-testid="db-seal-load-error">
        <span>Could not read the seal state of "{database}": {loadError}</span>
        <button class="btn btn-ghost btn-xs" onclick={() => void load()}>Retry</button>
      </div>
    {:else if status !== null}
      <p class="text-base-content/70 text-sm">
        {#if status.sealed}
          This database is sealed: its data stays on disk, and every read and write to it is refused
          until it is unsealed.
        {:else}
          Sealing refuses every read and write to this database until it is unsealed. The node and
          other databases are not affected.
        {/if}
        Strategy: <span class="font-mono">{strategy || "not configured"}</span>.
      </p>

      {#if actionError !== ""}
        <div role="alert" class="alert alert-error text-sm" data-testid="db-seal-error">
          <span>{actionError}</span>
        </div>
      {/if}

      {#if uninitialized}
        <p class="text-sm" data-testid="db-seal-uninitialized">
          {#if quorum}
            This Shamir database's custody is not initialized yet, so it holds no root key to seal or
            unseal: it stays sealed until all its share holders are enrolled and custody is initialized
            (Share holders, below). From then on a quorum of its share holders unseals and seals it, each
            submitting their share to the database's barrier quorum.
          {:else}
            This database's barrier is not initialized yet, so it holds no root key to seal or unseal.
            Initialize its barrier first.
          {/if}
        </p>
      {:else if !secretUnseal}
        <p class="text-sm" data-testid="db-seal-shamir">
          A Shamir database is {status.sealed ? "unsealed" : "sealed"} by a quorum of its share holders, not
          from this panel: each holder submits their share to the database's barrier quorum with op
          <span class="font-mono">{status.sealed ? "unseal" : "seal"}</span>.
        </p>
      {:else if !status.sealed}
        {#if confirmSeal}
          <div class="flex items-center justify-between gap-4" data-testid="db-seal-confirm">
            <span class="text-sm">
              Seal database <strong class="font-mono">"{database}"</strong>? Reads and writes are refused until
              it is unsealed{needsSecret ? " with its passphrase" : ""}.
            </span>
            <div class="flex gap-2">
              <button
                class="btn btn-error btn-sm"
                data-testid="db-seal-confirm-btn"
                disabled={sealing}
                onclick={() => void seal()}
              >
                {#if sealing}
                  <span class="loading loading-spinner loading-xs"></span>
                {/if}
                Seal
              </button>
              <button
                class="btn btn-ghost btn-sm"
                disabled={sealing}
                onclick={() => {
                  confirmSeal = false;
                }}
              >
                Cancel
              </button>
            </div>
          </div>
        {:else}
          <button
            class="btn btn-error btn-outline btn-sm w-fit"
            data-testid="db-seal-btn"
            onclick={() => {
              confirmSeal = true;
              actionError = "";
            }}
          >
            Seal database
          </button>
        {/if}
      {:else}
        <form
          class="flex items-end gap-3 pt-2"
          onsubmit={(e: SubmitEvent) => {
            e.preventDefault();
            void unseal();
          }}
        >
          {#if needsSecret}
            <label class="form-control w-full max-w-sm">
              <div class="label">
                <span class="label-text text-xs">Passphrase</span>
              </div>
              <input
                type="password"
                class="input input-bordered input-sm w-full"
                autocomplete="off"
                data-testid="db-unseal-secret"
                bind:value={secret}
                disabled={unsealing}
              />
            </label>
          {/if}
          <button
            type="submit"
            class="btn btn-primary btn-sm"
            data-testid="db-unseal-btn"
            disabled={unsealing || (needsSecret && secret === "")}
          >
            {#if unsealing}
              <span class="loading loading-spinner loading-xs"></span>
            {/if}
            Unseal
          </button>
        </form>
      {/if}
    {/if}
  </div>
</div>
