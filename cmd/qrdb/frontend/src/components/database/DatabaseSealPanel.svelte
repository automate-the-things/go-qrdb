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
  (POST /v1/databases/{name}/unseal) with the database's passphrase. Sealing
  touches this database only: the node and every other database stay as
  they are.

  A Shamir database is unsealed by a quorum of its share holders, not by a
  secret typed here, so it offers Seal only and says so.
-->
<script lang="ts">
  import type { Client, DatabaseBarrierStatus } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { showToast } from "$stores/toast.svelte.ts";
  import StatusBadge from "../StatusBadge.svelte";

  let {
    client,
    database,
  }: {
    client: Client;
    database: string;
  } = $props();

  let status = $state<DatabaseBarrierStatus | null>(null);
  let loading: boolean = $state(true);
  let loadError: string = $state("");

  let confirmSeal: boolean = $state(false);
  let sealing: boolean = $state(false);
  let unsealing: boolean = $state(false);
  let secret: string = $state("");
  let actionError: string = $state("");

  /** Strategies unsealed with one secret (or none) through this panel. */
  let secretUnseal = $derived(status !== null && status.strategy !== "shamir");
  /** A none barrier holds no secret: it unseals with an empty one. */
  let needsSecret = $derived(status?.strategy !== "none");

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

  async function seal(): Promise<void> {
    sealing = true;
    actionError = "";
    try {
      await client.database.seal(database);
      confirmSeal = false;
      showToast("success", `Sealed database "${database}"`);
      await load();
    } catch (err: unknown) {
      actionError = `Seal failed: ${message(err)}`;
    } finally {
      sealing = false;
    }
  }

  async function unseal(): Promise<void> {
    unsealing = true;
    actionError = "";
    try {
      await client.database.unseal(database, secret);
      secret = "";
      showToast("success", `Unsealed database "${database}"`);
      await load();
    } catch (err: unknown) {
      actionError = `Unseal failed: ${message(err)}. Check the passphrase and try again.`;
    } finally {
      unsealing = false;
    }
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
        Strategy: <span class="font-mono">{status.strategy || "none"}</span>.
      </p>

      {#if actionError !== ""}
        <div role="alert" class="alert alert-error text-sm" data-testid="db-seal-error">
          <span>{actionError}</span>
        </div>
      {/if}

      {#if !status.sealed}
        {#if confirmSeal}
          <div class="flex items-center justify-between gap-4" data-testid="db-seal-confirm">
            <span class="text-sm">
              Seal database <strong class="font-mono">"{database}"</strong>? Reads and writes are refused until
              it is unsealed{secretUnseal && needsSecret ? " with its passphrase" : ""}.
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
      {:else if secretUnseal}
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
      {:else}
        <p class="text-sm" data-testid="db-unseal-shamir">
          A Shamir database is unsealed by a quorum of its share holders, not with a passphrase.
        </p>
      {/if}
    {/if}
  </div>
</div>
