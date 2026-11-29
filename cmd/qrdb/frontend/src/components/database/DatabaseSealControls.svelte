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
  One database's encryption barrier: whether it is sealed, the seal (after a
  confirm) and, for a passphrase barrier, the unseal with its passphrase. A
  Shamir barrier unseals through its holders' shares.
-->
<script lang="ts">
  import { isDesktop, type Client, type DatabaseBarrierStatus } from "@qrdb/sdk";
  import { Lock, LockOpen } from "@lucide/svelte";
  import { onMount } from "svelte";
  import { showToast } from "../../stores/toast.svelte.ts";
  import { Button, ConfirmDialog, Field, Skeleton, StatusDot, TextInput } from "../ui/index.ts";
  import { errorMessage } from "./settings-validation.ts";

  let { client, database, mode }: { client: Client; database: string; mode: string } = $props();

  const headingId = $props.id();
  // The desktop SDK has no per-database seal binding: it refuses both.
  const desktop = isDesktop();

  let status: DatabaseBarrierStatus | null = $state(null);
  let loading = $state(true);
  let confirmSeal = $state(false);
  let busy = $state(false);
  let passphrase = $state("");

  async function load(): Promise<void> {
    loading = true;
    try {
      status = await client.database.barrierStatus(database);
    } catch (err: unknown) {
      showToast("error", errorMessage(err, "Failed to load the barrier state"));
    } finally {
      loading = false;
    }
  }

  async function seal(): Promise<void> {
    busy = true;
    try {
      await client.database.seal(database);
      confirmSeal = false;
      showToast("success", `Database "${database}" sealed`);
      await load();
    } catch (err: unknown) {
      showToast("error", errorMessage(err, "Failed to seal the database"));
    } finally {
      busy = false;
    }
  }

  async function unseal(): Promise<void> {
    if (passphrase === "") return;
    busy = true;
    try {
      await client.database.unseal(database, passphrase);
      passphrase = "";
      showToast("success", `Database "${database}" unsealed`);
      await load();
    } catch (err: unknown) {
      showToast("error", errorMessage(err, "Failed to unseal the database"));
    } finally {
      busy = false;
    }
  }

  onMount(() => {
    void load();
  });
</script>

<section class="flex flex-col gap-3 rounded-lg border border-pewter bg-felt p-4" aria-labelledby={headingId} data-testid="database-seal">
  <h2 id={headingId} class="text-sm font-semibold text-bone">Seal</h2>
  <p class="text-sm text-lichen">A sealed database's data is unreadable until it is unsealed.</p>
  {#if loading && status === null}
    <Skeleton lines={1} label="Loading the barrier state" />
  {:else if status !== null}
    <div data-testid="database-seal-state">
      <StatusDot tone={status.sealed ? "warn" : "ok"} label={status.sealed ? "Sealed" : "Unsealed"} />
    </div>
    {#if desktop}
      <p class="text-sm text-lichen" data-testid="database-seal-desktop">The desktop app cannot seal or unseal a database; use the web console.</p>
    {:else if !status.sealed}
      <div>
        <Button variant="danger" icon={Lock} onclick={() => (confirmSeal = true)} disabled={busy} data-testid="database-seal-button">Seal database</Button>
      </div>
    {:else if mode === "passphrase"}
      <form
        class="flex items-end gap-3"
        onsubmit={(e) => {
          e.preventDefault();
          void unseal();
        }}
      >
        <div class="w-72">
          <Field label="Passphrase">
            {#snippet control(a)}<TextInput {...a} type="password" autocomplete="off" bind:value={passphrase} disabled={busy} data-testid="database-unseal-passphrase" />{/snippet}
          </Field>
        </div>
        <Button variant="primary" type="submit" icon={LockOpen} busy={busy} disabled={passphrase === ""} data-testid="database-unseal-button">Unseal database</Button>
      </form>
    {:else}
      <p class="text-sm text-lichen">Unseal it with the holders' shares.</p>
    {/if}
  {/if}
</section>

<ConfirmDialog
  open={confirmSeal}
  title="Seal database"
  message={`Seal database "${database}"? Its data is unreadable until it is unsealed.`}
  confirmLabel="Seal database"
  danger
  onconfirm={() => void seal()}
  oncancel={() => (confirmSeal = false)}
  data-testid="database-seal-confirm"
/>
