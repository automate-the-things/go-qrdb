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

  HolderRekeyPanel.svelte
  =======================
  Opens a rekey round, or a revocation (a rekey that removes one holder), on
  a Shamir barrier, and shows the round it opened. It serves the system
  barrier (with a domain and the SO PIN) and a tenant or database barrier
  (unseal domain only, authorized by RBAC) through the two callbacks its
  owner supplies.

  Opening a round is all this does: a quorum of the current holders
  completes it from the qrdb CLI or the desktop app, with keys that never
  enter the page.
-->
<script lang="ts" module>
  import type { FactorPolicy, QuorumDomain } from "@qrdb/sdk";

  /** A rekey request as the panel collects it. */
  export interface RekeyInput {
    readonly domain: QuorumDomain;
    readonly threshold: number;
    readonly policy: FactorPolicy;
    readonly soPin: string;
  }

  /** A revocation request as the panel collects it. */
  export interface RevokeInput {
    readonly domain: QuorumDomain;
    readonly username: string;
    /** 0 keeps the current threshold. */
    readonly threshold: number;
    readonly soPin: string;
  }
</script>

<script lang="ts">
  import type { QuorumRound } from "@qrdb/sdk";
  import { Button, Field, Select, TextInput } from "./ui/index.ts";
  import { showToast } from "$stores/toast.svelte.ts";

  let {
    onStartRekey,
    onRevoke,
    systemScope = false,
    submitCommand,
  }: {
    onStartRekey: (req: RekeyInput) => Promise<QuorumRound>;
    onRevoke: (req: RevokeInput) => Promise<QuorumRound>;
    /** The system barrier: shows the domain choice and the SO PIN. */
    systemScope?: boolean;
    /** The CLI command holders run to complete the round. */
    submitCommand: string;
  } = $props();

  const domains = [
    { value: "unseal", label: "Unseal" },
    { value: "recovery", label: "Recovery" },
  ];
  const policies = [
    { value: "designated", label: "Designated factor" },
    { value: "any-enrolled", label: "Any enrolled factor" },
  ];

  let domain = $state<string>("unseal");
  let threshold = $state("2");
  let policy = $state<string>("designated");
  let revokeUsername = $state("");
  let revokeThreshold = $state("0");
  let soPin = $state("");
  let loading = $state(false);
  let openRound = $state<QuorumRound | null>(null);

  const thresholdNum = $derived(Number.parseInt(threshold, 10));

  function asDomain(): QuorumDomain {
    return domain === "recovery" ? "recovery" : "unseal";
  }

  async function startRekey(): Promise<void> {
    try {
      loading = true;
      openRound = await onStartRekey({
        domain: asDomain(),
        threshold: thresholdNum,
        policy: policy === "any-enrolled" ? "any-enrolled" : "designated",
        soPin,
      });
      soPin = "";
      showToast("success", `Rekey round opened: ${openRound.required} holders must submit`);
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : "The rekey round could not be opened");
    } finally {
      loading = false;
    }
  }

  async function revoke(): Promise<void> {
    const username = revokeUsername.trim();
    if (username === "") {
      showToast("warning", "Enter the holder to revoke.");
      return;
    }
    const t = Number.parseInt(revokeThreshold, 10);
    try {
      loading = true;
      openRound = await onRevoke({ domain: asDomain(), username, threshold: Number.isNaN(t) ? 0 : t, soPin });
      soPin = "";
      revokeUsername = "";
      showToast("success", `Revocation of ${username} opened: ${openRound.required} holders must submit`);
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : "The holder could not be revoked");
    } finally {
      loading = false;
    }
  }
</script>

<div class="flex flex-col gap-3" data-testid="rekey-panel">
  <h3 class="text-sm font-semibold text-bone">Rekey or revoke</h3>
  <p class="text-sm text-lichen">
    {systemScope ? "Opening a round needs the SO PIN." : "Opening a round needs the barrier's rekey permission."}
    A quorum of the current holders completes it
    (<span class="font-mono text-bone">{submitCommand}</span>); each holder in the new share set then claims a new
    envelope.
  </p>

  {#if systemScope}
    <div class="grid grid-cols-2 gap-4">
      <Field label="Domain">
        {#snippet control(c)}
          <Select {...c} options={domains} bind:value={domain} data-testid="rekey-domain" />
        {/snippet}
      </Field>
      <Field label="SO PIN">
        {#snippet control(c)}
          <TextInput {...c} type="password" autocomplete="off" bind:value={soPin} data-testid="rekey-so-pin" />
        {/snippet}
      </Field>
    </div>
  {/if}

  <div class="grid grid-cols-3 items-end gap-4">
    <Field label="New threshold">
      {#snippet control(c)}
        <TextInput {...c} type="number" min="2" bind:value={threshold} data-testid="rekey-threshold" />
      {/snippet}
    </Field>
    <Field label="Factor policy">
      {#snippet control(c)}
        <Select {...c} options={policies} bind:value={policy} data-testid="rekey-policy" />
      {/snippet}
    </Field>
    <div>
      <Button
        variant="primary"
        size="sm"
        busy={loading}
        disabled={loading || !(thresholdNum >= 2)}
        onclick={() => void startRekey()}
        data-testid="start-rekey-btn"
      >
        Start rekey
      </Button>
    </div>
  </div>

  <div class="grid grid-cols-3 items-end gap-4">
    <Field label="Holder to revoke">
      {#snippet control(c)}
        <TextInput {...c} autocomplete="off" bind:value={revokeUsername} data-testid="revoke-username" />
      {/snippet}
    </Field>
    <Field label="New threshold" hint="0 keeps it.">
      {#snippet control(c)}
        <TextInput {...c} type="number" min="0" bind:value={revokeThreshold} data-testid="revoke-threshold" />
      {/snippet}
    </Field>
    <div>
      <Button
        variant="danger"
        size="sm"
        disabled={loading || revokeUsername.trim() === ""}
        onclick={() => void revoke()}
        data-testid="revoke-holder-btn"
      >
        Revoke
      </Button>
    </div>
  </div>

  {#if openRound !== null}
    <p role="status" class="rounded-sm border border-pewter bg-basalt px-3 py-2 text-sm text-bone" data-testid="open-round">
      Open {openRound.op} round on the {openRound.domain} domain:
      {openRound.submitted} of {openRound.required} submissions, expires
      {new Date(openRound.expiresAt).toLocaleString()}.
      {#if openRound.remove && openRound.remove.length > 0}
        Removes {openRound.remove.join(", ")}.
      {/if}
    </p>
  {/if}
</div>
