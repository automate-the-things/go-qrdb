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
  import { Info } from "@lucide/svelte";
  import { showToast } from "$stores/toast.svelte.ts";
  import { Button, Field, Select, TextInput } from "./ui/index.ts";
  import type { Option } from "./ui/index.ts";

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

  const DOMAINS: readonly Option<QuorumDomain>[] = [
    { value: "unseal", label: "Unseal" },
    { value: "recovery", label: "Recovery" },
  ];
  const POLICIES: readonly Option<FactorPolicy>[] = [
    { value: "designated", label: "Designated factor" },
    { value: "any-enrolled", label: "Any enrolled factor" },
  ];

  let domainValue: string = $state("unseal");
  let thresholdText: string = $state("2");
  let policyValue: string = $state("designated");
  let revokeUsername: string = $state("");
  let revokeThresholdText: string = $state("0");
  const domain = $derived(domainValue as QuorumDomain);
  const policy = $derived(policyValue as FactorPolicy);
  const threshold = $derived(Number(thresholdText));
  const revokeThreshold = $derived(Number(revokeThresholdText));
  let soPin: string = $state("");
  let loading: boolean = $state(false);
  let openRound = $state<QuorumRound | null>(null);

  async function startRekey(): Promise<void> {
    try {
      loading = true;
      openRound = await onStartRekey({ domain, threshold, policy, soPin });
      soPin = "";
      showToast("success", `Rekey round opened: ${openRound.required} holders must submit`);
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : "Failed to start the rekey");
    } finally {
      loading = false;
    }
  }

  async function revoke(): Promise<void> {
    const username = revokeUsername.trim();
    if (username === "") {
      showToast("warning", "The holder to revoke is required");
      return;
    }
    try {
      loading = true;
      openRound = await onRevoke({ domain, username, threshold: revokeThreshold, soPin });
      soPin = "";
      revokeUsername = "";
      showToast("success", `Revocation of ${username} opened: ${openRound.required} holders must submit`);
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : "Failed to revoke the holder");
    } finally {
      loading = false;
    }
  }
</script>

<div class="space-y-3" data-testid="rekey-panel">
  <h3 class="text-sm font-semibold text-bone">Rekey or revoke</h3>
  <p class="text-xs text-lichen">
    {systemScope ? "Opening a round needs the SO PIN." : "Opening a round needs the barrier's rekey permission."}
    A quorum of the current holders completes it
    (<span class="font-mono">{submitCommand}</span>); each holder in the new share
    set then claims a new envelope.
  </p>

  {#if systemScope}
    <div class="grid grid-cols-2 gap-4">
      <Field label="Domain" id="rekey-domain">
        {#snippet control(a)}<Select {...a} size="sm" options={DOMAINS} bind:value={domainValue} data-testid="rekey-domain" />{/snippet}
      </Field>
      <Field label="SO PIN" id="rekey-so-pin">
        {#snippet control(a)}<TextInput {...a} size="sm" type="password" bind:value={soPin} data-testid="rekey-so-pin" />{/snippet}
      </Field>
    </div>
  {/if}

  <div class="grid grid-cols-3 items-end gap-4">
    <Field label="New threshold" id="rekey-threshold">
      {#snippet control(a)}<TextInput {...a} size="sm" type="number" min="2" mono bind:value={thresholdText} data-testid="rekey-threshold" />{/snippet}
    </Field>
    <Field label="Factor policy" id="rekey-policy">
      {#snippet control(a)}<Select {...a} size="sm" options={POLICIES} bind:value={policyValue} data-testid="rekey-policy" />{/snippet}
    </Field>
    <Button variant="primary" size="sm" onclick={() => void startRekey()} disabled={loading || threshold < 2} data-testid="start-rekey-btn">
      Start rekey
    </Button>
  </div>

  <div class="grid grid-cols-3 items-end gap-4">
    <Field label="Holder to revoke" id="revoke-username">
      {#snippet control(a)}<TextInput {...a} size="sm" bind:value={revokeUsername} data-testid="revoke-username" />{/snippet}
    </Field>
    <Field label="New threshold (0 keeps it)" id="revoke-threshold">
      {#snippet control(a)}<TextInput {...a} size="sm" type="number" min="0" mono bind:value={revokeThresholdText} data-testid="revoke-threshold" />{/snippet}
    </Field>
    <Button variant="danger" size="sm" onclick={() => void revoke()} disabled={loading || revokeUsername.trim() === ""} data-testid="revoke-holder-btn">
      Revoke
    </Button>
  </div>

  {#if openRound !== null}
    <div role="status" class="flex items-start gap-2 rounded-lg border border-series-3/40 bg-series-3/10 px-3 py-2 text-xs text-bone" data-testid="open-round">
      <Info class="h-3 w-3 shrink-0" />
      <span>
        Open {openRound.op} round on the {openRound.domain} domain:
        {openRound.submitted} of {openRound.required} submissions,
        expires {new Date(openRound.expiresAt).toLocaleString()}.
        {#if openRound.remove && openRound.remove.length > 0}
          Removes {openRound.remove.join(", ")}.
        {/if}
      </span>
    </div>
  {/if}
</div>
