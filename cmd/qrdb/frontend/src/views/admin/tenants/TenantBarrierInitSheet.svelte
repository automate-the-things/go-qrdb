<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  TenantBarrierInitSheet: initializes a tenant's own encryption barrier. The
  tenant admin chooses the strategy (none / passphrase / shamir). A Shamir
  barrier seals each share to an enrolled holder, who claims it from the CLI
  or the desktop app: no share is returned or shown here. Initializing cannot
  be undone, so it is confirmed first.
-->
<script lang="ts">
  import type {
    Client,
    OfficerStatus,
    SealMode,
    TenantBarrierInitRequest,
    TenantBarrierInitResponse,
  } from "@qrdb/sdk";
  import { untrack } from "svelte";
  import { RefreshCw, ShieldCheck } from "@lucide/svelte";
  import { showToast } from "$stores/toast.svelte.ts";
  import {
    Button,
    ConfirmDialog,
    Field,
    Sheet,
    Table,
    TextInput,
  } from "../../../components/ui/index.ts";
  import type { Column } from "../../../components/ui/index.ts";
  import { errorText } from "../tenantDefault.ts";

  let {
    client,
    tenantId,
    open,
    onclose,
    onchanged,
  }: {
    client: Client;
    tenantId: string;
    open: boolean;
    onclose: () => void;
    onchanged: () => void;
  } = $props();

  const strategies: readonly { id: SealMode; label: string; description: string }[] = [
    {
      id: "none",
      label: "None",
      description:
        "No per-tenant encryption barrier; tenant data relies on the system barrier only.",
    },
    {
      id: "passphrase",
      label: "Passphrase",
      description: "Passphrase-derived per-tenant barrier root key. Required at unseal.",
    },
    {
      id: "shamir",
      label: "Shamir (M-of-N)",
      description: "Split the tenant barrier key into M-of-N shares; any M reconstruct it.",
    },
  ];

  const claimColumns: Column<OfficerStatus>[] = [
    { id: "username", label: "Officer", mono: true },
    { id: "shareIndex", label: "Share #", numeric: true, value: (o) => `#${o.shareIndex}` },
    { id: "claim", label: "Status", value: (o) => (o.claimedAt ? "Claimed" : "Pending") },
  ];

  let strategy = $state<SealMode>("passphrase");
  let passphrase = $state("");
  let passphraseConfirm = $state("");
  let threshold = $state("3");
  let shares = $state("5");
  let busy = $state(false);
  let confirming = $state(false);
  // Shamir init result (share-free: only threshold + shareCount).
  let shamirResult = $state<TenantBarrierInitResponse | null>(null);
  let claims = $state<OfficerStatus[]>([]);
  let claimsLoading = $state(false);

  const valid = $derived(
    strategy === "none"
      ? true
      : strategy === "passphrase"
        ? passphrase.length >= 8 && passphrase === passphraseConfirm
        : Number(threshold) > 0 && Number(shares) > 0 && Number(threshold) <= Number(shares),
  );

  // Every opening (or a switch to another tenant) starts from an empty form.
  $effect(() => {
    if (open && tenantId !== "") untrack(reset);
  });

  function reset(): void {
    strategy = "passphrase";
    passphrase = "";
    passphraseConfirm = "";
    threshold = "3";
    shares = "5";
    confirming = false;
    shamirResult = null;
    claims = [];
  }

  /** Refreshes the holder claim status for the tenant barrier. */
  async function refreshClaims(): Promise<void> {
    claimsLoading = true;
    try {
      claims = await client.officers.listTenantOfficers(tenantId);
    } catch {
      // Non-fatal: the table says the status is unavailable.
    } finally {
      claimsLoading = false;
    }
  }

  /** Checks the form, then asks for confirmation: initializing is irreversible. */
  function submit(event: SubmitEvent): void {
    event.preventDefault();
    if (busy) return;
    if (!valid) {
      if (strategy === "passphrase") {
        showToast(
          "error",
          passphrase.length < 8
            ? "Passphrase must be at least 8 characters."
            : "Passphrases do not match.",
        );
      } else {
        showToast(
          "error",
          "Shares required must be greater than zero and not exceed total shares.",
        );
      }
      return;
    }
    confirming = true;
  }

  async function initialize(): Promise<void> {
    const id = tenantId;
    busy = true;
    try {
      const req: TenantBarrierInitRequest = {
        tenantId: id,
        strategy,
        threshold: strategy === "shamir" ? Number(threshold) : 0,
        shares: strategy === "shamir" ? Number(shares) : 0,
        ...(strategy === "passphrase" ? { passphrase } : {}),
      };
      const resp = await client.tenants.barrierInit(req);
      confirming = false;
      if (strategy === "shamir") {
        // Share bytes are never returned: show who has claimed theirs.
        shamirResult = resp;
        showToast("success", `Shamir barrier initialized for tenant "${id}".`);
        await refreshClaims();
        return;
      }
      showToast("success", `Barrier initialized for tenant "${id}".`);
      onclose();
      onchanged();
    } catch (err: unknown) {
      confirming = false;
      showToast("error", errorText(err, "Failed to initialize barrier"));
    } finally {
      busy = false;
    }
  }

  function done(): void {
    onclose();
    onchanged();
  }
</script>

<Sheet
  {open}
  title="Initialize Barrier — {tenantId}"
  description="The tenant admin chooses how this tenant's own encryption barrier is protected."
  {onclose}
  data-testid="tenant-barrier-init-sheet"
>
  {#if shamirResult !== null}
    {@const r = shamirResult}
    <!-- No share is displayed: each holder claims its envelope with its own keys. -->
    <div class="flex flex-col gap-4" data-testid="tenant-shamir-result">
      <div class="flex items-center gap-3">
        <ShieldCheck class="size-6 text-verdigris" aria-hidden="true" />
        <h3 class="text-base font-semibold text-bone">Tenant Shamir Barrier Initialized</h3>
      </div>
      <p class="text-sm text-bone">
        A {r.threshold ?? 0}-of-{r.shareCount ?? r.totalShares ?? 0} Shamir scheme has been initialized.
        Each holder claims its sealed envelope over its own holder certificate from the qrdb CLI (<span
          class="font-mono">qrdb tenant barrier-officer claim --tenant-id {tenantId}</span
        >) or the desktop app. No share is shown here.
      </p>
      <div class="flex items-center justify-between">
        <h3 class="text-sm font-semibold text-bone">Holder Claim Status</h3>
        <Button
          size="sm"
          variant="ghost"
          icon={RefreshCw}
          busy={claimsLoading}
          onclick={() => void refreshClaims()}>Refresh</Button
        >
      </div>
      {#if claims.length === 0}
        <p class="text-sm text-lichen">
          {claimsLoading
            ? "Loading..."
            : "No officers registered yet, or claim status unavailable."}
        </p>
      {:else}
        <Table
          caption="Holder claim status"
          columns={claimColumns}
          rows={claims}
          rowkey={(o) => o.username}
          data-testid="tenant-officer-claim-status-table"
        />
      {/if}
    </div>
  {:else}
    <form id="tenant-barrier-init-form" novalidate class="flex flex-col gap-4" onsubmit={submit}>
      <p class="text-sm text-lichen">
        A cryptographic barrier requires the daemon to have a storage volume pool configured.
      </p>
      <fieldset class="flex flex-col gap-2">
        <legend class="mb-2 text-sm font-medium text-bone">Barrier strategy</legend>
        {#each strategies as s (s.id)}
          <label
            data-testid="barrier-strategy-{s.id}"
            class="flex cursor-pointer gap-3 rounded-lg border p-3 transition-colors duration-(--motion-state) has-focus-visible:ring-2 has-focus-visible:ring-verdigris {strategy ===
            s.id
              ? 'border-verdigris bg-verdigris/8'
              : 'border-pewter hover:border-lichen'}"
          >
            <input
              type="radio"
              name="tenant-barrier-strategy"
              value={s.id}
              bind:group={strategy}
              class="mt-1 accent-(--verdigris)"
            />
            <span class="flex flex-col">
              <span class="text-sm font-medium text-bone">{s.label}</span>
              <span class="text-xs text-lichen">{s.description}</span>
            </span>
          </label>
        {/each}
      </fieldset>

      {#if strategy === "passphrase"}
        <Field id="barrier-passphrase" label="Passphrase" hint="Minimum 8 characters.">
          {#snippet control(a)}
            <TextInput
              {...a}
              type="password"
              autocomplete="new-password"
              placeholder="Enter a strong passphrase"
              bind:value={passphrase}
            />
          {/snippet}
        </Field>
        <Field id="barrier-passphrase-confirm" label="Confirm passphrase">
          {#snippet control(a)}
            <TextInput
              {...a}
              type="password"
              autocomplete="new-password"
              placeholder="Re-enter passphrase"
              bind:value={passphraseConfirm}
            />
          {/snippet}
        </Field>
      {:else if strategy === "shamir"}
        <p class="text-sm text-lichen">
          The tenant barrier key is split into N shares; any M reconstruct it. Security Officers
          claim their individual shares via the officer claim flow — no shares are returned at
          initialization. Ensure officers are registered before initializing.
        </p>
        <div class="grid grid-cols-2 gap-4">
          <Field id="barrier-threshold" label="Shares required (M)">
            {#snippet control(a)}
              <TextInput {...a} type="number" min="1" max="10" bind:value={threshold} />
            {/snippet}
          </Field>
          <Field id="barrier-shares" label="Total shares (N)">
            {#snippet control(a)}
              <TextInput {...a} type="number" min="1" max="10" bind:value={shares} />
            {/snippet}
          </Field>
        </div>
      {:else}
        <p class="text-sm text-brass" data-testid="barrier-strategy-none-note">
          No per-tenant barrier: this tenant's data relies on the system barrier only.
        </p>
      {/if}
    </form>
  {/if}

  {#snippet footer()}
    <div class="flex w-full justify-end gap-2">
      {#if shamirResult !== null}
        <Button variant="primary" onclick={done} data-testid="tenant-shamir-done-btn">Done</Button>
      {:else}
        <Button variant="ghost" onclick={onclose}>Cancel</Button>
        <Button
          variant="primary"
          type="submit"
          form="tenant-barrier-init-form"
          disabled={!valid}
          {busy}
          data-testid="tenant-barrier-init-submit">Initialize Barrier</Button
        >
      {/if}
    </div>
  {/snippet}
</Sheet>

<ConfirmDialog
  bind:open={confirming}
  title="Initialize this barrier?"
  message="Initialize tenant {tenantId}'s encryption barrier with the {strategy} strategy. A barrier is initialized once; this cannot be undone."
  confirmLabel="Initialize"
  danger={false}
  {busy}
  onconfirm={initialize}
  data-testid="tenant-barrier-init-confirm"
/>
