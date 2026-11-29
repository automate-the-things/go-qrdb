<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  The initialization ceremony as a stepped timeline: `qrdb init` creates the
  ceremony CA and the SO PIN, the holders' CSRs are signed, and the barrier
  becomes operational. The CA's SPKI pin is shown for out-of-band checks;
  CSR signing opens a side sheet with its own deep link.
-->
<script lang="ts">
  import type { CeremonyStatusResponse, Client } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { Copy, Signature, RefreshCw } from "@lucide/svelte";
  import { Button, IconButton, Skeleton, Timeline } from "../../../components/ui/index.ts";
  import type { TimelineStep } from "../../../components/ui/types.ts";
  import { closeSheet, openSheet, routerStore } from "../../../lib/router/router.svelte.ts";
  import { showToast } from "$stores/toast.svelte.ts";
  import KeysNotice from "./KeysNotice.svelte";
  import KeysSection from "./KeysSection.svelte";
  import SignCsrSheet from "./SignCsrSheet.svelte";

  let { client }: { client: Client } = $props();

  /** The sheet name in the URL (#/keys/seal?sheet=sign-csr). */
  const SHEET = "sign-csr";

  let status = $state<CeremonyStatusResponse | null>(null);
  let loading = $state(false);
  let error = $state("");

  /** A server awaiting `qrdb init` (or reporting no state) has no ceremony. */
  const exists = $derived(status !== null && status.state !== "" && status.state !== "awaiting_init");

  const steps: TimelineStep[] = $derived.by(() => {
    const state = status?.state ?? "";
    const initialized = exists;
    const operational = state === "operational";
    return [
      {
        id: "init",
        title: "Initialize",
        description: "qrdb init creates the ceremony CA and provisions the SO PIN.",
        state: initialized ? "done" : "current",
      },
      {
        id: "enrol",
        title: "Sign the holders' CSRs",
        description: "Each Security Officer or custodian sends a CSR; the CA signs it under the SO PIN.",
        state: operational ? "done" : initialized ? "current" : "pending",
      },
      {
        id: "operational",
        title: "Operational",
        description: "The holders claim their envelopes from the qrdb CLI or the desktop app.",
        state: operational ? "done" : "pending",
      },
    ];
  });

  async function refresh(): Promise<void> {
    loading = true;
    error = "";
    try {
      status = await client.ceremony.status();
    } catch (err: unknown) {
      status = null;
      error = err instanceof Error ? err.message : "The ceremony status could not be read";
    } finally {
      loading = false;
    }
  }

  async function copyPin(): Promise<void> {
    const pin = status?.spkiPin ?? "";
    if (pin === "") return;
    try {
      await navigator.clipboard.writeText(pin);
      showToast("success", "SPKI pin copied");
    } catch {
      showToast("error", "The SPKI pin could not be copied. Select it and copy it by hand.");
    }
  }

  onMount(() => {
    void refresh();
  });
</script>

<KeysSection
  title="Ceremony"
  description="The initialization ceremony, step by step, and holder certificates from its CA."
  data-testid="ceremony-card"
>
  <div class="flex flex-wrap items-center gap-2">
    <Button variant="primary" size="sm" icon={Signature} onclick={() => openSheet(SHEET)} data-testid="csr-open">
      Sign a CSR
    </Button>
    <IconButton icon={RefreshCw} label="Refresh the ceremony status" size="sm" disabled={loading} onclick={() => void refresh()} data-testid="ceremony-refresh" />
  </div>

  {#if error}
    <KeysNotice tone="warn" data-testid="ceremony-error">
      The ceremony status could not be read: {error}. Refresh to try again.
    </KeysNotice>
  {:else if loading && status === null}
    <Skeleton lines={3} label="Reading the ceremony status" />
  {:else if status && !exists}
    <p class="max-w-[80ch] text-sm text-lichen" data-testid="ceremony-none">
      No ceremony: this server has not been initialized (<code class="font-mono text-bone">qrdb init</code>).
    </p>
  {:else if status}
    <dl class="grid grid-cols-[max-content_1fr] items-center gap-x-4 gap-y-1 text-sm">
      <dt class="text-lichen">State</dt>
      <dd class="font-mono text-bone" data-testid="ceremony-state">{status.state}</dd>
      <dt class="text-lichen">CA SPKI pin</dt>
      <dd class="flex min-w-0 items-center gap-2">
        <span class="font-mono break-all text-bone select-all" data-testid="ceremony-spki-pin">{status.spkiPin ?? "none"}</span>
        {#if status.spkiPin}
          <IconButton icon={Copy} label="Copy the SPKI pin" size="sm" onclick={() => void copyPin()} data-testid="ceremony-spki-copy" />
        {/if}
      </dd>
    </dl>
  {/if}

  {#if status}
    <Timeline label="Initialization ceremony" {steps} data-testid="ceremony-timeline" />
  {/if}
</KeysSection>

<SignCsrSheet {client} open={routerStore.sheet === SHEET} onclose={closeSheet} />
