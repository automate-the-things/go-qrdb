<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  SummaryStep: the embedded server's configuration, read back before it is
  created.
-->
<script lang="ts">
  import type { AdminCredentialMode } from "../../wizard/setup/StepAdminCredential.svelte";

  let {
    name,
    dataDir,
    serverMode,
    discovery,
    dnsDomain,
    staticPeers,
    barrierMode,
    threshold,
    shares,
    adminMode,
  }: {
    name: string;
    dataDir: string;
    serverMode: "standalone" | "raft";
    discovery: "multicast" | "dns" | "static";
    dnsDomain: string;
    staticPeers: readonly string[];
    barrierMode: "none" | "passphrase" | "shamir";
    threshold: number;
    shares: number;
    adminMode: AdminCredentialMode;
  } = $props();

  const discoveryLabel = $derived(
    discovery === "dns" ? "DNS SRV" : discovery === "multicast" ? "Multicast" : "Static",
  );
  const barrierLabel = $derived(
    barrierMode === "none"
      ? "None"
      : barrierMode === "passphrase"
        ? "Passphrase"
        : `Shamir (${threshold}-of-${shares})`,
  );
  const adminLabel = $derived(
    adminMode === "csr"
      ? "CSR"
      : adminMode === "byoc"
        ? "Bring your own certificate"
        : "Generate (dev/test/evaluation ONLY)",
  );

  const row = "flex items-start justify-between gap-4 px-4 py-3";
  const term = "text-sm text-lichen";
  const value = "text-right text-sm text-bone";
</script>

<div class="flex flex-col gap-4">
  <p class="text-sm text-lichen">Review your server configuration before creating it.</p>

  <dl class="divide-y divide-pewter rounded-md border border-pewter" data-testid="embedded-summary">
    <div class={row}><dt class={term}>Name</dt><dd class="{value} font-semibold">{name}</dd></div>
    <div class={row}>
      <dt class={term}>Data directory</dt>
      <dd class="{value} font-mono">{dataDir || "~/.config/qrdb/data (default)"}</dd>
    </div>
    <div class={row}>
      <dt class={term}>Server mode</dt>
      <dd class={value}>{serverMode === "raft" ? "Raft cluster" : "Standalone"}</dd>
    </div>
    {#if serverMode === "raft"}
      <div class={row}><dt class={term}>Discovery</dt><dd class={value}>{discoveryLabel}</dd></div>
      {#if discovery === "dns" && dnsDomain}
        <div class={row}><dt class={term}>DNS domain</dt><dd class="{value} font-mono">{dnsDomain}</dd></div>
      {/if}
      {#if discovery === "static" && staticPeers.length > 0}
        <div class={row}>
          <dt class={term}>Static peers</dt>
          <dd class="{value} flex flex-col gap-1 font-mono">
            {#each staticPeers as peer (peer)}<span>{peer}</span>{/each}
          </dd>
        </div>
      {/if}
    {/if}
    <div class={row}><dt class={term}>Encryption barrier</dt><dd class={value}>{barrierLabel}</dd></div>
    <div class={row}><dt class={term}>Admin credential</dt><dd class={value}>{adminLabel}</dd></div>
  </dl>

  {#if barrierMode === "shamir"}
    <p role="status" class="rounded-md border border-pewter p-3 text-sm text-bone">
      Each of the {shares} holders you enrolled claims their own sealed envelope afterwards, with their own keys,
      from the qrdb CLI or the desktop app. No share is ever shown here.
    </p>
  {/if}
  {#if adminMode === "generate"}
    <p role="alert" class="rounded-md border border-brass p-3 text-sm text-bone">
      The generated admin private key is saved to a local file on this machine. It is not shown on any page and
      cannot be retrieved again.
    </p>
  {/if}
</div>
