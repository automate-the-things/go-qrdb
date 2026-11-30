<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  ConnectionManager: the page for choosing a server. The saved servers
  (ProfileList), the embedded servers on this machine (EmbeddedServerPanel),
  and the two ways to add one: create an embedded server
  (EmbeddedSetupWizard) or connect to a remote daemon (AddServerForm). An
  invitation is redeemed in RedeemInvitationModal. MainApp hosts this page.
-->
<script lang="ts">
  import type { Client } from "@qrdb/sdk";
  import { Database, Plus, Server, Ticket } from "@lucide/svelte";
  import { Button, EmptyState, Skeleton } from "./ui/index.ts";
  import RedeemInvitationModal from "./RedeemInvitationModal.svelte";
  import EmbeddedServerPanel from "./EmbeddedServerPanel.svelte";
  import AddServerForm from "./connections/AddServerForm.svelte";
  import EmbeddedSetupWizard from "./connections/EmbeddedSetupWizard.svelte";
  import ProfileList from "./connections/ProfileList.svelte";
  import { connManagerStore } from "$stores/connection-manager.svelte.ts";
  import type { ConnectionState } from "$stores/connection-manager.svelte.ts";

  let {
    client,
    onConnect,
  }: {
    client: Client;
    onConnect: (state: ConnectionState) => void;
  } = $props();

  type ActivePanel = "none" | "embedded" | "external";
  let activePanel: ActivePanel = $state("none");

  /** Whether the redeem-an-invitation modal is open. */
  let showRedeem = $state(false);

  function toggle(panel: Exclude<ActivePanel, "none">): void {
    activePanel = activePanel === panel ? "none" : panel;
  }

  function closePanel(): void {
    activePanel = "none";
  }
</script>

<div class="flex min-h-screen flex-col" data-testid="connection-manager">
  <header class="border-b border-pewter px-6 py-4">
    <div class="flex items-center gap-3">
      <Database class="size-7 text-verdigris" strokeWidth={2} aria-hidden="true" />
      <div>
        <h1 class="text-xl leading-none font-semibold text-bone">QRDB</h1>
        <p class="text-xs text-lichen">Connection manager</p>
      </div>
    </div>
  </header>

  <main class="flex-1 overflow-auto p-6">
    {#if connManagerStore.loading}
      <div class="mx-auto max-w-md py-20">
        <Skeleton lines={3} label="Loading servers" />
      </div>
    {:else if connManagerStore.profiles.length === 0 && activePanel === "none"}
      <div class="flex flex-col items-center justify-center py-12">
        <section class="w-full max-w-md rounded-md border border-pewter bg-basalt p-6">
          <EmptyState
            icon={Database}
            title="No servers configured"
            description="Create an embedded server or connect to a remote QRDB daemon to get started."
          />
          <div class="flex flex-col gap-2">
            {#if connManagerStore.embeddedAvailable}
              <Button variant="primary" icon={Database} class="w-full" onclick={() => toggle("embedded")}>
                Create embedded server
              </Button>
            {/if}
            <Button variant="secondary" icon={Server} class="w-full" onclick={() => toggle("external")}>
              Connect to server
            </Button>
            <Button variant="ghost" icon={Ticket} class="w-full" onclick={() => (showRedeem = true)}>
              Redeem invitation
            </Button>
          </div>
        </section>
        <div class="mt-6 w-full max-w-md">
          <EmbeddedServerPanel
            {client}
            available={connManagerStore.embeddedAvailable}
            onStartNew={() => toggle("embedded")}
          />
        </div>
      </div>
    {:else if connManagerStore.profiles.length > 0}
      <div class="mb-6 flex items-center justify-between">
        <h2 class="text-lg font-semibold text-bone">Servers</h2>
        <div class="flex gap-2">
          {#if connManagerStore.embeddedAvailable}
            <Button
              size="sm"
              icon={Plus}
              onclick={() => toggle("embedded")}
              aria-pressed={activePanel === "embedded"}
            >
              Embedded
            </Button>
          {/if}
          <Button
            variant="primary"
            size="sm"
            icon={Plus}
            onclick={() => toggle("external")}
            aria-pressed={activePanel === "external"}
          >
            Server
          </Button>
          <Button variant="ghost" size="sm" icon={Ticket} onclick={() => (showRedeem = true)}>
            Redeem invitation
          </Button>
        </div>
      </div>

      <EmbeddedServerPanel
        {client}
        available={connManagerStore.embeddedAvailable}
        onStartNew={() => {
          if (activePanel !== "embedded") toggle("embedded");
        }}
      />

      <ProfileList {client} {onConnect} />
    {/if}

    {#if activePanel === "embedded"}
      <EmbeddedSetupWizard {client} {onConnect} onclose={closePanel} />
    {:else if activePanel === "external"}
      <AddServerForm {client} {onConnect} onclose={closePanel} />
    {/if}
  </main>
</div>

<RedeemInvitationModal {client} open={showRedeem} onClose={() => (showRedeem = false)} />
