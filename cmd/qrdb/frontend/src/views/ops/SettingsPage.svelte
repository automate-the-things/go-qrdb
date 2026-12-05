<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Settings (#/ops/settings): the connection, the server's setup state,
  appearance, the version, and on desktop with an external server the
  daemon that runs it.
-->
<script lang="ts">
  import { onMount } from "svelte";
  import type { Client } from "@qrdb/sdk";
  import { isDesktop } from "@qrdb/sdk";
  import { themeStore, toggleTheme } from "$stores/theme.svelte.ts";
  import { connManagerStore, disconnectProfile } from "$stores/connection-manager.svelte.ts";
  import { navigateToAdmin } from "../../stores/navigation.svelte.ts";
  import { Button, SegmentedControl, StatusDot } from "../../components/ui/index.ts";
  import { errorText } from "../cluster/cluster-form.ts";

  let { client }: { client: Client } = $props();

  let versionInfo = $state<Record<string, string>>({});
  /** The SDK client's transport status, re-read after anything that can change it. */
  let clientConnected = $state(false);
  let disconnecting = $state(false);
  let disconnectError = $state("");

  let serverInitialized = $state<boolean | null>(null);
  let embeddedAvailable = $state<boolean | null>(null);
  let serverLoading = $state(true);
  let serverError = $state("");

  const activeId = $derived(connManagerStore.activeProfileId);
  const profile = $derived(connManagerStore.profiles.find((p) => p.id === activeId));
  const profileState = $derived(connManagerStore.states.get(activeId));
  /** Connected when the transport is up and the profile was not disconnected. */
  const isConnected = $derived(clientConnected && profileState?.status !== "disconnected");
  const transportLabel = $derived(
    profile === undefined ? "Unknown" : profile.type === "embedded" ? "embedded" : (profile.external?.transport ?? "Unknown"),
  );
  const addressLabel = $derived(
    profile === undefined
      ? "Not connected"
      : profile.type === "embedded"
        ? "(embedded)"
        : (profile.external?.address ?? "Not connected"),
  );
  /** Only an external profile on desktop has a separate qrdbd process. */
  const daemonAvailable = $derived(isDesktop() && profile?.type === "external");

  const themes = [
    { value: "dark", label: "Dark" },
    { value: "light", label: "Light" },
  ];

  function refreshConnected(): void {
    try {
      clientConnected = client.connection.isConnected();
    } catch {
      clientConnected = false;
    }
  }

  // A reconnect from the shell while Settings is open shows Connected again.
  $effect(() => {
    void client;
    void connManagerStore.states.get(connManagerStore.activeProfileId)?.status;
    refreshConnected();
  });

  function loadVersionInfo(): void {
    try {
      versionInfo = client.connection.getVersion() as Record<string, string>;
    } catch {
      versionInfo = {};
    }
  }

  async function loadServerInfo(): Promise<void> {
    serverLoading = true;
    serverError = "";
    try {
      const [init, embedded] = await Promise.all([client.config.initialized(), client.config.isEmbeddedAvailable()]);
      serverInitialized = init.initialized;
      embeddedAvailable = embedded;
    } catch (err: unknown) {
      serverError = `The server did not report its setup: ${errorText(err)}.`;
    } finally {
      serverLoading = false;
    }
  }

  /** Closes the client, then disconnects the profile, which returns to the connection list. */
  async function disconnect(): Promise<void> {
    disconnecting = true;
    disconnectError = "";
    try {
      await client.connection.disconnect();
      await disconnectProfile(client, connManagerStore.activeProfileId);
    } catch (err: unknown) {
      disconnectError = `The connection did not close: ${errorText(err)}.`;
    } finally {
      refreshConnected();
      disconnecting = false;
    }
  }

  function chooseTheme(next: string): void {
    if (next !== themeStore.theme) toggleTheme();
  }

  onMount(() => {
    refreshConnected();
    loadVersionInfo();
    void loadServerInfo();
  });
</script>

<div class="flex flex-col gap-8" data-testid="settings-page">
  <header>
    <h1 class="text-2xl font-semibold">Settings</h1>
    <p class="text-sm text-lichen">The connection, appearance and version.</p>
  </header>

  <section class="flex flex-col gap-3" aria-labelledby="settings-connection-title" data-testid="settings-connection">
    <h2 id="settings-connection-title" class="text-lg font-semibold">Connection</h2>
    <dl class="grid grid-cols-1 gap-3 text-sm sm:grid-cols-3">
      <div>
        <dt class="text-lichen">Status</dt>
        <dd class="flex items-center gap-2" data-testid="settings-connection-status">
          <StatusDot tone={isConnected ? "ok" : "danger"} label={isConnected ? "Connected" : "Disconnected"} />
        </dd>
      </div>
      <div><dt class="text-lichen">Transport</dt><dd class="font-mono" data-testid="settings-transport">{transportLabel}</dd></div>
      <div><dt class="text-lichen">Address</dt><dd class="break-all font-mono" data-testid="settings-address">{addressLabel}</dd></div>
    </dl>
    {#if profileState?.error !== undefined}
      <p role="alert" class="text-sm" data-testid="settings-connection-error">{profileState.error}</p>
    {/if}
    {#if disconnectError !== ""}
      <p role="alert" class="text-sm" data-testid="settings-disconnect-error">{disconnectError}</p>
    {/if}
    <div>
      <Button
        variant="danger"
        busy={disconnecting}
        disabled={!isConnected}
        onclick={() => void disconnect()}
        data-testid="settings-disconnect">Disconnect</Button
      >
    </div>
  </section>

  <section class="flex flex-col gap-3" aria-labelledby="settings-server-title" data-testid="settings-server">
    <h2 id="settings-server-title" class="text-lg font-semibold">Server</h2>
    {#if serverLoading}
      <p class="text-sm text-lichen">Reading the server's setup…</p>
    {:else if serverError !== ""}
      <p role="alert" class="text-sm" data-testid="settings-server-error">{serverError}</p>
    {:else}
      <dl class="grid grid-cols-1 gap-3 text-sm sm:grid-cols-3">
        <div><dt class="text-lichen">Initialized</dt><dd data-testid="settings-server-initialized">{serverInitialized ? "Yes" : "No"}</dd></div>
        <div>
          <dt class="text-lichen">Embedded server available</dt>
          <dd data-testid="settings-server-embedded">{embeddedAvailable ? "Yes" : "No"}</dd>
        </div>
      </dl>
    {/if}
  </section>

  <section class="flex flex-col gap-3" aria-labelledby="settings-appearance-title" data-testid="settings-appearance">
    <h2 id="settings-appearance-title" class="text-lg font-semibold">Appearance</h2>
    <p class="text-sm text-lichen">The theme is saved on this device.</p>
    <SegmentedControl
      label="Theme"
      options={themes}
      value={themeStore.theme}
      onchange={chooseTheme}
      data-testid="settings-theme"
    />
  </section>

  {#if daemonAvailable}
    <section class="flex flex-col gap-3" aria-labelledby="settings-daemon-title" data-testid="settings-daemon">
      <h2 id="settings-daemon-title" class="text-lg font-semibold">Daemon</h2>
      <p class="text-sm text-lichen">Start, stop and read the logs of the qrdbd process for this server.</p>
      <div>
        <Button onclick={() => navigateToAdmin(activeId, "daemon")} data-testid="settings-open-daemon">Open daemon</Button>
      </div>
    </section>
  {/if}

  <section class="flex flex-col gap-3" aria-labelledby="settings-version-title" data-testid="settings-version">
    <h2 id="settings-version-title" class="text-lg font-semibold">Version</h2>
    {#if Object.keys(versionInfo).length === 0}
      <p class="text-sm text-lichen">The version is not available.</p>
    {:else}
      <dl class="flex flex-col gap-2 text-sm">
        {#each Object.entries(versionInfo) as [key, value] (key)}
          <div class="flex gap-3"><dt class="w-40 text-lichen">{key}</dt><dd class="font-mono">{value}</dd></div>
        {/each}
      </dl>
    {/if}
  </section>
</div>
