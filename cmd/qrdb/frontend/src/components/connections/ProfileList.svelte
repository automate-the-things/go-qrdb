<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  ProfileList: the connection manager's saved servers. Each profile shows
  its address or mode, its connection status and when it was last used, with
  Connect, Disconnect and Delete. A connected profile opens on click.
-->
<script lang="ts">
  import type { Client } from "@qrdb/sdk";
  import { Clock, Database, PlugZap, Server, Trash2, Unplug } from "@lucide/svelte";
  import { Button, ConfirmDialog, IconButton, StatusDot } from "../ui/index.ts";
  import type { Tone } from "../ui/types.ts";
  import {
    connManagerStore,
    connectProfile,
    deleteProfile,
    disconnectProfile,
    setActiveProfile,
  } from "$stores/connection-manager.svelte.ts";
  import type { ConnectionProfile, ConnectionState } from "$stores/connection-manager.svelte.ts";

  let {
    client,
    onConnect,
  }: {
    client: Client;
    onConnect: (state: ConnectionState) => void;
  } = $props();

  const tones: Record<ConnectionState["status"], Tone> = {
    disconnected: "neutral",
    connecting: "info",
    "needs-init": "warn",
    sealed: "warn",
    connected: "ok",
    error: "danger",
  };

  const labels: Record<ConnectionState["status"], string> = {
    disconnected: "Disconnected",
    connecting: "Connecting",
    "needs-init": "Needs init",
    sealed: "Sealed",
    connected: "Connected",
    error: "Error",
  };

  let pendingDeleteId: string | null = $state(null);
  let deleteOpen = $state(false);
  const pendingProfile = $derived(
    connManagerStore.profiles.find((p) => p.id === pendingDeleteId),
  );

  /** Returns the connection state for a profile, or a default disconnected state. */
  function stateFor(profileId: string): ConnectionState {
    return (
      connManagerStore.states.get(profileId) ?? {
        profileId,
        status: "disconnected",
        isEmbedded: false,
      }
    );
  }

  /** Formats an ISO 8601 timestamp as a locale date string. */
  function formatDate(iso: string): string {
    return new Date(iso).toLocaleDateString(undefined, {
      year: "numeric",
      month: "short",
      day: "numeric",
    });
  }

  async function handleConnect(profileId: string): Promise<void> {
    try {
      const state = await connectProfile(client, profileId);
      if (state.status === "connected") await setActiveProfile(client, profileId);
      onConnect(state);
    } catch (err: unknown) {
      const msg = err instanceof Error ? err.message : "Connection failed";
      const errState: ConnectionState = {
        profileId,
        status: "error",
        error: msg,
        isEmbedded:
          connManagerStore.profiles.find((p) => p.id === profileId)?.type === "embedded",
      };
      connManagerStore.states = new Map(connManagerStore.states).set(profileId, errState);
    }
  }

  async function handleDisconnect(profileId: string): Promise<void> {
    try {
      await disconnectProfile(client, profileId);
    } catch (err: unknown) {
      console.error("[ConnectionManager] disconnect error", err);
    }
  }

  async function handleOpen(profile: ConnectionProfile): Promise<void> {
    const state = stateFor(profile.id);
    if (state.status !== "connected") return;
    await setActiveProfile(client, profile.id);
    onConnect(state);
  }

  function confirmDelete(profileId: string): void {
    pendingDeleteId = profileId;
    deleteOpen = true;
  }

  async function handleDeleteConfirm(): Promise<void> {
    if (pendingDeleteId === null) return;
    try {
      await deleteProfile(client, pendingDeleteId);
    } catch (err: unknown) {
      console.error("[ConnectionManager] delete error", err);
    } finally {
      pendingDeleteId = null;
      deleteOpen = false;
    }
  }

  function handleDeleteCancel(): void {
    pendingDeleteId = null;
    deleteOpen = false;
  }
</script>

<ul class="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-3" aria-label="Servers">
  {#each connManagerStore.profiles as profile (profile.id)}
    {@const state = stateFor(profile.id)}
    {@const isConnected = state.status === "connected"}
    {@const isConnecting = state.status === "connecting"}
    <li>
      <!-- svelte-ignore a11y_no_noninteractive_tabindex -->
      <article
        class="flex h-full flex-col gap-3 rounded-md border bg-basalt p-4 transition-colors duration-(--motion-state) {isConnected
          ? 'cursor-pointer border-verdigris hover:bg-bone/5'
          : 'border-pewter'}"
        onclick={() => handleOpen(profile)}
        role={isConnected ? "button" : "article"}
        tabindex={isConnected ? 0 : -1}
        onkeydown={(e) => {
          if (isConnected && (e.key === "Enter" || e.key === " ")) handleOpen(profile);
        }}
        aria-labelledby="profile-{profile.id}-name"
        data-testid="connection-profile"
      >
        <div class="flex items-start justify-between gap-2">
          <div class="flex min-w-0 items-center gap-2">
            {#if profile.type === "embedded"}
              <Database class="size-5 shrink-0 text-verdigris" strokeWidth={2} aria-hidden="true" />
            {:else}
              <Server class="size-5 shrink-0 text-series-3" strokeWidth={2} aria-hidden="true" />
            {/if}
            <h3 id="profile-{profile.id}-name" class="truncate font-semibold text-bone">{profile.name}</h3>
          </div>
          <span class="shrink-0 rounded-sm border border-outline px-1.5 text-xs text-lichen">
            {profile.type === "embedded" ? "Embedded" : "External"}
          </span>
        </div>

        <div class="text-xs text-lichen">
          {#if profile.type === "external" && profile.external}
            <span class="font-mono">{profile.external.address}</span>
            <span class="ml-1">({profile.external.transport})</span>
          {:else if profile.type === "embedded" && profile.embedded}
            <span>{profile.serverMode === "raft" ? "Raft cluster" : "Standalone"}</span>
            {#if profile.embedded.dataDir}
              <span class="ml-1 font-mono">{profile.embedded.dataDir}</span>
            {/if}
          {/if}
        </div>

        <div class="flex min-w-0 items-center gap-2" data-testid="connection-profile-status">
          <StatusDot tone={tones[state.status]} label={labels[state.status]} pulse={isConnecting} />
          {#if state.status === "error" && state.error}
            <span class="truncate text-xs text-wax-fg" title={state.error}>{state.error}</span>
          {/if}
        </div>

        {#if profile.lastUsed}
          <p class="flex items-center gap-1 text-xs text-lichen">
            <Clock class="size-3" aria-hidden="true" />
            Last used {formatDate(profile.lastUsed)}
          </p>
        {/if}

        <div class="mt-auto flex justify-end gap-2">
          {#if isConnected}
            <Button
              variant="ghost"
              size="sm"
              icon={Unplug}
              title="Disconnect"
              onclick={(e) => {
                e.stopPropagation();
                handleDisconnect(profile.id);
              }}
            >
              Disconnect
            </Button>
          {:else}
            <Button
              variant="primary"
              size="sm"
              icon={PlugZap}
              busy={isConnecting}
              title="Connect"
              onclick={(e) => {
                e.stopPropagation();
                handleConnect(profile.id);
              }}
            >
              Connect
            </Button>
          {/if}
          {#if !profile.builtin}
            <IconButton
              icon={Trash2}
              label="Delete profile"
              variant="danger"
              size="sm"
              onclick={(e) => {
                e.stopPropagation();
                confirmDelete(profile.id);
              }}
            />
          {/if}
        </div>
      </article>
    </li>
  {/each}
</ul>

<ConfirmDialog
  bind:open={deleteOpen}
  title="Delete connection"
  message="Delete {pendingProfile?.name ?? 'this connection'}? This cannot be undone."
  confirmLabel="Delete"
  onconfirm={handleDeleteConfirm}
  oncancel={handleDeleteCancel}
  data-testid="delete-connection-dialog"
/>
