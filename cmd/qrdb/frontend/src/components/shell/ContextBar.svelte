<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  The context bar (docs/gui/design.md, Shell): the rail toggle, the
  ScopeSwitcher breadcrumb, the run mode, the command palette, the theme and
  the signet. The signet shows the seal state of the active server; clicking
  it opens the seal sheet.
-->
<script lang="ts">
  import { Menu as MenuIcon, Moon, Search, Sun } from "@lucide/svelte";
  import logo from "../../assets/logo.svg";
  import StatusBadge from "../StatusBadge.svelte";
  import Signet from "../ui/Signet.svelte";
  import type { SealMark } from "../ui/types.ts";
  import ScopeSwitcher from "./ScopeSwitcher.svelte";
  import { sealStore } from "../../stores/seal.svelte.ts";
  import { themeStore, toggleTheme } from "../../stores/theme.svelte.ts";
  import { connManagerStore } from "../../stores/connection-manager.svelte.ts";

  let {
    connected,
    sealKnown,
    narrow,
    drawerOpen,
    transport,
    ontogglerail,
    onswitchserver,
    onopenpalette,
    onopenseal,
  }: {
    connected: boolean;
    /** Whether the seal status of the active server has been read. */
    sealKnown: boolean;
    narrow: boolean;
    drawerOpen: boolean;
    /** The transport and version line, shown as the mode's tooltip. */
    transport: string;
    ontogglerail: () => void;
    onswitchserver: (profileId: string) => void;
    onopenpalette: () => void;
    onopenseal: () => void;
  } = $props();

  const encrypted = $derived(sealStore.strategy === "passphrase" || sealStore.strategy === "shamir");

  const mark = $derived.by((): SealMark => {
    if (!sealKnown) return { state: "unknown" };
    if (!sealStore.sealed) return { state: "unsealed" };
    if (sealStore.strategy === "shamir" && sealStore.sharesProvided > 0) {
      return {
        state: "ceremony",
        received: sealStore.sharesProvided,
        threshold: sealStore.sharesRequired,
      };
    }
    return { state: "sealed" };
  });

  /** The seal state in a word beside the signet (the signet's name says it in full). */
  const sealWord = $derived.by((): string => {
    switch (mark.state) {
      case "unsealed":
        return "Unsealed";
      case "sealed":
        return "Sealed";
      case "ceremony":
        return `Unsealing ${mark.received} of ${mark.threshold}`;
      default:
        return "";
    }
  });

  const mode = $derived.by((): string => {
    const p = connManagerStore.profiles.find((x) => x.id === connManagerStore.activeProfileId);
    if (p === undefined) return "";
    return p.serverMode === "raft" ? "Raft" : "Standalone";
  });

  const isMac = typeof navigator !== "undefined" && /Mac|iPhone|iPad/.test(navigator.platform);
</script>

<header class="z-20 border-b border-pewter bg-felt">
  <div class="flex h-12 items-center gap-3 px-3">
    <button
      type="button"
      class="grid size-8 place-items-center rounded-sm text-lichen hover:bg-bone/5 hover:text-bone"
      onclick={ontogglerail}
      aria-label="Toggle sidebar"
      aria-controls="rail"
      aria-expanded={narrow ? drawerOpen : undefined}
    >
      <MenuIcon class="size-5" aria-hidden="true" />
    </button>
    <img src={logo} alt="QRDB" class="h-6" />
    <StatusBadge
      label={connected ? "Connected" : "Disconnected"}
      variant={connected ? "success" : "error"}
      pulse={!connected}
    />

    <div class="flex min-w-0 flex-1 items-center">
      <ScopeSwitcher {onswitchserver} />
    </div>

    {#if mode !== ""}
      <span class="hidden text-xs text-lichen sm:inline" title={transport || undefined} data-testid="context-mode">{mode}</span>
    {/if}

    <button
      type="button"
      class="flex h-8 items-center gap-2 rounded-sm border border-outline px-2 text-sm text-lichen hover:text-bone"
      onclick={onopenpalette}
      aria-label="Open command palette"
      aria-keyshortcuts={isMac ? "Meta+K" : "Control+K"}
      data-testid="open-command-palette"
    >
      <Search class="size-4" aria-hidden="true" />
      <kbd class="hidden font-mono text-xs md:inline">{isMac ? "⌘K" : "Ctrl K"}</kbd>
    </button>

    <button
      type="button"
      class="grid size-8 place-items-center rounded-sm text-lichen hover:bg-bone/5 hover:text-bone"
      onclick={() => toggleTheme()}
      aria-label="Toggle theme"
    >
      {#if themeStore.theme === "dark"}
        <Sun class="size-5" aria-hidden="true" />
      {:else}
        <Moon class="size-5" aria-hidden="true" />
      {/if}
    </button>

    <span class="flex items-center gap-2 text-xs text-lichen" data-testid="context-seal">
      {#if sealKnown && !encrypted}
        <span>Not encrypted</span>
      {:else}
        <span class="hidden md:inline" aria-hidden="true">{sealWord}</span>
        <Signet {mark} scope="node" onclick={onopenseal} data-testid="context-signet" />
      {/if}
    </span>
  </div>
</header>
