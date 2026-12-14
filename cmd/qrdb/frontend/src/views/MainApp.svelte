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
-->

<!--
  MainApp is the top-level application shell rendered after the server is
  reachable and unsealed. It owns the three-part layout (header, sidebar,
  content) and coordinates SDK interactions — connection lifecycle, database
  loading, and metadata polling — delegating all presentation to purpose-built
  child components.

  Navigation state lives in navStore. This component only reacts to that store
  and performs the data-loading side-effects that keep it accurate.
-->
<script lang="ts">
  import { onMount, untrack } from "svelte";
  import type { Client, SealStatus, DatabaseInfo } from "@qrdb/sdk";
  import { isDesktop } from "@qrdb/sdk";
  import { showToast } from "../stores/toast.svelte.ts";
  import { clearDatabases, databaseStore, setDatabases, setLoading } from "../stores/database.svelte.ts";
  import { dbWizardStore, resetDatabaseWizard } from "../stores/database-wizard.svelte.ts";
  import { resetSealStatus, sealStore, updateSealStatus } from "../stores/seal.svelte.ts";
  import { withRetry } from "../lib/retry.ts";
  import {
    navStore,
    toggleSidebar,
    navigateToNone,
    navigateToAdmin,
    navigateToDatabase,
    cancelCreateDatabase,
    navigateToCreateDatabase,
    expandServer,
    collapseServer,
  } from "../stores/navigation.svelte.ts";
  import type { AdminView } from "../stores/navigation.svelte.ts";
  import { closeSheet, initialRoute, applyRoute, openSheet, routerStore, startRouter } from "../lib/router/index.ts";
  import Rail from "../components/shell/Rail.svelte";
  import ContextBar from "../components/shell/ContextBar.svelte";
  import SealSheet from "../components/shell/SealSheet.svelte";
  import CommandPalette from "../components/shell/CommandPalette.svelte";
  import { railGroups, type Command } from "../components/shell/nav.ts";
  import {
    connManagerStore,
    loadProfiles,
    connectProfile,
    disconnectProfile,
    setActiveProfile,
    isMultiNodeServer,
    adminViewAllowed,
  } from "../stores/connection-manager.svelte.ts";
  import type { ConnectionState } from "../stores/connection-manager.svelte.ts";

  import { Database, Moon, Plus, Server, Sun } from "@lucide/svelte";
  import { toggleTheme } from "../stores/theme.svelte.ts";

  // Layout components
  import EmptyState from "../components/EmptyState.svelte";
  import ConnectionManager from "../components/ConnectionManager.svelte";

  // Database workspace
  import DatabaseWorkspace from "./user/DatabaseWorkspace.svelte";
  import DatabaseWizard from "../components/wizard/database/DatabaseWizard.svelte";

  // Admin views
  import HomePage from "./home/HomePage.svelte";
  import MetricsPage from "./ops/MetricsPage.svelte";
  import EmbeddingsPage from "./ops/EmbeddingsPage.svelte";
  import Cluster from "./cluster/ClusterPage.svelte";
  import Topology from "./cluster/TopologyPage.svelte";
  import SealManager from "./admin/SealManager.svelte";
  import UserManager from "./admin/UserManager.svelte";
  import RoleManager from "./admin/RoleManager.svelte";
  import GroupsPage from "./admin/GroupsPage.svelte";
  import PolicyManager from "./admin/PolicyManager.svelte";
  import MyPermissions from "./user/MyPermissions.svelte";
  import AuthFactorsPage from "./admin/AuthFactorsPage.svelte";
  import VolumePoolManager from "./admin/VolumePoolManager.svelte";
  import CertManager from "./admin/CertManager.svelte";
  import AuthorizeInspector from "./admin/AuthorizeInspector.svelte";
  import AuditLog from "./ops/AuditPage.svelte";
  import DatabaseManager from "./admin/DatabaseManager.svelte";
  import BackupManager from "./ops/BackupsPage.svelte";
  import RebalancePanel from "./cluster/RebalancePage.svelte";
  import CredentialManager from "./admin/CredentialManager.svelte";
  import TenantKeysPage from "./keys/TenantKeysPage.svelte";
  import Settings from "./ops/SettingsPage.svelte";
  import DaemonPanel from "../components/admin/DaemonPanel.svelte";
  import TenantManager from "./admin/TenantManager.svelte";

  // ---------------------------------------------------------------------------
  // Props
  // ---------------------------------------------------------------------------

  let { client }: { client: Client } = $props();

  // ---------------------------------------------------------------------------
  // State
  // ---------------------------------------------------------------------------

  let sealStatus: SealStatus | null = $state(null);
  let transportInfo: string = $state("");

  /**
   * Single source of truth for connection status.
   * Reads from the connection manager's per-profile state so the header and
   * Settings view always agree, regardless of how the connection was made.
   */
  const connected = $derived(
    connManagerStore.states.get(connManagerStore.activeProfileId)?.status === 'connected',
  );

  /**
   * Whether the server workspace (admin and database views) may be mounted.
   * In web mode one REST client serves every profile: a switch marks the
   * old profile disconnected and the new one connecting before the client
   * leaves the old server, and the client already sends requests to the new
   * server once its /health answers, while its /status is still in flight.
   * The old profile's views (a credential's detail and its Delete button,
   * say) must not stay usable in that window, so the workspace unmounts
   * while the active profile is switching or disconnected; the {#key} below
   * remounts it from scratch for the next active profile, so no read the
   * old view started can land in the new one. Sealed, needs-init and error
   * states keep the workspace (the Seal Manager unseals a sealed server).
   * The workspace also stays unmounted until both the database list and the
   * navigation context belong to the active profile: right after a switch
   * the store still holds the previous server's list and the nav context
   * still names its view, and a database view mounted from them would show
   * the old server's settings and submit them to the new server's
   * same-named database. A sealed server cannot list databases; connecting
   * to one activates it with an empty list owned by it and opens its Seal
   * Manager, so the Seal Manager mounts for a sealed active profile.
   * The desktop app routes each profile through the Go connection manager
   * and is not affected.
   */
  const workspaceLive = $derived.by((): boolean => {
    if (isDesktop()) return true;
    const activeId = connManagerStore.activeProfileId;
    const status = connManagerStore.states.get(activeId)?.status;
    if (status === 'connecting' || status === 'disconnected') return false;
    const ctx = navStore.context;
    if (ctx.type !== 'none' && ctx.profileId !== activeId) return false;
    return databaseStore.profileId === activeId;
  });

  /** The profile a database list request is in flight for ('' when none). */
  let listLoadFor = '';

  /**
   * Web mode, on every change of the active profile (whichever view made
   * it): a list loaded for another profile is cleared, a nav context naming
   * another profile is replaced with the active profile's dashboard, and
   * the active profile's own list is loaded (a sealed server cannot list,
   * so it owns an empty one). Until then workspaceLive keeps the workspace
   * unmounted.
   */
  $effect(() => {
    if (isDesktop()) return;
    const activeId = connManagerStore.activeProfileId;
    if (databaseStore.profileId !== '' && databaseStore.profileId !== activeId) {
      clearDatabases();
    }
    if (activeId === '') return;
    const ctx = navStore.context;
    if (ctx.type !== 'none' && ctx.profileId !== activeId) {
      navigateToAdmin(activeId, 'dashboard');
    }
    const status = connManagerStore.states.get(activeId)?.status;
    if (status === undefined || status === 'connecting' || status === 'disconnected') return;
    if (databaseStore.profileId === activeId || listLoadFor === activeId) return;
    if (status === 'sealed') {
      setDatabases([], activeId);
      return;
    }
    untrack(() => void loadDatabases());
  });

  /**
   * Whether the Daemon panel is available for the active profile. Only
   * external profiles have a separate qrdbd OS process to start/stop;
   * embedded ("Local Server") profiles run in-process.
   */
  const daemonAvailable = $derived(
    isDesktop() &&
      connManagerStore.profiles.find(
        (p) => p.id === connManagerStore.activeProfileId,
      )?.type === 'external',
  );
  let showAddServerModal: boolean = $state(false);

  /**
   * Per-server database lists keyed by profile ID.
   * The active server's databases are in databaseStore; others live here so
   * expanding a second server shows its databases without clobbering the
   * active server's list.
   */
  let perServerDatabases: Map<string, readonly DatabaseInfo[]> = $state(new Map());

  // ---------------------------------------------------------------------------
  // Shell: rail drawer, command palette and the seal sheet
  // ---------------------------------------------------------------------------

  /** Below 900px the rail is a drawer over the page. */
  const narrowQuery = typeof window !== 'undefined' ? window.matchMedia('(max-width: 899.98px)') : null;
  let narrow = $state(narrowQuery?.matches ?? false);
  let drawerOpen = $state(false);
  let paletteOpen = $state(false);

  $effect(() => {
    if (narrowQuery === null) return;
    const onchange = (e: MediaQueryListEvent): void => {
      narrow = e.matches;
      if (!e.matches) drawerOpen = false;
    };
    narrowQuery.addEventListener('change', onchange);
    return () => narrowQuery.removeEventListener('change', onchange);
  });

  function toggleRail(): void {
    if (narrow) drawerOpen = !drawerOpen;
    else toggleSidebar();
  }

  const activeProfile = $derived(
    connManagerStore.profiles.find((p) => p.id === connManagerStore.activeProfileId),
  );

  /** The seal sheet is open while the route names it (?sheet=seal). */
  const sealSheetOpen = $derived(routerStore.sheet === 'seal');

  function goAdmin(view: AdminView): void {
    const id = connManagerStore.activeProfileId;
    if (id !== '') navigateToAdmin(id, view);
  }

  /** Switches the active server from the scope switcher. */
  function switchServer(profileId: string): void {
    const status = connManagerStore.states.get(profileId)?.status;
    void (async () => {
      if (status === 'connected') {
        await handleActivate(profileId);
        navigateToAdmin(profileId, 'dashboard');
        expandServer(profileId);
      } else {
        await handleConnect(profileId);
      }
    })();
  }

  /** Every page, database and shell command the palette offers. */
  const commands = $derived.by((): Command[] => {
    const out: Command[] = [];
    const p = activeProfile;
    if (p !== undefined && connected) {
      for (const g of railGroups(p.id, p.serverMode ?? 'standalone', p.type)) {
        for (const item of g.items) {
          if (item.view === 'daemon' && !daemonAvailable) continue;
          out.push({
            id: `page:${item.view}`,
            label: item.label,
            group: g.title,
            icon: item.icon,
            run: () => goAdmin(item.view),
          });
        }
      }
      for (const db of databaseStore.databases) {
        out.push({
          id: `db:${db.name}`,
          label: db.name,
          group: 'Data',
          icon: Database,
          run: () => navigateToDatabase(p.id, db.name),
        });
      }
      out.push({
        id: 'cmd:new-database',
        label: 'New Database',
        group: 'Databases',
        icon: Plus,
        run: () => navigateToCreateDatabase(p.id),
      });
    }
    out.push(
      { id: 'cmd:add-server', label: 'Add server', group: 'Servers', icon: Server, run: () => (showAddServerModal = true) },
      {
        id: 'cmd:theme',
        label: 'Toggle theme',
        group: 'Appearance',
        icon: document.documentElement.dataset['theme'] === 'light' ? Moon : Sun,
        run: () => toggleTheme(),
      },
    );
    if (sealStatus !== null && sealStore.known && (sealStore.strategy === 'passphrase' || sealStore.strategy === 'shamir')) {
      out.push({ id: 'cmd:seal', label: 'Seal status', group: 'Keys and seal', run: () => openSheet('seal') });
    }
    return out;
  });

  // ---------------------------------------------------------------------------
  // Current database for the workspace
  // ---------------------------------------------------------------------------

  const currentDatabase = $derived.by((): DatabaseInfo | null => {
    const ctx = navStore.context;
    if (ctx.type !== 'database') return null;
    return databaseStore.databases.find((d) => d.name === ctx.dbName) ?? null;
  });

  // ---------------------------------------------------------------------------
  // Connection lifecycle handlers (called by Sidebar)
  // ---------------------------------------------------------------------------

  async function handleConnect(profileId: string): Promise<void> {
    try {
      const state = await connectProfile(client, profileId);
      if (state.status === 'connected') {
        await setActiveProfile(client, profileId);
        await loadDatabases();
        await loadMetadata();
        expandServer(profileId);
        navigateToAdmin(profileId, 'dashboard');
      } else if (state.status === 'sealed') {
        // Web mode: the switch left the previous profile disconnected, so
        // activate the sealed server to keep its Seal Manager reachable. It
        // cannot list databases: its list is empty and owned by it.
        if (!isDesktop()) await setActiveProfile(client, profileId);
        if (!isDesktop() && connManagerStore.activeProfileId === profileId) {
          setDatabases([], profileId);
          expandServer(profileId);
          navigateToAdmin(profileId, 'seal-manager');
          await loadMetadata();
        }
        showToast('warning', 'Server is sealed. Use Seal Manager to unseal.');
      } else if (state.status === 'needs-init') {
        showToast('warning', 'Server needs initialization. Use the CLI: qrdb barrier init');
      } else if (state.status === 'error') {
        showToast('error', state.error ?? 'Connection failed');
      }
    } catch (err: unknown) {
      showToast('error', err instanceof Error ? err.message : 'Connection failed');
    }
  }

  async function handleDisconnect(profileId: string): Promise<void> {
    try {
      await disconnectProfile(client, profileId);
      collapseServer(profileId);
      // If this was the active server, clear nav to none.
      if (profileId === connManagerStore.activeProfileId) {
        navigateToNone();
      }
    } catch (err: unknown) {
      showToast('error', err instanceof Error ? err.message : 'Disconnect failed');
    }
  }

  async function handleActivate(profileId: string): Promise<void> {
    await setActiveProfile(client, profileId);
    await loadDatabases();
    await loadMetadata();
  }

  // ---------------------------------------------------------------------------
  // Add-server modal
  // ---------------------------------------------------------------------------

  async function handleAddServerComplete(state: ConnectionState): Promise<void> {
    showAddServerModal = false;
    await loadProfiles(client);
    if (state.status === 'connected') {
      await loadDatabases();
      await loadMetadata();
      expandServer(state.profileId);
      navigateToAdmin(state.profileId, 'dashboard');
    }
  }

  // ---------------------------------------------------------------------------
  // Create-database wizard lifecycle
  // ---------------------------------------------------------------------------

  /**
   * Initialises the wizard store whenever the nav context transitions to
   * create-database. DatabaseList calls navigateToCreateDatabase directly
   * (pure nav), and this effect handles the wizard setup side-effect.
   */
  $effect(() => {
    const ctx = navStore.context;
    if (ctx.type !== 'create-database') return;
    const profileId = ctx.profileId;
    resetDatabaseWizard();
    const profile = connManagerStore.profiles.find((p) => p.id === profileId);
    if (profile?.type === 'external' || !isDesktop()) {
      dbWizardStore.mode = 'remote';
      dbWizardStore.raftConfig = null;
    } else {
      dbWizardStore.mode = 'embedded';
    }
    dbWizardStore.serverMode = isMultiNodeServer() ? 'raft' : 'standalone';
  });

  function handleWizardComplete(): void {
    const createdName = dbWizardStore.name;
    void loadDatabases().then(() => {
      const profileId = connManagerStore.activeProfileId;
      if (createdName) {
        const created = databaseStore.databases.find((db) => db.name === createdName);
        if (created) {
          navigateToDatabase(profileId, created.name);
          return;
        }
      }
      cancelCreateDatabase();
    });
  }

  function handleWizardCancel(): void {
    cancelCreateDatabase();
  }

  // ---------------------------------------------------------------------------
  // Data loading
  // ---------------------------------------------------------------------------

  async function loadDatabases(): Promise<void> {
    // The list belongs to the profile active when the request starts. In
    // web mode a response that lands after a switch is the previous
    // server's and is dropped.
    const profileId = connManagerStore.activeProfileId;
    const stale = (): boolean => !isDesktop() && connManagerStore.activeProfileId !== profileId;
    listLoadFor = profileId;
    setLoading(true);
    try {
      const list = await withRetry(() => client.database.list());
      if (stale()) return;
      const databases = list as DatabaseInfo[];
      setDatabases(databases, profileId);
      if (profileId !== '') {
        perServerDatabases = new Map(perServerDatabases).set(profileId, databases);
      }
    } catch (err: unknown) {
      if (stale()) return;
      setDatabases([], profileId);
      if (connected) {
        showToast('error', err instanceof Error ? err.message : 'Failed to load databases');
      }
    } finally {
      if (listLoadFor === profileId) listLoadFor = '';
      setLoading(false);
    }
  }

  async function loadMetadata(): Promise<void> {
    try {
      const seal = await withRetry(() => client.seal.status());
      sealStatus = seal;
      // Publish to the shared seal store so the footer badge stays consistent
      // with the Seal Manager, which polls and mutates the same store after
      // seal/unseal actions. Without this the badge would reflect only the
      // mount-time snapshot and go stale after a seal/unseal.
      updateSealStatus(seal);
      const version = client.connection.getVersion();
      transportInfo = Object.entries(version)
        .map(([k, v]) => `${k}: ${v}`)
        .join(' | ');
    } catch {
      // A refused (403) or failed status read leaves the seal state unknown:
      // never the previous profile's snapshot (#2331).
      sealStatus = null;
      resetSealStatus();
      transportInfo = 'disconnected';
    }
  }

  // ---------------------------------------------------------------------------
  // Lifecycle
  // ---------------------------------------------------------------------------

  onMount(() => {
    void loadMetadata();
    // In web mode the active-profile effect may have started the load.
    if (isDesktop() || listLoadFor === '') void loadDatabases();

    // Profiles were loaded by App.svelte before rendering MainApp. React to
    // the already-populated store to set the initial navigation state.
    // Both desktop and web modes share the same profile-driven flow.
    // A deep link (#/keys/seal, #/db/orders/sql) opens its page; a bare
    // URL opens the dashboard.
    const activeId = connManagerStore.activeProfileId;
    if (activeId !== '') {
      expandServer(activeId);
      const route = initialRoute();
      if (route !== null) applyRoute(route, activeId);
      else navigateToAdmin(activeId, 'dashboard');
    } else if (connManagerStore.profiles.length === 0) {
      // First launch with no profiles: auto-open the Add Server modal.
      showAddServerModal = true;
    }

    return startRouter({
      profileId: () => connManagerStore.activeProfileId,
      tenantOf: (db) => databaseStore.databases.find((d) => d.name === db)?.tenantId ?? '',
    });
  });
</script>

<div class="flex h-screen flex-col overflow-hidden">

  <!-- The context bar: scope switcher, mode, palette, theme and the signet. -->
  <ContextBar
    {connected}
    sealKnown={sealStatus !== null && sealStore.known}
    {narrow}
    {drawerOpen}
    transport={transportInfo}
    ontogglerail={toggleRail}
    onswitchserver={switchServer}
    onopenpalette={() => (paletteOpen = true)}
    onopenseal={() => openSheet('seal')}
  />

  <div class="flex flex-1 overflow-hidden">

    <Rail
      {perServerDatabases}
      onconnect={handleConnect}
      ondisconnect={handleDisconnect}
      onactivate={handleActivate}
      onaddserver={() => (showAddServerModal = true)}
      bind:drawerOpen
      {narrow}
    />

    <!-- Content area: overflow-y-auto allows long views (e.g. wizard) to scroll. -->
    <main class="content-bg flex-1 overflow-y-auto">

      <!-- Keyed on the active profile: a switch remounts every view, so
           state and in-flight reads of the previous server's views die
           with them. -->
      {#key connManagerStore.activeProfileId}
      {#if connManagerStore.profiles.length === 0 && !connManagerStore.loading}
        <!-- ── First-run: no servers configured ─────────────────────── -->
        <div class="flex h-full items-center justify-center">
          <EmptyState
            icon={Server}
            title="Welcome to QRDB"
            description="Add a server to get started. Run an embedded database locally or connect to an external qrdbd instance."
            actionLabel="Add Server"
            onaction={() => (showAddServerModal = true)}
          />
        </div>

      {:else if !workspaceLive}
        <!-- ── Switching servers: the previous server's views are gone ── -->
        <div class="flex h-full items-center justify-center" data-testid="workspace-not-connected">
          <EmptyState
            icon={Server}
            title="Not Connected"
            description="The active server is connecting or disconnected. Its views open once it answers."
          />
        </div>

      {:else if navStore.context.type === 'create-database'}
        <!-- ── New database wizard ───────────────────────────────────── -->
        <div class="mx-auto max-w-3xl p-6">
          <DatabaseWizard
            {client}
            onComplete={handleWizardComplete}
            onCancel={handleWizardCancel}
          />
        </div>

      {:else if navStore.context.type === 'database'}
        <!-- ── Database workspace (secondary rail + tool view) ───────── -->
        {#if currentDatabase !== null}
          <DatabaseWorkspace {client} database={currentDatabase} />
        {:else}
          <!-- Database no longer exists or list not yet loaded -->
          <div class="flex h-full items-center justify-center">
            <EmptyState
              icon={Database}
              title="Database Not Found"
              description="The selected database could not be found. It may have been deleted."
            />
          </div>
        {/if}

      {:else if navStore.context.type === 'server-admin'}
        <!-- ── Server admin views ────────────────────────────────────── -->
        <div class="w-full p-6">
          {#if navStore.context.view === 'dashboard'}
            <HomePage {client} />
          {:else if navStore.context.view === 'metrics'}
            <MetricsPage {client} />
          {:else if navStore.context.view === 'embeddings'}
            <EmbeddingsPage {client} />
          {:else if navStore.context.view === 'cluster'}
            <Cluster {client} />
          {:else if navStore.context.view === 'topology'}
            <Topology {client} />
          {:else if navStore.context.view === 'seal-manager'}
            <SealManager {client} />
          {:else if navStore.context.view === 'tenants'}
            <TenantManager {client} />
          {:else if navStore.context.view === 'users'}
            <UserManager {client} />
          {:else if navStore.context.view === 'roles'}
            <RoleManager {client} />
          {:else if navStore.context.view === 'groups'}
            <GroupsPage {client} />
          {:else if navStore.context.view === 'policies'}
            <PolicyManager {client} />
          {:else if navStore.context.view === 'auth-factors'}
            <AuthFactorsPage {client} />
          {:else if navStore.context.view === 'my-permissions'}
            <MyPermissions {client} />
          {:else if navStore.context.view === 'volume-pools'}
            <VolumePoolManager {client} />
          {:else if navStore.context.view === 'certificates'}
            <CertManager {client} />
          {:else if navStore.context.view === 'authorize'}
            <AuthorizeInspector {client} />
          {:else if navStore.context.view === 'databases'}
            <DatabaseManager {client} />
          {:else if navStore.context.view === 'backups'}
            <BackupManager {client} />
          {:else if navStore.context.view === 'rebalance'}
            <RebalancePanel {client} />
          {:else if navStore.context.view === 'credentials'}
            <CredentialManager {client} />
          {:else if navStore.context.view === 'tenant-keys'}
            <TenantKeysPage {client} />
          {:else if navStore.context.view === 'audit-log'}
            <AuditLog {client} />
          {:else if navStore.context.view === 'daemon' && daemonAvailable}
            <DaemonPanel {client} />
          {:else if navStore.context.view === 'settings'}
            <Settings {client} />
          {/if}
        </div>

      {:else}
        <!-- ── No context (none): select or add a server ────────────── -->
        <div class="flex h-full items-center justify-center">
          <EmptyState
            icon={Server}
            title="No Server Selected"
            description="Select a connected server from the sidebar, or add a new one."
            actionLabel="Add Server"
            onaction={() => (showAddServerModal = true)}
          />
        </div>
      {/if}
      {/key}

    </main>
  </div>


</div>

<!-- ======================================================================
     ADD SERVER MODAL
     ====================================================================== -->
{#if showAddServerModal}
  <div class="modal modal-open z-50">
    <div class="modal-box max-w-3xl max-h-[90vh] overflow-y-auto">
      <button
        class="btn btn-sm btn-circle btn-ghost absolute right-2 top-2"
        onclick={() => (showAddServerModal = false)}
        aria-label="Close"
      >
        ✕
      </button>
      <ConnectionManager {client} onConnect={handleAddServerComplete} />
    </div>
    <button
      type="button"
      class="modal-backdrop"
      aria-label="Close modal"
      onclick={() => (showAddServerModal = false)}
    ></button>
  </div>
{/if}

<SealSheet
  open={sealSheetOpen}
  canManage={activeProfile !== undefined && adminViewAllowed(activeProfile.id, 'seal-manager')}
  onclose={closeSheet}
  onmanage={() => {
    closeSheet();
    goAdmin('seal-manager');
  }}
/>

<CommandPalette bind:open={paletteOpen} {commands} />
