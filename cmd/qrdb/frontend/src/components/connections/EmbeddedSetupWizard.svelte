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

  EmbeddedSetupWizard: the connection manager's "Create embedded server"
  section. Name, mode, discovery, barrier, holders and admin credential,
  then it starts the server, initializes the barrier and shows the result.
-->
<script lang="ts">
  import type { Client, CeremonyHolderCertificate, CeremonyInitializeRequest, CeremonyOfficerRequest } from "@qrdb/sdk";
  import {
    CheckCircle2,
    AlertCircle,
    ChevronRight,
    Copy,
    Download,
  } from "@lucide/svelte";
  import {
    connManagerStore,
    connectProfile,
    disconnectProfile,
    setActiveProfile,
  } from "$stores/connection-manager.svelte.ts";
  import type {
    ConnectionProfile,
    ConnectionState,
    EmbeddedConfig,
  } from "$stores/connection-manager.svelte.ts";
  import StepIndicator from "../wizard/StepIndicator.svelte";
  import CeremonyOfficerForms from "../wizard/CeremonyOfficerForms.svelte";
  import StepAdminCredential from "../wizard/setup/StepAdminCredential.svelte";
  import type { AdminCredentialMode } from "../wizard/setup/StepAdminCredential.svelte";

  let {
    client,
    onConnect,
    onclose,
  }: {
    client: Client;
    onConnect: (state: ConnectionState) => void;
    /** Leaves the wizard (Cancel, or after the result is acknowledged). */
    onclose: () => void;
  } = $props();

  // ---------------------------------------------------------------------------
  // Embedded wizard step types and state
  // ---------------------------------------------------------------------------

  type EmbeddedWizardStep =
    | "name"
    | "mode"
    | "discovery"
    | "barrier"
    | "officers"
    | "admin"
    | "summary"
    | "applying";

  const embeddedWizardSteps: readonly EmbeddedWizardStep[] = [
    "name",
    "mode",
    "discovery",
    "barrier",
    "officers",
    "admin",
    "summary",
    "applying",
  ] as const;

  /** Step labels shown in the step indicator (discovery and officers are conditional). */
  const stepLabels: readonly string[] = [
    "Name",
    "Mode",
    "Discovery",
    "Barrier",
    "Officers",
    "Admin",
    "Summary",
    "Applying",
  ] as const;

  let embeddedStep: EmbeddedWizardStep = $state("name");

  /** Index of the current step in the full label array (always show all steps). */
  let embeddedStepIndex = $derived(embeddedWizardSteps.indexOf(embeddedStep));

  // Name + data dir step
  let embeddedName: string = $state("Local Server");
  let embeddedDataDir: string = $state("");

  // Server mode step
  let embeddedServerMode: "standalone" | "raft" = $state("standalone");

  // Discovery step (raft only)
  let embeddedDiscovery: "multicast" | "dns" | "static" = $state("multicast");
  let embeddedMulticastSecret: string = $state("");
  let embeddedDnsDomain: string = $state("");
  let embeddedStaticPeers: string = $state(""); // newline-separated

  // Barrier step
  let embeddedBarrierMode: "none" | "passphrase" | "shamir" = $state("passphrase");
  let embeddedPassphrase: string = $state("");
  let embeddedPassphraseConfirm: string = $state("");
  let embeddedShamirThreshold: number = $state(3);
  let embeddedShamirShares: number = $state(5);

  // Officers step (shamir only): every holder is collected locally here,
  // not registered individually -- a ceremony-backed system barrier
  // refuses BarrierInitializeShamir outright (`qrdb init`/
  // ceremony.initialize is the ONLY way to establish its custody), so
  // there is no server to register a holder against before that one call.
  let embeddedOfficers: CeremonyOfficerRequest[] = $state([]);
  let allOfficersFilled = $derived(embeddedOfficers.length === embeddedShamirShares && embeddedShamirShares > 0);

  // Admin credential step: the same ceremony.initialize call that brings
  // up the barrier also issues the bootstrap admin's certificate, so this
  // wizard resolves it exactly like ServerInitWizard does.
  let embeddedAdminMode: AdminCredentialMode = $state("csr");
  let embeddedAdminCsrPem: string = $state("");
  let embeddedAdminCertPem: string = $state("");
  let embeddedAdminCertPoolPem: string = $state("");

  // Applying phase state
  interface ApplyPhase {
    readonly label: string;
    status: "pending" | "active" | "done" | "error";
  }

  let applyPhases: ApplyPhase[] = $state([]);
  let applyProgress: number = $state(0);
  let applyError: string = $state("");
  let applyCurrentLabel = $derived(
    applyPhases.find((p) => p.status === "active")?.label ??
      (applyError ? "Setup failed" : "Preparing..."),
  );

  /**
   * The profile and connection state applying finished with, held until
   * handleApplyAck's "Continue to Server" click. The template checks it
   * directly to show the result panel, so it must be reactive.
   */
  let pendingConnectState: { profileId: string; connState: ConnectionState } | null = $state(null);

  // ceremony.initialize's result, shown after applying. Share-free: each
  // holder claims its own sealed envelope; no share and no admin key ever
  // appears here (the admin-generate path's key is saved to a local file
  // by the Go binding, never through this page -- see
  // CeremonyBinding.Initialize/saveAdminKeyLocally).
  let shamirShareCount: number = $state(0);
  let issuedAdminCertPem: string = $state("");
  let adminKeyPath: string = $state("");
  let adminCredentialSource: string = $state("");
  let issuedHolders: readonly CeremonyHolderCertificate[] = $state([]);

  // Barrier validation
  let barrierValid = $derived.by(() => {
    if (embeddedBarrierMode === "passphrase") {
      return (
        embeddedPassphrase.length > 0 &&
        embeddedPassphrase === embeddedPassphraseConfirm
      );
    }
    if (embeddedBarrierMode === "shamir") {
      return (
        embeddedShamirThreshold > 0 &&
        embeddedShamirShares > 0 &&
        embeddedShamirThreshold <= embeddedShamirShares
      );
    }
    return true;
  });

  let barrierValidationError = $derived.by(() => {
    if (embeddedBarrierMode === "passphrase") {
      if (embeddedPassphrase.length === 0) return "Passphrase is required.";
      if (embeddedPassphrase !== embeddedPassphraseConfirm)
        return "Passphrases do not match.";
    }
    if (embeddedBarrierMode === "shamir") {
      if (embeddedShamirThreshold <= 0 || embeddedShamirShares <= 0)
        return "Both values must be greater than zero.";
      if (embeddedShamirThreshold > embeddedShamirShares)
        return "Shares required cannot exceed total shares.";
    }
    return null;
  });

  /** Parsed static peers array from the textarea input. */
  function parsedStaticPeers(): string[] {
    return embeddedStaticPeers
      .split("\n")
      .map((s) => s.trim())
      .filter((s) => s.length > 0);
  }

  function resetEmbeddedWizard(): void {
    embeddedStep = "name";
    embeddedName = "Local Server";
    embeddedDataDir = "";
    embeddedServerMode = "standalone";
    embeddedDiscovery = "multicast";
    embeddedMulticastSecret = "";
    embeddedDnsDomain = "";
    embeddedStaticPeers = "";
    embeddedBarrierMode = "passphrase";
    embeddedPassphrase = "";
    embeddedPassphraseConfirm = "";
    embeddedShamirThreshold = 3;
    embeddedShamirShares = 5;
    embeddedOfficers = [];
    embeddedAdminMode = "csr";
    embeddedAdminCsrPem = "";
    embeddedAdminCertPem = "";
    embeddedAdminCertPoolPem = "";
    applyPhases = [];
    applyProgress = 0;
    applyError = "";
    shamirShareCount = 0;
    issuedAdminCertPem = "";
    adminKeyPath = "";
    adminCredentialSource = "";
    issuedHolders = [];
  }

  function wizardBack(): void {
    const steps = embeddedWizardSteps;
    const idx = steps.indexOf(embeddedStep);
    if (idx <= 0) return;

    // When going back from "barrier", skip "discovery" if standalone.
    if (embeddedStep === "barrier" && embeddedServerMode === "standalone") {
      embeddedStep = "mode";
      return;
    }
    // When going back from "admin", skip "officers" unless shamir.
    if (embeddedStep === "admin" && embeddedBarrierMode !== "shamir") {
      embeddedStep = "barrier";
      return;
    }

    const prev = steps[idx - 1];
    if (prev !== undefined) embeddedStep = prev;
  }

  function wizardNext(): void {
    const steps = embeddedWizardSteps;
    const idx = steps.indexOf(embeddedStep);
    if (idx >= steps.length - 1) return;

    // Skip "discovery" when standalone.
    if (embeddedStep === "mode" && embeddedServerMode === "standalone") {
      embeddedStep = "barrier";
      return;
    }
    // Skip "officers" unless shamir: every other mode has no holders to
    // collect before ceremony.initialize.
    if (embeddedStep === "barrier" && embeddedBarrierMode !== "shamir") {
      embeddedStep = "admin";
      return;
    }

    const next = steps[idx + 1];
    if (next !== undefined) embeddedStep = next;
  }

  function startApplying(): void {
    embeddedStep = "applying";
    runApply();
  }

  // ---------------------------------------------------------------------------
  // Applying phase logic
  // ---------------------------------------------------------------------------

  function buildApplyPhases(): ApplyPhase[] {
    return [
      { label: "Saving server configuration...", status: "pending" },
      { label: "Starting embedded server...", status: "pending" },
      { label: "Initializing encryption barrier...", status: "pending" },
      { label: "Verifying server health...", status: "pending" },
      { label: "Complete", status: "pending" },
    ];
  }

  /**
   * Builds the ceremony.initialize request for the chosen barrier mode and
   * admin-credential selection. `qrdb init`/ceremony.initialize is the ONLY
   * way to bring up a ceremony-backed system barrier -- BarrierInitialize
   * and BarrierInitializeShamir both refuse it outright -- so every mode
   * (including "none") goes through this one call, which also issues the
   * bootstrap admin's certificate.
   */
  function buildCeremonyRequest(): CeremonyInitializeRequest {
    const barrierFields: Partial<CeremonyInitializeRequest> =
      embeddedBarrierMode === "passphrase" ? { secret: embeddedPassphrase } :
      embeddedBarrierMode === "shamir" ? { threshold: embeddedShamirThreshold, officers: embeddedOfficers } :
      {}; // "none": no secret, no officers.

    const adminFields: Partial<CeremonyInitializeRequest> =
      embeddedAdminMode === "csr" ? { adminCsrPem: embeddedAdminCsrPem.trim() } :
      embeddedAdminMode === "byoc" ? {
        adminCertPem: embeddedAdminCertPem.trim(),
        ...(embeddedAdminCertPoolPem.trim() !== "" ? { adminCertPoolPem: embeddedAdminCertPoolPem.trim() } : {}),
      } :
      { adminGenerate: true };

    return { ...barrierFields, ...adminFields };
  }

  function advanceApplyPhase(idx: number): void {
    if (applyPhases[idx] !== undefined) {
      applyPhases[idx] = { ...applyPhases[idx], status: "active" };
    }
    applyProgress = Math.round(((idx + 1) / applyPhases.length) * 100);
  }

  function completeApplyPhase(idx: number): void {
    if (applyPhases[idx] !== undefined) {
      applyPhases[idx] = { ...applyPhases[idx], status: "done" };
    }
  }

  function failApplyPhase(idx: number): void {
    if (applyPhases[idx] !== undefined) {
      applyPhases[idx] = { ...applyPhases[idx], status: "error" };
    }
  }

  async function runApply(): Promise<void> {
    applyPhases = buildApplyPhases();
    applyError = "";
    applyProgress = 0;

    let phaseIdx = 0;
    let profileId = "";

    try {
      // Phase 1: Save server configuration.
      advanceApplyPhase(phaseIdx);
      const peers =
        embeddedServerMode === "raft" ? parsedStaticPeers() : undefined;

      const serverName = embeddedName.trim() || "Local Server";
      // Generate a unique data directory per embedded server to prevent conflicts.
      const slug = serverName.toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, "");
      const dataDir = embeddedDataDir.trim() || `~/.config/qrdb/servers/${slug}`;

      const profile: ConnectionProfile = {
        id: crypto.randomUUID(),
        name: serverName,
        type: "embedded",
        serverMode: embeddedServerMode,
        embedded: {
          dataDir,
          raftEnabled: embeddedServerMode === "raft",
          ...(embeddedServerMode === "raft"
            ? {
                raftConfig: {
                  discovery: embeddedDiscovery,
                  ...(embeddedDiscovery === "multicast" && embeddedMulticastSecret
                    ? { multicastSecret: embeddedMulticastSecret }
                    : {}),
                  ...(embeddedDiscovery === "dns" && embeddedDnsDomain
                    ? { dnsDomain: embeddedDnsDomain }
                    : {}),
                  ...(embeddedDiscovery === "static" && peers !== undefined && peers.length > 0
                    ? { peers }
                    : {}),
                },
              }
            : {}),
          sealConfig: {
            mode: embeddedBarrierMode,
          },
        } satisfies EmbeddedConfig,
        createdAt: new Date().toISOString(),
      };

      await client.connectionManager.saveProfile(profile as never);
      connManagerStore.profiles = [...connManagerStore.profiles, profile];
      profileId = profile.id;
      completeApplyPhase(phaseIdx);
      phaseIdx++;

      // Phase 2: Start embedded server (connect).
      advanceApplyPhase(phaseIdx);
      const connState = await connectProfile(client, profileId);
      if (connState.status === "error") {
        throw new Error(connState.error ?? "Failed to start embedded server");
      }
      // Set this connection as active immediately so subsequent SDK calls
      // (seal.initialize, admin.status) route through the correct client.
      await setActiveProfile(client, profileId);
      completeApplyPhase(phaseIdx);
      phaseIdx++;

      // Phase 3: Initialize the encryption barrier and issue the bootstrap
      // admin's certificate, together, through ceremony.initialize.
      // `qrdb init`/ceremony.initialize is the ONLY way to bring up a
      // ceremony-backed system barrier -- BarrierInitialize and
      // BarrierInitializeShamir both refuse it outright -- so this call
      // replaces the former seal.initialize/seal.initializeShamir +
      // officers.registerOfficer flow entirely, for every barrier mode
      // including "none". It is still safe to call when the barrier was
      // already auto-initialized by StartEmbedded (see initEmbeddedBarrier
      // in cmd/qrdb/embedded_barrier.go): Initialize's own
      // already-unsealed/matching-credential tolerance applies (a "none"
      // strategy's empty secret always matches), and it still issues the
      // admin credential and transitions the ceremony to operational.
      advanceApplyPhase(phaseIdx);
      const result = await client.ceremony.initialize(buildCeremonyRequest());
      shamirShareCount = result.shareCount;
      issuedAdminCertPem = result.adminCertPem ?? "";
      // adminKeyPem is intentionally never read here: on the desktop
      // (Wails) client it is never populated at all -- the generated key
      // is saved to a local file by Go and reported only through
      // adminKeyPath, never through this page.
      adminKeyPath = result.adminKeyPath ?? "";
      adminCredentialSource = result.adminCredentialSource ?? "";
      issuedHolders = result.holders ?? [];
      completeApplyPhase(phaseIdx);
      phaseIdx++;

      // Verify server health.
      advanceApplyPhase(phaseIdx);
      await client.admin.status();
      completeApplyPhase(phaseIdx);
      phaseIdx++;

      // Complete.
      advanceApplyPhase(phaseIdx);
      completeApplyPhase(phaseIdx);
      applyProgress = 100;

      // Yield to Svelte reactivity before showing the result panel.
      await new Promise<void>((r) => setTimeout(r, 120));

      pendingConnectState = { profileId, connState };
    } catch (err: unknown) {
      await handleApplyFailure(err, phaseIdx, profileId);
    }
  }

  /** Marks the failed phase, reports the error and stops the orphaned server. */
  async function handleApplyFailure(err: unknown, phaseIdx: number, profileId: string): Promise<void> {
    console.error("[ConnectionManager] embedded wizard apply error", err);
    if (phaseIdx >= 0 && phaseIdx < applyPhases.length) {
      failApplyPhase(phaseIdx);
    }
    applyError = err instanceof Error ? err.message : "An unknown error occurred";
    // If we got far enough to start the embedded server, tear it down so a
    // retry can succeed without hitting "connection already active".
    if (profileId !== "") {
      try {
        await disconnectProfile(client, profileId);
      } catch (stopErr: unknown) {
        console.warn(
          "[ConnectionManager] failed to stop orphaned embedded server",
          stopErr,
        );
      }
    }
  }

  /**
   * Acknowledges the result panel (barrier initialized, admin certificate
   * and -- for Shamir -- every holder's certificate issued, share-free)
   * and connects to the newly-created server.
   */
  function handleApplyAck(): void {
    const pending = pendingConnectState;
    if (pending === null) return;
    pendingConnectState = null;
    onclose();
    // Barrier is now initialized; update the store's cached state so
    // subsequent sidebar clicks see the connection as fully-connected.
    // Without this, the cached state would still be "needs-init" from the
    // initial connectProfile() call (which happened before
    // ceremony.initialize), and clicking the server row would try to
    // reconnect — which the backend used to refuse as already active.
    const finalState: ConnectionState = { ...pending.connState, status: "connected" };
    connManagerStore.states = new Map(connManagerStore.states).set(
      pending.profileId,
      finalState,
    );
    onConnect(finalState);
  }

  function handleRetryApply(): void {
    applyPhases = [];
    applyProgress = 0;
    applyError = "";
    pendingConnectState = null;
    shamirShareCount = 0;
    issuedAdminCertPem = "";
    adminKeyPath = "";
    adminCredentialSource = "";
    issuedHolders = [];
    runApply();
  }

  function copyText(text: string): void {
    void navigator.clipboard.writeText(text);
  }

  function downloadText(text: string, filename: string): void {
    const blob = new Blob([text], { type: "application/x-pem-file" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = filename;
    a.click();
    URL.revokeObjectURL(url);
  }

</script>

      <div class="card bg-base-100 mx-auto mt-6 w-full max-w-2xl shadow-xl">
        <div class="card-body gap-4">
          <!-- Wizard header -->
          <div>
            <h2 class="card-title">Create Embedded Server</h2>
            <p class="text-base-content/60 mt-1 text-sm">
              Configure and start a local QRDB server inside this application.
            </p>
          </div>

          <!-- Step indicator -->
          <StepIndicator steps={stepLabels} currentIndex={embeddedStepIndex} />

          <!-- ---- Step: name ---- -->
          {#if embeddedStep === "name"}
            <div class="space-y-4">
              <div class="form-control">
                <label class="label" for="emb-name">
                  <span class="label-text font-semibold">Server Name</span>
                </label>
                <input
                  id="emb-name"
                  type="text"
                  class="input input-bordered w-full"
                  placeholder="Local Server"
                  bind:value={embeddedName}
                />
              </div>

              <div class="form-control">
                <label class="label" for="emb-datadir">
                  <span class="label-text font-semibold">Data Directory</span>
                  <span class="label-text-alt text-base-content/50">optional</span>
                </label>
                <input
                  id="emb-datadir"
                  type="text"
                  class="input input-bordered w-full font-mono text-sm"
                  placeholder="~/.config/qrdb/data"
                  bind:value={embeddedDataDir}
                />
                <label class="label" for="emb-datadir">
                  <span class="label-text-alt text-base-content/50">
                    Root directory for all server data. Leave blank for the default location.
                  </span>
                </label>
              </div>
            </div>

            <div class="card-actions justify-end mt-2">
              <button
                class="btn btn-ghost"
                onclick={() => onclose()}
              >
                Cancel
              </button>
              <button
                class="btn btn-primary"
                onclick={wizardNext}
                disabled={embeddedName.trim() === ""}
              >
                Next
                <ChevronRight class="h-4 w-4" />
              </button>
            </div>

          <!-- ---- Step: mode ---- -->
          {:else if embeddedStep === "mode"}
            <div class="space-y-4">
              <p class="text-base-content/70 text-sm">
                Choose the server topology. Standalone runs a single node. Raft
                Cluster enables multi-node distributed consensus.
              </p>

              <div class="grid grid-cols-1 gap-3 sm:grid-cols-2">
                <!-- Standalone card -->
                <button
                  type="button"
                  class="card cursor-pointer border-2 p-4 text-left transition-colors
                    {embeddedServerMode === 'standalone'
                      ? 'border-primary bg-primary/5'
                      : 'border-base-300 hover:border-primary/50'}"
                  onclick={() => (embeddedServerMode = "standalone")}
                >
                  <div class="flex items-start gap-3">
                    <input
                      type="radio"
                      name="emb-server-mode"
                      class="radio radio-primary mt-1"
                      value="standalone"
                      checked={embeddedServerMode === "standalone"}
                      onchange={() => (embeddedServerMode = "standalone")}
                    />
                    <div>
                      <div class="font-semibold">Standalone</div>
                      <span class="badge badge-sm badge-outline mt-1">Simple</span>
                      <p class="text-base-content/60 mt-1 text-sm">
                        Single-node server. No distributed consensus. Best for
                        local development and single-user deployments.
                      </p>
                    </div>
                  </div>
                </button>

                <!-- Raft cluster card -->
                <button
                  type="button"
                  class="card cursor-pointer border-2 p-4 text-left transition-colors
                    {embeddedServerMode === 'raft'
                      ? 'border-primary bg-primary/5'
                      : 'border-base-300 hover:border-primary/50'}"
                  onclick={() => (embeddedServerMode = "raft")}
                >
                  <div class="flex items-start gap-3">
                    <input
                      type="radio"
                      name="emb-server-mode"
                      class="radio radio-primary mt-1"
                      value="raft"
                      checked={embeddedServerMode === "raft"}
                      onchange={() => (embeddedServerMode = "raft")}
                    />
                    <div>
                      <div class="font-semibold">Raft Cluster</div>
                      <span class="badge badge-sm badge-success mt-1">Production</span>
                      <p class="text-base-content/60 mt-1 text-sm">
                        Multi-node Raft consensus with fault tolerance. Requires
                        peer nodes to join the cluster.
                      </p>
                    </div>
                  </div>
                </button>
              </div>
            </div>

            <div class="card-actions justify-between mt-2">
              <button class="btn btn-ghost" onclick={wizardBack}>Back</button>
              <button class="btn btn-primary" onclick={wizardNext}>
                Next
                <ChevronRight class="h-4 w-4" />
              </button>
            </div>

          <!-- ---- Step: discovery (raft only) ---- -->
          {:else if embeddedStep === "discovery"}
            <div class="space-y-4">
              <p class="text-base-content/70 text-sm">
                Choose how this server discovers other Raft cluster members.
              </p>

              <!-- Discovery method cards -->
              <div class="grid grid-cols-1 gap-3 sm:grid-cols-3">
                {#each (["multicast", "dns", "static"] as const) as method (method)}
                  <button
                    type="button"
                    class="card cursor-pointer border-2 p-4 text-left transition-colors
                      {embeddedDiscovery === method
                        ? 'border-primary bg-primary/5'
                        : 'border-base-300 hover:border-primary/50'}"
                    onclick={() => (embeddedDiscovery = method)}
                  >
                    <div class="flex items-start gap-3">
                      <input
                        type="radio"
                        name="emb-discovery"
                        class="radio radio-primary mt-1"
                        value={method}
                        checked={embeddedDiscovery === method}
                        onchange={() => (embeddedDiscovery = method)}
                      />
                      <div>
                        <div class="font-semibold capitalize">
                          {method === "dns" ? "DNS SRV" : method === "multicast" ? "Multicast" : "Static"}
                        </div>
                        <p class="text-base-content/60 mt-1 text-xs">
                          {#if method === "multicast"}
                            Automatic LAN discovery via multicast. Requires a shared secret.
                          {:else if method === "dns"}
                            Discover peers via DNS SRV records. Suitable for cloud deployments.
                          {:else}
                            Manually specify peer addresses. Most flexible option.
                          {/if}
                        </p>
                      </div>
                    </div>
                  </button>
                {/each}
              </div>

              <!-- Multicast secret -->
              {#if embeddedDiscovery === "multicast"}
                <div class="form-control">
                  <label class="label" for="emb-multicast-secret">
                    <span class="label-text font-semibold">Multicast Secret</span>
                    <span class="label-text-alt text-base-content/50">optional</span>
                  </label>
                  <input
                    id="emb-multicast-secret"
                    type="password"
                    class="input input-bordered w-full font-mono text-sm"
                    placeholder="shared-secret"
                    bind:value={embeddedMulticastSecret}
                  />
                  <label class="label" for="emb-multicast-secret">
                    <span class="label-text-alt text-base-content/50">
                      Only nodes with the same secret join this cluster.
                    </span>
                  </label>
                </div>
              {/if}

              <!-- DNS SRV domain -->
              {#if embeddedDiscovery === "dns"}
                <div class="form-control">
                  <label class="label" for="emb-dns-domain">
                    <span class="label-text font-semibold">DNS Domain</span>
                  </label>
                  <input
                    id="emb-dns-domain"
                    type="text"
                    class="input input-bordered w-full font-mono text-sm"
                    placeholder="qrdb.internal"
                    bind:value={embeddedDnsDomain}
                  />
                  <label class="label" for="emb-dns-domain">
                    <span class="label-text-alt text-base-content/50">
                      SRV records must exist at _qrdb._tcp.{embeddedDnsDomain || "domain"}.
                    </span>
                  </label>
                </div>
              {/if}

              <!-- Static peers -->
              {#if embeddedDiscovery === "static"}
                <div class="form-control">
                  <label class="label" for="emb-static-peers">
                    <span class="label-text font-semibold">Peer Addresses</span>
                  </label>
                  <textarea
                    id="emb-static-peers"
                    class="textarea textarea-bordered w-full font-mono text-sm"
                    rows="4"
                    placeholder={"node2.local:63001\nnode3.local:63001"}
                    bind:value={embeddedStaticPeers}
                  ></textarea>
                  <label class="label" for="emb-static-peers">
                    <span class="label-text-alt text-base-content/50">
                      One address per line. Host:port format.
                    </span>
                  </label>
                </div>
              {/if}
            </div>

            <div class="card-actions justify-between mt-2">
              <button class="btn btn-ghost" onclick={wizardBack}>Back</button>
              <button class="btn btn-primary" onclick={wizardNext}>
                Next
                <ChevronRight class="h-4 w-4" />
              </button>
            </div>

          <!-- ---- Step: barrier ---- -->
          {:else if embeddedStep === "barrier"}
            <div class="space-y-4">
              <p class="text-base-content/70 text-sm">
                Configure the server-level encryption barrier. All databases on
                this server are protected by this barrier at rest.
              </p>

              <!-- Barrier mode cards -->
              <div class="grid grid-cols-1 gap-3 sm:grid-cols-3">
                {#each (["none", "passphrase", "shamir"] as const) as mode (mode)}
                  <button
                    type="button"
                    class="card cursor-pointer border-2 p-4 text-left transition-colors
                      {embeddedBarrierMode === mode
                        ? 'border-primary bg-primary/5'
                        : 'border-base-300 hover:border-primary/50'}"
                    onclick={() => (embeddedBarrierMode = mode)}
                  >
                    <div class="flex items-start gap-3">
                      <input
                        type="radio"
                        name="emb-barrier-mode"
                        class="radio radio-primary mt-1"
                        value={mode}
                        checked={embeddedBarrierMode === mode}
                        onchange={() => (embeddedBarrierMode = mode)}
                      />
                      <div>
                        <div class="font-semibold capitalize">
                          {mode === "none" ? "None" : mode === "passphrase" ? "Passphrase" : "Shamir (M-of-N)"}
                        </div>
                        <p class="text-base-content/60 mt-1 text-xs">
                          {#if mode === "none"}
                            No encryption barrier. Data is stored unencrypted on disk.
                          {:else if mode === "passphrase"}
                            Barrier protected by a single passphrase.
                          {:else}
                            Split key across multiple holders. Requires M-of-N shares to unseal.
                          {/if}
                        </p>
                      </div>
                    </div>
                  </button>
                {/each}
              </div>

              <!-- None warning -->
              {#if embeddedBarrierMode === "none"}
                <div role="alert" class="alert alert-warning text-sm">
                  <AlertCircle class="h-5 w-5 shrink-0" />
                  <span>
                    Without an encryption barrier, all data is stored in plaintext on
                    disk. Only use this for non-sensitive development environments.
                  </span>
                </div>
              {/if}

              <!-- Passphrase inputs -->
              {#if embeddedBarrierMode === "passphrase"}
                <div class="space-y-3">
                  <div class="form-control">
                    <label class="label" for="emb-passphrase">
                      <span class="label-text font-semibold">Passphrase</span>
                    </label>
                    <input
                      id="emb-passphrase"
                      type="password"
                      class="input input-bordered w-full"
                      placeholder="Enter passphrase"
                      bind:value={embeddedPassphrase}
                    />
                  </div>
                  <div class="form-control">
                    <label class="label" for="emb-passphrase-confirm">
                      <span class="label-text font-semibold">Confirm Passphrase</span>
                    </label>
                    <input
                      id="emb-passphrase-confirm"
                      type="password"
                      class="input input-bordered w-full"
                      placeholder="Re-enter passphrase"
                      bind:value={embeddedPassphraseConfirm}
                    />
                  </div>
                </div>
              {/if}

              <!-- Shamir inputs -->
              {#if embeddedBarrierMode === "shamir"}
                <div class="bg-base-200 rounded-lg p-4 space-y-4">
                  <div role="alert" class="alert alert-info text-sm">
                    <AlertCircle class="h-5 w-5 shrink-0" />
                    <span>
                      The encryption key is split into <strong>N</strong> shares.
                      Any <strong>M</strong> shares can reconstruct it. Distribute
                      shares to different operators for security.
                    </span>
                  </div>
                  <div class="grid grid-cols-2 gap-4">
                    <div class="form-control">
                      <label class="label" for="emb-shamir-threshold">
                        <span class="label-text font-semibold">Shares Required (M)</span>
                      </label>
                      <input
                        id="emb-shamir-threshold"
                        type="number"
                        class="input input-bordered w-full"
                        min="1"
                        max="10"
                        bind:value={embeddedShamirThreshold}
                      />
                    </div>
                    <div class="form-control">
                      <label class="label" for="emb-shamir-total">
                        <span class="label-text font-semibold">Total Shares (N)</span>
                      </label>
                      <input
                        id="emb-shamir-total"
                        type="number"
                        class="input input-bordered w-full"
                        min="1"
                        max="10"
                        bind:value={embeddedShamirShares}
                      />
                    </div>
                  </div>
                  {#if embeddedShamirThreshold > 0 && embeddedShamirShares >= embeddedShamirThreshold}
                    <p class="text-base-content/50 text-xs">
                      {embeddedShamirThreshold}-of-{embeddedShamirShares} scheme.
                      Tolerates loss of {embeddedShamirShares - embeddedShamirThreshold}
                      share{embeddedShamirShares - embeddedShamirThreshold !== 1 ? "s" : ""}.
                    </p>
                  {/if}
                </div>
              {/if}

              <!-- Validation error -->
              {#if barrierValidationError !== null}
                <div role="alert" class="alert alert-error py-2 text-sm">
                  <AlertCircle class="h-4 w-4 shrink-0" />
                  <span>{barrierValidationError}</span>
                </div>
              {/if}
            </div>

            <div class="card-actions justify-between mt-2">
              <button class="btn btn-ghost" onclick={wizardBack}>Back</button>
              <button
                class="btn btn-primary"
                onclick={wizardNext}
                disabled={!barrierValid}
              >
                Next
                <ChevronRight class="h-4 w-4" />
              </button>
            </div>

          <!-- ---- Step: officers (shamir only) ---- -->
          {:else if embeddedStep === "officers"}
            <div class="space-y-4">
              <p class="text-base-content/70 text-sm">
                Each holder — a Security Officer or a key custodian — provides a
                CSR generated offline. The server's CA issues the holder
                certificate once the server is created (summary step next),
                which you hand back to the holder out of band. No share exists
                yet: initialization seals one to each holder, who claims it
                with its own keys from the qrdb CLI or the desktop app.
              </p>
              <CeremonyOfficerForms count={embeddedShamirShares} bind:officers={embeddedOfficers} />
            </div>

            <div class="card-actions justify-between mt-2">
              <button class="btn btn-ghost" onclick={wizardBack} data-testid="embedded-officers-back-btn">Back</button>
              <button
                class="btn btn-primary"
                onclick={wizardNext}
                disabled={!allOfficersFilled}
                data-testid="embedded-officers-next-btn"
              >
                Next
                {#if !allOfficersFilled}
                  <span class="text-xs opacity-70">({embeddedOfficers.length}/{embeddedShamirShares})</span>
                {/if}
                <ChevronRight class="h-4 w-4" />
              </button>
            </div>

          <!-- ---- Step: admin credential ---- -->
          {:else if embeddedStep === "admin"}
            <StepAdminCredential
              bind:mode={embeddedAdminMode}
              bind:csrPem={embeddedAdminCsrPem}
              bind:certPem={embeddedAdminCertPem}
              bind:certPoolPem={embeddedAdminCertPoolPem}
              nextLabel="Next"
              onNext={wizardNext}
              onBack={wizardBack}
            />

          <!-- ---- Step: summary ---- -->
          {:else if embeddedStep === "summary"}
            <div class="space-y-4">
              <p class="text-base-content/70 text-sm">
                Review your server configuration before creating it.
              </p>

              <div class="bg-base-200 rounded-lg divide-y divide-base-300">
                <!-- Name -->
                <div class="flex items-center justify-between px-4 py-3">
                  <span class="text-base-content/60 text-sm">Name</span>
                  <span class="font-semibold text-sm">{embeddedName}</span>
                </div>

                <!-- Data directory -->
                <div class="flex items-center justify-between px-4 py-3">
                  <span class="text-base-content/60 text-sm">Data Directory</span>
                  <span class="font-mono text-sm">
                    {embeddedDataDir || "~/.config/qrdb/data (default)"}
                  </span>
                </div>

                <!-- Server mode -->
                <div class="flex items-center justify-between px-4 py-3">
                  <span class="text-base-content/60 text-sm">Server Mode</span>
                  <span class="font-semibold text-sm capitalize">
                    {embeddedServerMode === "raft" ? "Raft Cluster" : "Standalone"}
                  </span>
                </div>

                <!-- Discovery (raft only) -->
                {#if embeddedServerMode === "raft"}
                  <div class="flex items-center justify-between px-4 py-3">
                    <span class="text-base-content/60 text-sm">Discovery</span>
                    <span class="font-semibold text-sm capitalize">
                      {embeddedDiscovery === "dns" ? "DNS SRV" : embeddedDiscovery}
                    </span>
                  </div>
                  {#if embeddedDiscovery === "dns" && embeddedDnsDomain}
                    <div class="flex items-center justify-between px-4 py-3">
                      <span class="text-base-content/60 text-sm">DNS Domain</span>
                      <span class="font-mono text-sm">{embeddedDnsDomain}</span>
                    </div>
                  {/if}
                  {#if embeddedDiscovery === "static" && parsedStaticPeers().length > 0}
                    <div class="flex items-start justify-between px-4 py-3">
                      <span class="text-base-content/60 text-sm">Static Peers</span>
                      <div class="flex flex-col items-end gap-1">
                        {#each parsedStaticPeers() as peer (peer)}
                          <span class="font-mono text-sm">{peer}</span>
                        {/each}
                      </div>
                    </div>
                  {/if}
                {/if}

                <!-- Barrier -->
                <div class="flex items-center justify-between px-4 py-3">
                  <span class="text-base-content/60 text-sm">Encryption Barrier</span>
                  <span class="font-semibold text-sm capitalize">
                    {embeddedBarrierMode === "none"
                      ? "None"
                      : embeddedBarrierMode === "passphrase"
                        ? "Passphrase"
                        : `Shamir (${embeddedShamirThreshold}-of-${embeddedShamirShares})`}
                  </span>
                </div>

                <!-- Admin credential -->
                <div class="flex items-center justify-between px-4 py-3">
                  <span class="text-base-content/60 text-sm">Admin Credential</span>
                  <span class="font-semibold text-sm">
                    {embeddedAdminMode === "csr"
                      ? "CSR"
                      : embeddedAdminMode === "byoc"
                        ? "Bring your own certificate"
                        : "Generate (dev/test/evaluation ONLY)"}
                  </span>
                </div>
              </div>

              {#if embeddedBarrierMode === "shamir"}
                <div role="alert" class="alert alert-info text-sm">
                  <AlertCircle class="h-5 w-5 shrink-0" />
                  <span>
                    Each of the {embeddedShamirShares} holders you enrolled on the
                    previous step claims its own sealed envelope afterward, with its
                    own keys, from the qrdb CLI or the desktop app. No share is ever
                    shown here.
                  </span>
                </div>
              {/if}
              {#if embeddedAdminMode === "generate"}
                <div role="alert" class="alert alert-warning text-sm">
                  <AlertCircle class="h-5 w-5 shrink-0" />
                  <span>
                    The generated admin private key will be saved to a local file on
                    this machine, not shown on any page, and cannot be retrieved
                    again afterward.
                  </span>
                </div>
              {/if}
            </div>

            <div class="card-actions justify-between mt-2">
              <button class="btn btn-ghost" onclick={wizardBack}>Back</button>
              <button class="btn btn-primary" onclick={startApplying}>
                Create Server
              </button>
            </div>

          <!-- ---- Step: applying ---- -->
          {:else if embeddedStep === "applying"}
            <div class="space-y-6">
              {#if pendingConnectState !== null && !applyError}
                <!-- ceremony.initialize's result panel: the admin certificate
                     and -- for Shamir -- every holder's certificate, issued
                     together in the one call. Share-free; no admin key ever
                     appears here (see CeremonyBinding.Initialize). -->
                <div class="space-y-4" data-testid="embedded-ceremony-result">
                  <div role="alert" class="alert alert-success text-sm">
                    <CheckCircle2 class="h-5 w-5 shrink-0" />
                    <span>
                      Server initialized
                      {#if shamirShareCount > 0}
                        with a <strong>{embeddedShamirThreshold}-of-{shamirShareCount}</strong>
                        Shamir scheme. Each holder claims its sealed envelope, once, with
                        its own keys from the qrdb CLI
                        (<span class="font-mono">qrdb barrier officer claim</span>) or the
                        desktop app. No share is ever displayed here.
                      {:else}
                        .
                      {/if}
                    </span>
                  </div>

                  <div class="form-control">
                    <div class="flex items-center justify-between mb-1">
                      <span class="label-text font-semibold">Admin Certificate (source: {adminCredentialSource})</span>
                      <div class="flex gap-1">
                        <button class="btn btn-ghost btn-xs gap-1" onclick={() => copyText(issuedAdminCertPem)} aria-label="Copy admin certificate" data-testid="copy-admin-cert-btn">
                          <Copy class="h-3 w-3" />
                        </button>
                        <button class="btn btn-ghost btn-xs gap-1" onclick={() => downloadText(issuedAdminCertPem, "admin-cert.pem")} aria-label="Download admin certificate" data-testid="download-admin-cert-btn">
                          <Download class="h-3 w-3" />
                        </button>
                      </div>
                    </div>
                    <textarea
                      class="textarea textarea-bordered textarea-xs font-mono text-xs leading-tight bg-base-300"
                      rows={4}
                      readonly
                      value={issuedAdminCertPem}
                      data-testid="admin-cert-pem-issued"
                    ></textarea>
                  </div>

                  {#if adminKeyPath}
                    <div role="alert" class="alert alert-warning text-sm" data-testid="admin-key-saved-notice">
                      <AlertCircle class="h-5 w-5 shrink-0" />
                      <span>
                        The generated admin private key was saved to
                        <span class="font-mono" data-testid="admin-key-path">{adminKeyPath}</span>
                        on this machine. It is returned exactly once and is never shown on
                        this page; this is dev/test/evaluation ONLY.
                      </span>
                    </div>
                  {/if}

                  {#if issuedHolders.length > 0}
                    <div class="form-control">
                      <span class="label-text font-semibold mb-2">Holder Certificates</span>
                      <div class="flex flex-col gap-2">
                        {#each issuedHolders as holder (holder.username)}
                          <div class="card border border-base-300 bg-base-200">
                            <div class="card-body gap-2 p-3">
                              <div class="flex items-center justify-between">
                                <span class="font-mono text-sm">{holder.username} ({holder.role})</span>
                                <div class="flex gap-1">
                                  <button class="btn btn-ghost btn-xs gap-1" onclick={() => copyText(holder.certPem)} aria-label={`Copy ${holder.username}'s certificate`} data-testid={`copy-holder-cert-${holder.username}`}>
                                    <Copy class="h-3 w-3" />
                                  </button>
                                  <button class="btn btn-ghost btn-xs gap-1" onclick={() => downloadText(holder.certPem, `holder-${holder.username}-cert.pem`)} aria-label={`Download ${holder.username}'s certificate`} data-testid={`download-holder-cert-${holder.username}`}>
                                    <Download class="h-3 w-3" />
                                  </button>
                                </div>
                              </div>
                              <textarea
                                class="textarea textarea-bordered textarea-xs font-mono text-xs leading-tight bg-base-300"
                                rows={3}
                                readonly
                                value={holder.certPem}
                                data-testid={`holder-cert-${holder.username}`}
                              ></textarea>
                            </div>
                          </div>
                        {/each}
                      </div>
                    </div>
                  {/if}

                  <div class="card-actions justify-end">
                    <button
                      class="btn btn-primary"
                      onclick={handleApplyAck}
                      data-testid="embedded-apply-ack-btn"
                    >
                      Continue to Server
                    </button>
                  </div>
                </div>
              {:else}
                <!-- Progress display -->
                <div class="w-full">
                  <progress
                    class="progress {applyError ? 'progress-error' : 'progress-primary'} w-full"
                    value={applyProgress}
                    max="100"
                  ></progress>
                  <div class="mt-2 flex justify-between text-sm">
                    <span class="text-base-content/60">{applyCurrentLabel}</span>
                    <span class="text-base-content/50">{applyProgress}%</span>
                  </div>
                </div>

                {#if !applyError}
                  <div class="flex justify-center">
                    <span class="loading loading-spinner loading-lg text-primary"></span>
                  </div>
                {/if}

                <!-- Phase indicators -->
                <div class="space-y-2">
                  {#each applyPhases as phase (phase.label)}
                    <div class="flex items-center gap-3">
                      {#if phase.status === "done"}
                        <CheckCircle2 class="h-5 w-5 text-success" />
                      {:else if phase.status === "active"}
                        <span class="loading loading-spinner loading-sm text-primary"></span>
                      {:else if phase.status === "error"}
                        <AlertCircle class="h-5 w-5 text-error" />
                      {:else}
                        <div class="h-5 w-5 rounded-full border-2 border-base-content/20"></div>
                      {/if}
                      <span
                        class="text-sm {phase.status === 'done' || phase.status === 'active'
                          ? 'text-base-content'
                          : phase.status === 'error'
                            ? 'text-error'
                            : 'text-base-content/40'}"
                      >
                        {phase.label}
                      </span>
                    </div>
                  {/each}
                </div>

                {#if applyError}
                  <div role="alert" class="alert alert-error text-sm">
                    <AlertCircle class="h-5 w-5 shrink-0" />
                    <span>{applyError}</span>
                  </div>
                  <div class="flex justify-center gap-2">
                    <button
                      class="btn btn-ghost"
                      onclick={() => {
                        onclose();
                        resetEmbeddedWizard();
                      }}
                    >
                      Cancel
                    </button>
                    <button class="btn btn-primary" onclick={handleRetryApply}>
                      Retry
                    </button>
                  </div>
                {/if}
              {/if}
            </div>
          {/if}
        </div>
      </div>
