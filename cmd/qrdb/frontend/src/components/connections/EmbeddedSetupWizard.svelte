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
  import { ChevronRight } from "@lucide/svelte";
  import { Button, Field, TextInput } from "../ui/index.ts";
  import ChoiceCards from "./embedded/ChoiceCards.svelte";
  import type { Choice } from "./embedded/ChoiceCards.svelte";
  import DiscoveryStep from "./embedded/DiscoveryStep.svelte";
  import BarrierStep from "./embedded/BarrierStep.svelte";
  import SummaryStep from "./embedded/SummaryStep.svelte";
  import ApplyResult from "./embedded/ApplyResult.svelte";
  import ApplyProgress from "./embedded/ApplyProgress.svelte";
  import type { ApplyPhase } from "./embedded/ApplyProgress.svelte";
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

  const serverModes: readonly Choice<"standalone" | "raft">[] = [
    {
      value: "standalone",
      label: "Standalone",
      badge: "Simple",
      description: "One node, no distributed consensus. Suits local development and single-user deployments.",
    },
    {
      value: "raft",
      label: "Raft cluster",
      badge: "Production",
      description: "Several nodes with raft consensus and fault tolerance. Peer nodes join the cluster.",
    },
  ];
</script>

<section
  class="mx-auto mt-6 flex w-full max-w-2xl flex-col gap-4 rounded-md border border-pewter bg-basalt p-6"
  aria-labelledby="emb-wizard-heading"
  data-testid="embedded-setup-wizard"
>
  <header>
    <h2 id="emb-wizard-heading" class="text-lg font-semibold text-bone">Create embedded server</h2>
    <p class="mt-1 text-sm text-lichen">Set up and start a local QRDB server inside this application.</p>
  </header>

  <StepIndicator steps={stepLabels} currentIndex={embeddedStepIndex} />

  {#if embeddedStep === "name"}
    <div class="flex flex-col gap-4">
      <Field id="emb-name" label="Server name">
        {#snippet control(a)}
          <TextInput {...a} placeholder="Local Server" bind:value={embeddedName} />
        {/snippet}
      </Field>
      <Field id="emb-datadir" label="Data directory (optional)" hint="The root directory for all server data. Leave it blank for the default location.">
        {#snippet control(a)}
          <TextInput {...a} mono placeholder="~/.config/qrdb/data" bind:value={embeddedDataDir} />
        {/snippet}
      </Field>
    </div>
    <div class="flex justify-end gap-2">
      <Button variant="ghost" onclick={() => onclose()}>Cancel</Button>
      <Button variant="primary" onclick={wizardNext} disabled={embeddedName.trim() === ""}>
        Next
        <ChevronRight class="h-4 w-4" aria-hidden="true" />
      </Button>
    </div>
  {:else if embeddedStep === "applying"}
    {#if pendingConnectState !== null && !applyError}
      <ApplyResult
        threshold={embeddedShamirThreshold}
        shareCount={shamirShareCount}
        adminCertPem={issuedAdminCertPem}
        {adminKeyPath}
        credentialSource={adminCredentialSource}
        holders={issuedHolders}
        onack={handleApplyAck}
      />
    {:else}
      <ApplyProgress
        phases={applyPhases}
        progress={applyProgress}
        currentLabel={applyCurrentLabel}
        error={applyError}
        oncancel={() => {
          onclose();
          resetEmbeddedWizard();
        }}
        onretry={handleRetryApply}
      />
    {/if}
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
  {:else}
    {#if embeddedStep === "mode"}
      <div class="flex flex-col gap-4">
        <p class="text-sm text-lichen">
          Choose the server topology. Standalone runs one node; a raft cluster runs several with distributed consensus.
        </p>
        <ChoiceCards label="Server mode" options={serverModes} bind:value={embeddedServerMode} />
      </div>
    {:else if embeddedStep === "discovery"}
      <DiscoveryStep
        bind:discovery={embeddedDiscovery}
        bind:multicastSecret={embeddedMulticastSecret}
        bind:dnsDomain={embeddedDnsDomain}
        bind:staticPeers={embeddedStaticPeers}
      />
    {:else if embeddedStep === "barrier"}
      <BarrierStep
        bind:mode={embeddedBarrierMode}
        bind:passphrase={embeddedPassphrase}
        bind:passphraseConfirm={embeddedPassphraseConfirm}
        bind:threshold={embeddedShamirThreshold}
        bind:shares={embeddedShamirShares}
        validationError={barrierValidationError}
      />
    {:else if embeddedStep === "officers"}
      <div class="flex flex-col gap-4">
        <p class="text-sm text-lichen">
          Each holder, a security officer or a key custodian, gives a CSR made offline. The server's CA issues the
          holder certificate once the server is created, and you hand it back to the holder out of band. No share
          exists yet: initialization seals one to each holder, who claims it with their own keys from the qrdb CLI or
          the desktop app.
        </p>
        <CeremonyOfficerForms count={embeddedShamirShares} bind:officers={embeddedOfficers} />
      </div>
    {:else if embeddedStep === "summary"}
      <SummaryStep
        name={embeddedName}
        dataDir={embeddedDataDir}
        serverMode={embeddedServerMode}
        discovery={embeddedDiscovery}
        dnsDomain={embeddedDnsDomain}
        staticPeers={parsedStaticPeers()}
        barrierMode={embeddedBarrierMode}
        threshold={embeddedShamirThreshold}
        shares={embeddedShamirShares}
        adminMode={embeddedAdminMode}
      />
    {/if}

    <div class="flex justify-between gap-2">
      <Button variant="ghost" onclick={wizardBack} data-testid={embeddedStep === "officers" ? "embedded-officers-back-btn" : undefined}>
        Back
      </Button>
      {#if embeddedStep === "summary"}
        <Button variant="primary" onclick={startApplying}>Create server</Button>
      {:else if embeddedStep === "officers"}
        <Button variant="primary" onclick={wizardNext} disabled={!allOfficersFilled} data-testid="embedded-officers-next-btn">
          Next
          {#if !allOfficersFilled}
            <span class="text-xs opacity-70">({embeddedOfficers.length}/{embeddedShamirShares})</span>
          {/if}
          <ChevronRight class="h-4 w-4" aria-hidden="true" />
        </Button>
      {:else}
        <Button variant="primary" onclick={wizardNext} disabled={embeddedStep === "barrier" && !barrierValid}>
          Next
          <ChevronRight class="h-4 w-4" aria-hidden="true" />
        </Button>
      {/if}
    </div>
  {/if}
</section>
