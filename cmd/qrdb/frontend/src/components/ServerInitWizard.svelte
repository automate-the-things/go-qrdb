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
<script lang="ts">
  import type { Client, CeremonyHolderCertificate, CeremonyInitializeRequest, CeremonyOfficerRequest, OfficerStatus } from "@qrdb/sdk";
  import { ShieldCheck, AlertCircle, AlertTriangle, RefreshCw, Copy, Download } from "@lucide/svelte";
  import { Button, Field, IconButton, StatusDot, Table, TextInput } from "./ui/index.ts";
  import type { Column } from "./ui/types.ts";
  import StepIndicator from "./wizard/StepIndicator.svelte";
  import StepGlobalBarrier from "./wizard/setup/StepGlobalBarrier.svelte";
  import StepAdminCredential from "./wizard/setup/StepAdminCredential.svelte";
  import type { AdminCredentialMode } from "./wizard/setup/StepAdminCredential.svelte";
  import CeremonyOfficerForms from "./wizard/CeremonyOfficerForms.svelte";
  import { setupWizardStore } from "$stores/setup-wizard.svelte.ts";

  // ---------------------------------------------------------------------------
  // Props
  // ---------------------------------------------------------------------------

  let {
    client,
    onComplete,
  }: {
    client: Client;
    onComplete: () => void;
  } = $props();

  // ---------------------------------------------------------------------------
  // Wizard state
  // ---------------------------------------------------------------------------

  // "officers" only appears for shamir mode. "admin" always appears: the
  // same ceremony.initialize call that brings up the barrier also issues
  // the bootstrap admin's certificate (go-qrdb#4578 review item 2).
  type InitStep = "barrier" | "officers" | "admin" | "applying" | "complete";

  const allStepLabels: Readonly<Record<InitStep, string>> = {
    barrier: "Barrier",
    officers: "Officers",
    admin: "Admin",
    applying: "Apply",
    complete: "Done",
  } as const;

  // Step sequences differ by barrier mode.
  const shamirStepOrder: readonly InitStep[] = ["barrier", "officers", "admin", "applying", "complete"] as const;
  const simpleStepOrder: readonly InitStep[] = ["barrier", "admin", "applying", "complete"] as const;

  let currentStep: InitStep = $state("barrier");
  let applyError: string = $state("");

  // Derive the active step sequence based on the chosen barrier mode.
  let stepOrder = $derived(
    setupWizardStore.barrierConfig.mode === "shamir" ? shamirStepOrder : simpleStepOrder,
  );
  let currentIndex = $derived(stepOrder.indexOf(currentStep));
  let indicatorLabels = $derived(stepOrder.map((s) => allStepLabels[s]));

  // ceremony.initialize's result (share-free, admin-key-free -- see below).
  let shareCount: number = $state(0);
  let issuedAdminCertPem: string = $state("");
  let adminKeyPath: string = $state("");
  let adminCredentialSource: string = $state("");
  let issuedHolders: readonly CeremonyHolderCertificate[] = $state([]);

  // Holder claim status (polled after shamir init).
  let officerStatuses: OfficerStatus[] = $state([]);

  /** The holder claim status table's columns. */
  const claimColumns: readonly Column<OfficerStatus>[] = [
    { id: "username", label: "Holder", mono: true },
    { id: "role", label: "Role" },
    { id: "shareIndex", label: "Share", numeric: true },
    { id: "enrolledAt", label: "Enrolled", value: (o) => new Date(o.enrolledAt).toLocaleDateString() },
    { id: "status", label: "Status", value: (o) => (o.claimedAt ? "Claimed" : "Pending") },
  ];
  let claimStatusLoading: boolean = $state(false);

  // ---------------------------------------------------------------------------
  // Holder-collection step state
  // ---------------------------------------------------------------------------

  /** Every filled-in holder, bound from CeremonyOfficerForms. Collected
   *  locally: `qrdb init` is the ONLY system bootstrap, so no holder can
   *  be registered before this wizard's single ceremony.initialize call. */
  let officers: CeremonyOfficerRequest[] = $state([]);

  /** Holders needed: the Shamir share count (N). */
  let totalOfficers = $derived(setupWizardStore.barrierConfig.shamirShares);

  /** Whether every holder form is filled in, gating the Officers step's Next. */
  let allOfficersFilled = $derived(officers.length === totalOfficers && totalOfficers > 0);

  // ---------------------------------------------------------------------------
  // Admin-credential step state
  // ---------------------------------------------------------------------------

  let adminMode: AdminCredentialMode = $state("csr");
  let adminCsrPem: string = $state("");
  let adminCertPem: string = $state("");
  let adminCertPoolPem: string = $state("");

  // ---------------------------------------------------------------------------
  // PIN state (collected on the admin step)
  // ---------------------------------------------------------------------------

  /** Minimum PIN length, mirroring the server's pkg/pin minPINLength. */
  const MIN_PIN_LENGTH = 6;

  // ceremony.initialize requires both PINs: the server seals the Security
  // Officer PIN and the user PIN at initialization, exactly as `qrdb init`
  // prompts for them.
  let soPin: string = $state("");
  let soPinConfirm: string = $state("");
  let userPin: string = $state("");
  let userPinConfirm: string = $state("");

  /** The first PIN validation failure, or "" when both PINs are valid. */
  function pinError(label: string, value: string, confirm: string): string {
    if (value.length < MIN_PIN_LENGTH) return `${label} must be at least ${MIN_PIN_LENGTH} characters.`;
    if (value !== confirm) return `${label}s do not match.`;
    return "";
  }

  let soPinError = $derived(pinError("SO PIN", soPin, soPinConfirm));
  let userPinError = $derived(pinError("User PIN", userPin, userPinConfirm));
  let pinsValid = $derived(soPinError === "" && userPinError === "");

  // ---------------------------------------------------------------------------
  // Navigation
  // ---------------------------------------------------------------------------

  function handleBarrierNext(): void {
    applyError = "";
    currentStep = setupWizardStore.barrierConfig.mode === "shamir" ? "officers" : "admin";
  }

  function handleBarrierBack(): void {
    // No previous step from barrier — this is the entry point.
  }

  function handleOfficersBack(): void {
    currentStep = "barrier";
    applyError = "";
  }

  function handleOfficersNext(): void {
    if (!allOfficersFilled) return;
    applyError = "";
    currentStep = "admin";
  }

  function handleAdminBack(): void {
    currentStep = setupWizardStore.barrierConfig.mode === "shamir" ? "officers" : "barrier";
    applyError = "";
  }

  async function handleAdminNext(): Promise<void> {
    if (!pinsValid) {
      applyError = soPinError || userPinError;
      return;
    }
    applyError = "";
    currentStep = "applying";
    await initializeCeremony();
  }

  /**
   * Runs the initialization ceremony: brings up the barrier (passphrase or
   * Shamir custody over `officers`) and resolves the bootstrap admin's
   * credential, all in the one call `qrdb init` itself makes
   * (client.ceremony.initialize). Replaces the former two-call
   * seal.initialize/initializeShamir + officers.registerOfficer flow,
   * which `qrdb init` being the ONLY system bootstrap retired
   * (go-qrdb#4578 review item 2): no holder can be registered before this
   * call, so every holder is collected locally (CeremonyOfficerForms) and
   * sent together with it.
   */
  async function initializeCeremony(): Promise<void> {
    try {
      const cfg = setupWizardStore.barrierConfig;

      // CeremonyInitializeRequest's fields are readonly, so the request is
      // built in one literal from each step's own fields rather than
      // assigned onto incrementally.
      const barrierFields: Partial<CeremonyInitializeRequest> =
        cfg.mode === "passphrase" ? { secret: cfg.passphrase } :
        cfg.mode === "shamir" ? { threshold: cfg.shamirThreshold, officers } :
        {}; // mode === "none": no secret, no officers.

      const adminFields: Partial<CeremonyInitializeRequest> =
        adminMode === "csr" ? { adminCsrPem: adminCsrPem.trim() } :
        adminMode === "byoc" ? {
          adminCertPem: adminCertPem.trim(),
          ...(adminCertPoolPem.trim() !== "" ? { adminCertPoolPem: adminCertPoolPem.trim() } : {}),
        } :
        { adminGenerate: true };

      const req: CeremonyInitializeRequest = { ...barrierFields, ...adminFields, soPin, userPin };

      const result = await client.ceremony.initialize(req);
      shareCount = result.shareCount;
      issuedAdminCertPem = result.adminCertPem ?? "";
      // adminKeyPem is intentionally never read here: on the desktop
      // (Wails) client it is never populated in the first place -- the
      // generated key is saved to a local file by Go and reported only
      // through adminKeyPath, never through this page.
      adminKeyPath = result.adminKeyPath ?? "";
      adminCredentialSource = result.adminCredentialSource ?? "";
      issuedHolders = result.holders ?? [];

      if (cfg.mode === "shamir") {
        await pollClaimStatus();
      }

      currentStep = "complete";
    } catch (err: unknown) {
      applyError = err instanceof Error ? err.message : "Failed to initialize the server";
      currentStep = "admin";
    }
  }

  async function refreshClaimStatus(): Promise<void> {
    claimStatusLoading = true;
    try {
      officerStatuses = await client.officers.listOfficers();
    } catch {
      // Non-fatal: status polling failure should not block wizard progress.
    } finally {
      claimStatusLoading = false;
    }
  }

  /**
   * Polls officer claim status with a bounded retry. After Shamir
   * initialization the server tears down its sealed-window listener and
   * reboots into full mode (auto-unseal), so the first requests can fail
   * with a connection error. Retries until the status list is populated
   * or the deadline elapses; never throws.
   */
  async function pollClaimStatus(): Promise<void> {
    const deadline = Date.now() + 20_000;
    claimStatusLoading = true;
    try {
      for (;;) {
        try {
          const statuses = await client.officers.listOfficers();
          if (statuses.length > 0) {
            officerStatuses = statuses;
            return;
          }
        } catch {
          // Server mid-reboot: fall through to the retry delay.
        }
        if (Date.now() >= deadline) return;
        await new Promise((resolve) => setTimeout(resolve, 750));
      }
    } finally {
      claimStatusLoading = false;
    }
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

<div class="flex min-h-screen flex-col items-center justify-center px-4 py-8">
  <div class="w-full max-w-3xl">
    <!-- Header -->
    <div class="mb-8 text-center">
      <div class="flex items-center justify-center gap-3 mb-2">
        <ShieldCheck class="size-8 text-verdigris" strokeWidth={2} aria-hidden="true" />
        <h1 class="text-3xl font-semibold text-bone">Server initialization</h1>
      </div>
      <p class="mt-1 text-sm text-lichen">
        Configure encryption for your newly connected QRDB server.
      </p>
    </div>

    <!-- Step indicator -->
    {#if currentStep !== "complete"}
      <div class="mb-8">
        <StepIndicator steps={indicatorLabels} currentIndex={currentIndex} />
      </div>
    {/if}

    <!-- Step content -->
    <section class="flex flex-col gap-4 rounded-md border border-pewter bg-basalt p-6" data-testid="server-init-step">

        <!-- ------------------------------------------------------------------ -->
        <!-- Step: barrier                                                       -->
        <!-- ------------------------------------------------------------------ -->
        {#if currentStep === "barrier"}
          {#if applyError}
            <p role="alert" class="flex items-start gap-2 rounded-md border border-wax p-3 text-sm text-bone">
              <AlertCircle class="size-4 shrink-0 text-wax" aria-hidden="true" />
              <span>{applyError}</span>
            </p>
          {/if}
          <StepGlobalBarrier onNext={handleBarrierNext} onBack={handleBarrierBack} />

        <!-- ------------------------------------------------------------------ -->
        <!-- Step: officers (shamir only)                                        -->
        <!-- ------------------------------------------------------------------ -->
        {:else if currentStep === "officers"}
          <div class="flex flex-col gap-6">
            <div class="text-center">
              <h2 class="text-2xl font-semibold text-bone">Enrol share holders</h2>
              <p class="mt-2 text-sm text-lichen">
                Each holder — a Security Officer or a key custodian — provides a
                CSR generated offline. The server's CA issues the holder
                certificate once initialization runs (next step), which you
                hand back to the holder out of band. No share exists yet:
                initialization seals one to each holder, who claims it with
                its own keys from the qrdb CLI or the desktop app.
              </p>
            </div>

            <CeremonyOfficerForms count={totalOfficers} bind:officers />

            <div class="mt-2 flex justify-between">
              <Button variant="ghost" onclick={handleOfficersBack} data-testid="officers-back-btn">
                Back
              </Button>
              <Button
                variant="primary"
                onclick={handleOfficersNext}
                disabled={!allOfficersFilled}
                data-testid="officers-next-btn"
              >
                Next
                {#if !allOfficersFilled}
                  <span class="text-xs opacity-70">({officers.length}/{totalOfficers})</span>
                {/if}
              </Button>
            </div>
          </div>

        <!-- ------------------------------------------------------------------ -->
        <!-- Step: admin credential                                             -->
        <!-- ------------------------------------------------------------------ -->
        {:else if currentStep === "admin"}
          {#if applyError}
            <p role="alert" class="flex items-start gap-2 rounded-md border border-wax p-3 text-sm text-bone" data-testid="admin-apply-error">
              <AlertCircle class="size-4 shrink-0 text-wax" aria-hidden="true" />
              <span>{applyError}</span>
            </p>
          {/if}
          <div class="mb-2 flex flex-col gap-3" data-testid="init-pins">
            <div>
              <h2 class="text-xl font-semibold text-bone">PINs</h2>
              <p class="mt-1 text-sm text-lichen">
                Initialization seals a Security Officer PIN and a user PIN,
                each at least {MIN_PIN_LENGTH} characters. The SO PIN
                authorizes sealing and other officer operations.
              </p>
            </div>
            <div class="grid grid-cols-1 gap-3 sm:grid-cols-2">
              <Field label="SO PIN">
                {#snippet control(a)}
                  <TextInput {...a} type="password" autocomplete="new-password" required
                    placeholder="SO PIN" bind:value={soPin} data-testid="so-pin-input" />
                {/snippet}
              </Field>
              <Field label="Confirm SO PIN">
                {#snippet control(a)}
                  <TextInput {...a} type="password" autocomplete="new-password" required
                    placeholder="Confirm SO PIN" bind:value={soPinConfirm} data-testid="so-pin-confirm-input" />
                {/snippet}
              </Field>
              <Field label="User PIN">
                {#snippet control(a)}
                  <TextInput {...a} type="password" autocomplete="new-password" required
                    placeholder="User PIN" bind:value={userPin} data-testid="user-pin-input" />
                {/snippet}
              </Field>
              <Field label="Confirm user PIN">
                {#snippet control(a)}
                  <TextInput {...a} type="password" autocomplete="new-password" required
                    placeholder="Confirm user PIN" bind:value={userPinConfirm} data-testid="user-pin-confirm-input" />
                {/snippet}
              </Field>
            </div>
            {#if (soPin !== "" || soPinConfirm !== "") && soPinError}
              <p role="alert" class="text-sm text-wax-fg" data-testid="so-pin-error">{soPinError}</p>
            {/if}
            {#if (userPin !== "" || userPinConfirm !== "") && userPinError}
              <p role="alert" class="text-sm text-wax-fg" data-testid="user-pin-error">{userPinError}</p>
            {/if}
          </div>
          <StepAdminCredential
            bind:mode={adminMode}
            bind:csrPem={adminCsrPem}
            bind:certPem={adminCertPem}
            bind:certPoolPem={adminCertPoolPem}
            onNext={() => void handleAdminNext()}
            onBack={handleAdminBack}
          />

        <!-- ------------------------------------------------------------------ -->
        <!-- Step: applying                                                      -->
        <!-- ------------------------------------------------------------------ -->
        {:else if currentStep === "applying"}
          <div class="flex flex-col items-center gap-6 py-8">
            <span
              class="size-10 animate-spin rounded-full border-4 border-verdigris border-r-transparent"
              role="status"
              aria-label="Initializing"
            ></span>
            <div class="text-center">
              <h2 class="text-xl font-semibold text-bone">Initializing the server</h2>
              <p class="mt-1 text-sm text-lichen">
                Applying encryption barrier configuration and issuing the
                admin certificate...
              </p>
            </div>
          </div>

        <!-- ------------------------------------------------------------------ -->
        <!-- Step: complete                                                      -->
        <!-- ------------------------------------------------------------------ -->
        {:else if currentStep === "complete"}
          <div class="flex flex-col gap-5 py-2">
            <div class="flex flex-col items-center gap-2 text-center">
              <ShieldCheck class="size-12 text-verdigris" strokeWidth={1.5} aria-hidden="true" />
              <h2 class="text-2xl font-semibold text-bone">Server initialized</h2>
            </div>

            <!-- Bootstrap admin certificate -->
            <div class="flex flex-col gap-1">
              <div class="flex items-center justify-between">
                <span class="text-sm font-medium text-bone">Admin certificate (source: {adminCredentialSource})</span>
                <div class="flex gap-1">
                  <Button variant="ghost" size="sm" icon={Copy} onclick={() => copyText(issuedAdminCertPem)} aria-label="Copy admin certificate" data-testid="copy-admin-cert-btn">
                    Copy
                  </Button>
                  <Button variant="ghost" size="sm" icon={Download} onclick={() => downloadText(issuedAdminCertPem, "admin-cert.pem")} aria-label="Download admin certificate" data-testid="download-admin-cert-btn">
                    Download
                  </Button>
                </div>
              </div>
              <textarea
                class="w-full rounded-sm border border-outline bg-felt p-2 font-mono text-xs leading-tight text-bone"
                rows={4}
                readonly
                aria-label="Admin certificate"
                value={issuedAdminCertPem}
                data-testid="admin-cert-pem-issued"
              ></textarea>
            </div>

            {#if adminKeyPath}
              <p role="alert" class="flex items-start gap-2 rounded-md border border-brass p-3 text-sm text-bone" data-testid="admin-key-saved-notice">
                <AlertTriangle class="size-5 shrink-0 text-brass" aria-hidden="true" />
                <span>
                  The generated admin private key was saved to
                  <span class="font-mono" data-testid="admin-key-path">{adminKeyPath}</span>
                  on this machine. It is returned exactly once and is never
                  shown on this page; this is dev/test/evaluation ONLY and
                  does not meet FedRAMP, HIPAA or PCI DSS 4.0.
                </span>
              </p>
            {/if}

            {#if shareCount > 0}
              <!-- -----------------------------------------------------------
                Shamir initialization: holder certificates and claim status.
                No share is ever shown here. Each holder claims its sealed
                envelope with its own keys from the qrdb CLI or the desktop app.
              ----------------------------------------------------------- -->
              <p role="status" class="flex items-start gap-2 rounded-md border border-pewter p-3 text-sm text-bone">
                <AlertTriangle class="size-5 shrink-0 text-series-3" aria-hidden="true" />
                <span>
                  The barrier has been initialized with a
                  <strong>{setupWizardStore.barrierConfig.shamirThreshold}-of-{shareCount}</strong>
                  Shamir scheme. Each holder's share is sealed to that holder.
                  Every holder now claims its envelope, exactly once, over its
                  <strong>own holder certificate</strong> from the qrdb CLI
                  (<span class="font-mono">qrdb barrier officer claim</span>) or
                  the desktop app. No share is ever displayed here.
                </span>
              </p>

              {#if issuedHolders.length > 0}
                <section class="flex flex-col gap-2" aria-labelledby="holder-certs-heading">
                  <h3 id="holder-certs-heading" class="text-sm font-medium text-bone">Holder certificates</h3>
                  <ul class="flex flex-col gap-2">
                    {#each issuedHolders as holder (holder.username)}
                      <li class="flex flex-col gap-2 rounded-md border border-pewter bg-felt p-3">
                        <div class="flex items-center justify-between">
                          <span class="font-mono text-sm text-bone">{holder.username} ({holder.role})</span>
                          <div class="flex gap-1">
                            <IconButton icon={Copy} size="sm" label={`Copy ${holder.username}'s certificate`} onclick={() => copyText(holder.certPem)} data-testid={`copy-holder-cert-${holder.username}`} />
                            <IconButton icon={Download} size="sm" label={`Download ${holder.username}'s certificate`} onclick={() => downloadText(holder.certPem, `holder-${holder.username}-cert.pem`)} data-testid={`download-holder-cert-${holder.username}`} />
                          </div>
                        </div>
                        <textarea
                          class="w-full rounded-sm border border-outline bg-basalt p-2 font-mono text-xs leading-tight text-bone"
                          rows={3}
                          readonly
                          aria-label={`${holder.username}'s certificate`}
                          value={holder.certPem}
                          data-testid={`holder-cert-${holder.username}`}
                        ></textarea>
                      </li>
                    {/each}
                  </ul>
                </section>
              {/if}

              <!-- Officer claim status table -->
              <div class="flex flex-col gap-2">
                <div class="flex items-center justify-between">
                  <span class="text-sm font-medium text-bone">
                    Holder claim status ({officerStatuses.filter((o) => o.claimedAt).length}/{shareCount} claimed)
                  </span>
                  <Button
                    variant="ghost"
                    size="sm"
                    icon={RefreshCw}
                    busy={claimStatusLoading}
                    onclick={() => void refreshClaimStatus()}
                    aria-label="Refresh claim status"
                  >
                    Refresh
                  </Button>
                </div>

                {#if officerStatuses.length === 0}
                  <p class="rounded-md border border-pewter p-4 text-center text-sm text-lichen">
                    {claimStatusLoading ? "Loading..." : "No holder status available. Ensure the holders are enrolled and refresh."}
                  </p>
                {:else}
                  <Table
                    columns={claimColumns}
                    rows={officerStatuses}
                    rowkey={(o) => String(o.shareIndex)}
                    caption="Holder claim status"
                    data-testid="officer-claim-status-table"
                  >
                    {#snippet cell(officer, col)}
                      {#if col.id === "status"}
                        <StatusDot
                          tone={officer.claimedAt ? "ok" : "warn"}
                          label={officer.claimedAt ? "Claimed" : "Pending"}
                        />
                      {:else if col.id === "enrolledAt"}
                        {new Date(officer.enrolledAt).toLocaleDateString()}
                      {:else}
                        {String((officer as unknown as Record<string, unknown>)[col.id] ?? "")}
                      {/if}
                    {/snippet}
                  </Table>
                {/if}
              </div>

              <div class="flex flex-col gap-2 text-sm text-lichen">
                <p>
                  <strong>Next steps:</strong> Give each holder its issued
                  certificate and have it claim its envelope from the qrdb CLI
                  or the desktop app.
                </p>
                <p>
                  An unclaimed envelope is destroyed when its time-to-live
                  expires (24 hours by default); a holder that misses the
                  window needs a rekey.
                </p>
              </div>
            {:else}
              <p class="text-center text-sm text-lichen">
                The encryption barrier has been configured successfully.
                Your server is ready to use.
              </p>
            {/if}

            <Button
              variant="primary"
              class="w-full"
              onclick={onComplete}
              data-testid="open-database-btn"
            >
              Open database
            </Button>
          </div>
        {/if}

    </section>
  </div>
</div>
