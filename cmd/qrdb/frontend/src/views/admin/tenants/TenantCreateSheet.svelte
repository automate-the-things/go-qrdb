<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  TenantCreateSheet: creates a tenant with its first admin's login
  credential, or not at all. The admin brings a CSR (signed by the tenant's
  CA) or a certificate of their own; the result shows the admin's
  certificate once. The page never asks for, shows or stores a private key.
-->
<script lang="ts">
  import type {
    Client,
    CreateTenantRequest,
    TenantAdminCredential,
    TenantIsolationType,
  } from "@qrdb/sdk";
  import { untrack } from "svelte";
  import { CheckCircle, Download } from "@lucide/svelte";
  import { showToast } from "$stores/toast.svelte.ts";
  import { Button, Field, Select, Sheet, TextInput, Toggle } from "../../../components/ui/index.ts";
  import type { Option } from "../../../components/ui/index.ts";
  import { TEXTAREA } from "../../../components/database/settings-validation.ts";
  import { errorText } from "../tenantDefault.ts";
  import { downloadPem } from "./tenant-sheets.ts";

  let {
    client,
    open,
    onclose,
    oncreated,
  }: { client: Client; open: boolean; onclose: () => void; oncreated: () => void } = $props();

  const isolationOptions: Option<TenantIsolationType>[] = [
    { value: "prefix", label: "prefix — namespace prefix only" },
    { value: "barrier", label: "barrier — namespace prefix + encryption barrier" },
    { value: "volume", label: "volume — dedicated data volume (+ barrier)" },
    { value: "raft", label: "raft — dedicated Raft group per database" },
  ];

  const isolationHints: Record<TenantIsolationType, string> = {
    prefix: "Shared-store namespace key prefix only. No extra crypto layer.",
    barrier:
      "Namespace prefix plus a per-tenant encryption barrier. Requires a daemon volume pool.",
    volume:
      "Dedicated filesystem data root per tenant. Dedicated-storage tier; requires a daemon volume pool.",
    raft: "Dedicated Raft group per database on a dedicated data root. Replicas are placed across cluster nodes (RF configurable).",
  };

  let id = $state("");
  let name = $state("");
  // Prefix isolation works without a configured volume pool.
  let isolationType = $state<TenantIsolationType>("prefix");
  let barrierAutoUnseal = $state(false);
  let volumePool = $state("");
  let poolNames: string[] = $state([]);
  let poolsRequested = false;
  let adminUsername = $state("");
  let credentialKind = $state<"csr" | "cert">("csr");
  let csrPem = $state("");
  let certPem = $state("");
  let chainPem = $state("");
  let trustAnchorsPem = $state("");
  let busy = $state(false);
  let errors = $state({ id: "", name: "", admin: "", credential: "" });
  let created: { tenantId: string; admin: TenantAdminCredential } | null = $state(null);
  // Identity of the open form: reopening starts a new one, and a create
  // that answers for an older one does not overwrite it.
  let session = 0;

  const dedicated = $derived(isolationType !== "prefix");
  const poolEligible = $derived(isolationType === "volume" || isolationType === "raft");
  const poolOptions = $derived<Option[]>(
    poolNames.length > 0
      ? [{ value: "", label: "Default pool" }, ...poolNames.map((n) => ({ value: n, label: n }))]
      : [],
  );

  // Every opening starts from an empty form and re-reads the pool catalog.
  $effect(() => {
    if (open) untrack(reset);
  });

  // A pool applies only to volume and raft tenants: never send a stale one.
  $effect(() => {
    if (!poolEligible && volumePool !== "") volumePool = "";
  });

  $effect(() => {
    if (open && poolEligible && !poolsRequested) {
      poolsRequested = true;
      void loadPools();
    }
  });

  function reset(): void {
    session += 1;
    id = "";
    name = "";
    isolationType = "prefix";
    barrierAutoUnseal = false;
    volumePool = "";
    poolsRequested = false;
    adminUsername = "";
    credentialKind = "csr";
    csrPem = certPem = chainPem = trustAnchorsPem = "";
    errors = { id: "", name: "", admin: "", credential: "" };
    created = null;
  }

  /** The pool catalog's names; none (or a failed list) keeps the field free text. */
  async function loadPools(): Promise<void> {
    try {
      const resp = await client.volumePools.list();
      poolNames = (resp.pools ?? []).map((p) => p.name).sort();
    } catch {
      poolNames = [];
    }
  }

  function validate(): boolean {
    errors = {
      id: id.trim() === "" ? "Enter the tenant ID." : "",
      name: name.trim() === "" ? "Enter the tenant name." : "",
      admin: adminUsername.trim() === "" ? "Enter the first admin's username." : "",
      credential:
        credentialKind === "csr" && csrPem.trim() === ""
          ? "Paste the admin's CSR."
          : credentialKind === "cert" && certPem.trim() === ""
            ? "Paste the admin's certificate."
            : "",
    };
    if (errors.id !== "" || errors.name !== "") {
      showToast("error", "Tenant ID and Name are required.");
    } else if (errors.admin !== "") {
      showToast("error", "Admin username is required.");
    } else if (errors.credential !== "") {
      showToast(
        "error",
        credentialKind === "csr" ? "Admin CSR is required." : "Admin certificate is required.",
      );
    }
    return !Object.values(errors).some(Boolean);
  }

  async function submit(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    if (busy || !validate()) return;
    const mine = session;
    busy = true;
    try {
      const req: CreateTenantRequest = {
        id: id.trim(),
        name: name.trim(),
        isolationType,
        adminUsername: adminUsername.trim(),
        // Exactly one of adminCsrPem / adminCertPem.
        ...(credentialKind === "csr"
          ? { adminCsrPem: csrPem.trim() }
          : {
              adminCertPem: certPem.trim(),
              ...(chainPem.trim() === "" ? {} : { adminChainPem: chainPem.trim() }),
            }),
        ...(trustAnchorsPem.trim() === "" ? {} : { trustAnchorsPem: trustAnchorsPem.trim() }),
        ...(dedicated && barrierAutoUnseal ? { barrierAutoUnseal: true } : {}),
        ...(poolEligible && volumePool.trim() !== "" ? { volumePool: volumePool.trim() } : {}),
      };
      const resp = await client.tenants.create(req);
      showToast("success", `Tenant "${name.trim()}" created.`);
      if (mine === session) created = { tenantId: resp.tenant.id, admin: resp.admin };
      oncreated();
    } catch (err: unknown) {
      showToast("error", errorText(err, "Failed to create tenant"));
    } finally {
      busy = false;
    }
  }
</script>

<Sheet
  {open}
  title="Create Tenant"
  description="A tenant is created with its first admin's login credential, or not at all."
  {onclose}
  data-testid="tenant-create-sheet"
>
  {#if created}
    {@const c = created}
    <div class="flex flex-col gap-4" data-testid="create-tenant-admin-result">
      <div class="flex items-center gap-3">
        <CheckCircle class="size-6 text-verdigris" aria-hidden="true" />
        <h3 class="text-base font-semibold text-bone">Tenant created</h3>
      </div>
      <p class="text-sm text-lichen">
        Tenant <span class="font-mono text-bone">{c.tenantId}</span> was created with admin
        <span class="font-mono text-bone">{c.admin.username}</span>.
        {#if c.admin.awaitsBarrierInit}
          This tenant keeps its identity records behind its own barrier; the admin's account is
          created once the admin initializes it with this certificate.
        {/if}
      </p>
      <Field
        label="Admin certificate"
        hint="Shown once. The admin keeps its key; it never leaves their machine."
      >
        {#snippet control(a)}
          <textarea
            {...a}
            class={TEXTAREA}
            rows="8"
            readonly
            value={c.admin.certPem}
            data-testid="create-tenant-admin-cert-result"></textarea>
        {/snippet}
      </Field>
      <div>
        <Button
          icon={Download}
          onclick={() => downloadPem(`${c.admin.username}.crt`, c.admin.certPem)}
          data-testid="create-tenant-admin-cert-download">Download certificate</Button
        >
      </div>
    </div>
  {:else}
    <form
      id="tenant-create-form"
      novalidate
      class="flex flex-col gap-3"
      onsubmit={(e) => void submit(e)}
    >
      <Field id="tenant-id" label="Tenant ID" required error={errors.id}>
        {#snippet control(a)}
          <TextInput
            {...a}
            mono
            placeholder="acme-corp"
            bind:value={id}
            data-testid="create-tenant-id"
          />
        {/snippet}
      </Field>
      <Field id="tenant-name" label="Tenant Name" required error={errors.name}>
        {#snippet control(a)}
          <TextInput
            {...a}
            placeholder="Acme Corporation"
            bind:value={name}
            data-testid="create-tenant-name"
          />
        {/snippet}
      </Field>
      <Field id="tenant-isolation" label="Isolation" hint={isolationHints[isolationType]}>
        {#snippet control(a)}
          <Select
            {...a}
            bind:value={isolationType}
            options={isolationOptions}
            data-testid="create-tenant-isolation-select"
          />
        {/snippet}
      </Field>
      {#if poolEligible}
        <Field
          id="tenant-volume-pool"
          label="Volume pool"
          hint="Leave empty to use the tenant's default pool (the first of its allowed pools)."
        >
          {#snippet control(a)}
            {#if poolOptions.length > 0}
              <Select
                {...a}
                bind:value={volumePool}
                options={poolOptions}
                data-testid="create-tenant-volume-pool"
              />
            {:else}
              <TextInput
                {...a}
                mono
                placeholder="fast"
                bind:value={volumePool}
                data-testid="create-tenant-volume-pool"
              />
            {/if}
          {/snippet}
        </Field>
      {/if}
      {#if dedicated}
        <Toggle
          id="tenant-barrier-auto-unseal"
          bind:checked={barrierAutoUnseal}
          label="System-managed barrier auto-unseal"
          hint="Entitlement-gated. Leave off for the self-managed mode, where the tenant admin holds the key."
          data-testid="create-tenant-barrier-auto-unseal"
        />
      {/if}

      <h3 class="pt-2 text-sm font-semibold text-bone">First admin</h3>
      <Field id="tenant-admin-username" label="Admin username" required error={errors.admin}>
        {#snippet control(a)}
          <TextInput
            {...a}
            placeholder="admin"
            bind:value={adminUsername}
            data-testid="create-tenant-admin-username"
          />
        {/snippet}
      </Field>
      <div class="flex gap-2" role="group" aria-label="Admin credential">
        <Button
          variant={credentialKind === "csr" ? "secondary" : "ghost"}
          aria-pressed={credentialKind === "csr"}
          onclick={() => (credentialKind = "csr")}
          data-testid="create-tenant-admin-kind-csr">CSR (server-signed)</Button
        >
        <Button
          variant={credentialKind === "cert" ? "secondary" : "ghost"}
          aria-pressed={credentialKind === "cert"}
          onclick={() => (credentialKind = "cert")}
          data-testid="create-tenant-admin-kind-cert">Bring your own certificate</Button
        >
      </div>
      {#if credentialKind === "csr"}
        <Field
          label="Admin CSR"
          hint="Signed by the tenant's own CA. The admin keeps its key; it never leaves their machine."
          error={errors.credential}
        >
          {#snippet control(a)}
            <textarea
              {...a}
              class={TEXTAREA}
              rows="4"
              placeholder="-----BEGIN CERTIFICATE REQUEST-----"
              bind:value={csrPem}
              data-testid="create-tenant-admin-csr"></textarea>
          {/snippet}
        </Field>
      {:else}
        <Field label="Admin certificate" error={errors.credential}>
          {#snippet control(a)}
            <textarea
              {...a}
              class={TEXTAREA}
              rows="4"
              placeholder="-----BEGIN CERTIFICATE-----"
              bind:value={certPem}
              data-testid="create-tenant-admin-cert"></textarea>
          {/snippet}
        </Field>
        <Field label="Admin chain" hint="Optional intermediate certificates.">
          {#snippet control(a)}
            <textarea
              {...a}
              class={TEXTAREA}
              rows="3"
              bind:value={chainPem}
              data-testid="create-tenant-admin-chain"></textarea>
          {/snippet}
        </Field>
      {/if}
      <Field
        label="Trust anchors"
        hint="Optional CA certificates, so bring-your-own certificates they issue can be enrolled later."
      >
        {#snippet control(a)}
          <textarea
            {...a}
            class={TEXTAREA}
            rows="3"
            bind:value={trustAnchorsPem}
            data-testid="create-tenant-trust-anchors"></textarea>
        {/snippet}
      </Field>
    </form>
  {/if}

  {#snippet footer()}
    <div class="flex w-full justify-end gap-2">
      {#if created}
        <Button variant="primary" onclick={onclose} data-testid="create-tenant-admin-result-done"
          >Done</Button
        >
      {:else}
        <Button variant="ghost" onclick={onclose} data-testid="create-tenant-cancel">Cancel</Button>
        <Button
          variant="primary"
          type="submit"
          form="tenant-create-form"
          {busy}
          data-testid="create-tenant-submit">Create</Button
        >
      {/if}
    </div>
  {/snippet}
</Sheet>
