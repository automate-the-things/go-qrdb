<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  TenantCreateSheet: create a tenant with its first admin's login credential
  (a CSR the tenant CA signs, or a bring-your-own certificate). The admin's
  certificate is shown once; no key ever passes through here.
  Deep link: #/access/tenants?sheet=new.
-->
<script lang="ts">
  import type { Client, CreateTenantRequest, TenantAdminCredential, TenantIsolationType } from "@qrdb/sdk";
  import { CheckCircle, Download } from "@lucide/svelte";
  import { Button, Field, Select, Sheet, TextInput, Toggle, type Option } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { errorText } from "../../tenantDefault.ts";
  import PemInput from "../PemInput.svelte";

  let { client, onclose, oncreated }: { client: Client; onclose: () => void; oncreated: () => void } = $props();

  const isolationOptions: Option<TenantIsolationType>[] = [
    { value: "prefix", label: "Prefix: a namespace prefix only" },
    { value: "barrier", label: "Barrier: a namespace prefix and an encryption barrier" },
    { value: "volume", label: "Volume: a dedicated data volume and a barrier" },
    { value: "raft", label: "Raft: a dedicated Raft group per database" },
  ];

  const isolationHints: Record<TenantIsolationType, string> = {
    prefix: "A key prefix in the shared store. No extra crypto layer.",
    barrier: "A key prefix and a per-tenant encryption barrier. Needs a daemon volume pool.",
    volume: "A dedicated data root per tenant. Needs a daemon volume pool.",
    raft: "A dedicated Raft group per database on a dedicated data root; replicas are placed across cluster nodes.",
  };

  let open = $state(true);
  let id = $state("");
  let name = $state("");
  // Prefix isolation works without a configured volume pool.
  let isolationType = $state<TenantIsolationType>("prefix");
  let barrierAutoUnseal = $state(false);
  let volumePool = $state("");
  let poolOptions: Option[] = $state([]);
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

  const dedicated = $derived(isolationType !== "prefix");
  const poolEligible = $derived(isolationType === "volume" || isolationType === "raft");

  // A pool applies only to volume and raft tenants: never send a stale one.
  $effect(() => {
    if (!poolEligible && volumePool !== "") volumePool = "";
  });

  $effect(() => {
    if (poolEligible && !poolsRequested) {
      poolsRequested = true;
      void loadPools();
    }
  });

  /** The pool catalog's names; none (or a failed list) keeps the field free text. */
  async function loadPools(): Promise<void> {
    try {
      const resp = await client.volumePools.list();
      const names = (resp.pools ?? []).map((p) => p.name).sort();
      poolOptions = names.length > 0 ? [{ value: "", label: "Default pool" }, ...names.map((n) => ({ value: n, label: n }))] : [];
    } catch {
      poolOptions = [];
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
    return !Object.values(errors).some(Boolean);
  }

  async function submit(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    if (!validate()) {
      showToast("error", "Fill in the required fields to create the tenant.");
      return;
    }
    busy = true;
    try {
      const req: CreateTenantRequest = {
        id: id.trim(),
        name: name.trim(),
        isolationType,
        adminUsername: adminUsername.trim(),
        ...(credentialKind === "csr"
          ? { adminCsrPem: csrPem.trim() }
          : { adminCertPem: certPem.trim(), ...(chainPem.trim() === "" ? {} : { adminChainPem: chainPem.trim() }) }),
        ...(trustAnchorsPem.trim() === "" ? {} : { trustAnchorsPem: trustAnchorsPem.trim() }),
        ...(dedicated && barrierAutoUnseal ? { barrierAutoUnseal: true } : {}),
        ...(poolEligible && volumePool.trim() !== "" ? { volumePool: volumePool.trim() } : {}),
      };
      const resp = await client.tenants.create(req);
      showToast("success", `Created tenant ${name.trim()}`);
      created = { tenantId: resp.tenant.id, admin: resp.admin };
      oncreated();
    } catch (err: unknown) {
      showToast("error", errorText(err, "Failed to create tenant"));
    } finally {
      busy = false;
    }
  }

  function download(): void {
    if (created === null) return;
    const blob = new Blob([created.admin.certPem], { type: "application/x-pem-file" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = `${created.admin.username}.crt`;
    a.click();
    URL.revokeObjectURL(url);
  }

  function close(): void {
    open = false;
    onclose();
  }
</script>

<Sheet
  bind:open
  title="Create tenant"
  description="A tenant is created with its first admin's login credential, or not at all."
  onclose={close}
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
          This tenant keeps its identity records behind its own barrier; the admin's account is created once
          the admin initializes it with this certificate.
        {/if}
      </p>
      <Field label="Admin certificate" hint="Shown once. The admin keeps its own key.">
        {#snippet control(a)}
          <PemInput {...a} rows={8} readonly value={c.admin.certPem} data-testid="create-tenant-admin-cert-result" />
        {/snippet}
      </Field>
      <div>
        <Button icon={Download} onclick={download} data-testid="create-tenant-admin-cert-download">Download certificate</Button>
      </div>
    </div>
  {:else}
    <form id="tenant-create-form" novalidate class="flex flex-col gap-3" onsubmit={(e) => void submit(e)}>
      <Field id="tenant-id" label="Tenant ID" required error={errors.id}>
        {#snippet control(a)}
          <TextInput {...a} mono placeholder="acme-corp" bind:value={id} data-testid="create-tenant-id" />
        {/snippet}
      </Field>
      <Field id="tenant-name" label="Name" required error={errors.name}>
        {#snippet control(a)}
          <TextInput {...a} placeholder="Acme Corporation" bind:value={name} data-testid="create-tenant-name" />
        {/snippet}
      </Field>
      <Field id="tenant-isolation" label="Isolation" hint={isolationHints[isolationType]}>
        {#snippet control(a)}
          <Select {...a} bind:value={isolationType} options={isolationOptions} data-testid="create-tenant-isolation-select" />
        {/snippet}
      </Field>
      {#if poolEligible}
        <Field id="tenant-volume-pool" label="Volume pool" hint="Leave empty to use the tenant's default pool.">
          {#snippet control(a)}
            {#if poolOptions.length > 0}
              <Select {...a} bind:value={volumePool} options={poolOptions} data-testid="create-tenant-volume-pool" />
            {:else}
              <TextInput {...a} mono placeholder="fast" bind:value={volumePool} data-testid="create-tenant-volume-pool" />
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
          <TextInput {...a} placeholder="admin" bind:value={adminUsername} data-testid="create-tenant-admin-username" />
        {/snippet}
      </Field>
      <div class="flex gap-2" role="group" aria-label="Admin credential">
        <Button
          variant={credentialKind === "csr" ? "secondary" : "ghost"}
          aria-pressed={credentialKind === "csr"}
          onclick={() => (credentialKind = "csr")}
          data-testid="create-tenant-admin-kind-csr"
        >
          CSR (server-signed)
        </Button>
        <Button
          variant={credentialKind === "cert" ? "secondary" : "ghost"}
          aria-pressed={credentialKind === "cert"}
          onclick={() => (credentialKind = "cert")}
          data-testid="create-tenant-admin-kind-cert"
        >
          Bring your own certificate
        </Button>
      </div>
      {#if credentialKind === "csr"}
        <Field label="Admin CSR" hint="Signed by the tenant's own CA; the admin's key never leaves their machine." error={errors.credential}>
          {#snippet control(a)}
            <PemInput {...a} rows={4} placeholder="-----BEGIN CERTIFICATE REQUEST-----" bind:value={csrPem} data-testid="create-tenant-admin-csr" />
          {/snippet}
        </Field>
      {:else}
        <Field label="Admin certificate" error={errors.credential}>
          {#snippet control(a)}
            <PemInput {...a} rows={4} placeholder="-----BEGIN CERTIFICATE-----" bind:value={certPem} data-testid="create-tenant-admin-cert" />
          {/snippet}
        </Field>
        <Field label="Admin chain" hint="Optional intermediate certificates">
          {#snippet control(a)}
            <PemInput {...a} rows={3} bind:value={chainPem} data-testid="create-tenant-admin-chain" />
          {/snippet}
        </Field>
      {/if}
      <Field label="Trust anchors" hint="Optional CA certificates, so bring-your-own certificates they issue can be enrolled later">
        {#snippet control(a)}
          <PemInput {...a} rows={3} bind:value={trustAnchorsPem} data-testid="create-tenant-trust-anchors" />
        {/snippet}
      </Field>
    </form>
  {/if}

  {#snippet footer()}
    <div class="flex w-full justify-end gap-2">
      {#if created}
        <Button variant="primary" onclick={close} data-testid="create-tenant-admin-result-done">Done</Button>
      {:else}
        <Button variant="ghost" onclick={close} data-testid="create-tenant-cancel">Cancel</Button>
        <Button variant="primary" type="submit" form="tenant-create-form" {busy} data-testid="create-tenant-submit">Create</Button>
      {/if}
    </div>
  {/snippet}
</Sheet>
