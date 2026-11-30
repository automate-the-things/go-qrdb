<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  AddServerForm: the connection manager's "Connect to server" section. Saves
  an external profile, connects it, and hands the state to the page.
-->
<script lang="ts">
  import type { Client } from "@qrdb/sdk";
  import { AlertCircle } from "@lucide/svelte";
  import { Button, Field, Select, TextInput } from "../ui/index.ts";
  import {
    connectProfile,
    saveProfile,
    setActiveProfile,
  } from "$stores/connection-manager.svelte.ts";
  import type {
    ConnectionProfile,
    ConnectionState,
    ExternalConnectionConfig,
  } from "$stores/connection-manager.svelte.ts";

  let {
    client,
    onConnect,
    onclose,
  }: {
    client: Client;
    onConnect: (state: ConnectionState) => void;
    onclose: () => void;
  } = $props();

  type Transport = "rest" | "grpc" | "quic" | "unix" | "mcp";

  const defaultAddresses: Readonly<Record<Transport, string>> = {
    rest: "https://localhost:63002",
    grpc: "localhost:63003",
    quic: "localhost:63004",
    unix: "/var/run/qrdbd/qrdbd.sock",
    mcp: "https://localhost:63005/mcp",
  } as const;

  const transportOptions = [
    { value: "grpc", label: "gRPC" },
    { value: "rest", label: "REST (HTTP/2)" },
    { value: "quic", label: "QUIC" },
    { value: "unix", label: "Unix socket" },
    { value: "mcp", label: "MCP" },
  ] as const;

  let name = $state("Remote Server");
  let transport: string = $state("grpc");
  let address = $state(defaultAddresses.grpc);
  let caFile = $state("");
  let certFile = $state("");
  let keyFile = $state("");
  let submitting = $state(false);
  let error = $state("");

  // Keep the address in step with the transport.
  $effect(() => {
    address = defaultAddresses[transport as Transport];
  });

  async function handleAdd(): Promise<void> {
    error = "";
    submitting = true;
    try {
      const profile: ConnectionProfile = {
        id: crypto.randomUUID(),
        name: name.trim() || "Remote Server",
        type: "external",
        external: {
          transport: transport as Transport,
          address: address.trim(),
          ...(caFile.trim() ? { caFile: caFile.trim() } : {}),
          ...(certFile.trim() ? { certFile: certFile.trim() } : {}),
          ...(keyFile.trim() ? { keyFile: keyFile.trim() } : {}),
        } satisfies ExternalConnectionConfig,
        createdAt: new Date().toISOString(),
      };
      await saveProfile(client, profile);
      onclose();
      const state = await connectProfile(client, profile.id);
      if (state.status === "connected" || state.status === "needs-init" || state.status === "sealed") {
        if (state.status === "connected") await setActiveProfile(client, profile.id);
        onConnect(state);
      }
    } catch (err: unknown) {
      error = err instanceof Error ? err.message : "Failed to connect to server";
    } finally {
      submitting = false;
    }
  }
</script>

<section
  class="mx-auto mt-6 flex w-full max-w-lg flex-col gap-4 rounded-md border border-pewter bg-basalt p-6"
  aria-labelledby="add-server-heading"
  data-testid="add-server-form"
>
  <div>
    <h2 id="add-server-heading" class="text-lg font-semibold text-bone">Connect to server</h2>
    <p class="mt-1 text-sm text-lichen">Connect to a remote QRDB daemon.</p>
  </div>

  <Field label="Name" id="ext-name">
    {#snippet control(a)}
      <TextInput {...a} placeholder="Remote Server" bind:value={name} disabled={submitting} />
    {/snippet}
  </Field>

  <div class="grid grid-cols-2 gap-4">
    <Field label="Transport" id="ext-transport">
      {#snippet control(a)}
        <Select {...a} options={transportOptions} bind:value={transport} disabled={submitting} />
      {/snippet}
    </Field>
    <Field label="Address" id="ext-address">
      {#snippet control(a)}
        <TextInput
          {...a}
          mono
          placeholder={defaultAddresses[transport as Transport]}
          bind:value={address}
          disabled={submitting}
        />
      {/snippet}
    </Field>
  </div>

  <details class="rounded-md border border-pewter px-3 py-2">
    <summary class="cursor-pointer text-sm font-medium text-bone">
      TLS and mTLS options <span class="font-normal text-lichen">(optional)</span>
    </summary>
    <div class="mt-3 flex flex-col gap-3">
      <Field label="CA certificate file" id="ext-ca">
        {#snippet control(a)}
          <TextInput {...a} mono size="sm" placeholder="/path/to/ca.pem" bind:value={caFile} disabled={submitting} />
        {/snippet}
      </Field>
      <Field label="Client certificate file" id="ext-cert">
        {#snippet control(a)}
          <TextInput {...a} mono size="sm" placeholder="/path/to/client.pem" bind:value={certFile} disabled={submitting} />
        {/snippet}
      </Field>
      <Field label="Client key file" id="ext-key">
        {#snippet control(a)}
          <TextInput {...a} mono size="sm" placeholder="/path/to/client-key.pem" bind:value={keyFile} disabled={submitting} />
        {/snippet}
      </Field>
    </div>
  </details>

  {#if error}
    <p role="alert" class="flex items-start gap-2 rounded-md border border-wax p-3 text-sm text-bone">
      <AlertCircle class="size-4 shrink-0 text-wax" aria-hidden="true" />
      <span>{error}</span>
    </p>
  {/if}

  <div class="mt-2 flex justify-end gap-2">
    <Button variant="ghost" onclick={onclose} disabled={submitting}>Cancel</Button>
    <Button variant="primary" busy={submitting} onclick={handleAdd} disabled={address.trim() === ""}>
      Connect
    </Button>
  </div>
</section>
