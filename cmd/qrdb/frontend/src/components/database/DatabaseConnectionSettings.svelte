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

  DatabaseConnectionSettings.svelte
  =================================
  The server a remote database connects to and the TLS files it presents.
-->
<script lang="ts">
  import type { Client, DatabaseConnectionConfig, DatabaseInfo } from "@qrdb/sdk";
  import { showToast } from "../../stores/toast.svelte.ts";
  import { Field, Select, TextInput } from "../ui/index.ts";
  import type { Option } from "../ui/index.ts";
  import SettingsSection from "./SettingsSection.svelte";
  import { errorMessage, isHostPort, isHttpUrl, type Outcome } from "./settings-validation.ts";

  let {
    client,
    database,
    onUpdated,
  }: {
    client: Client;
    database: DatabaseInfo;
    onUpdated: (db: DatabaseInfo) => void;
  } = $props();

  const TRANSPORTS: readonly Option[] = [
    { value: "grpc", label: "gRPC" },
    { value: "rest", label: "REST" },
    { value: "quic", label: "QUIC" },
    { value: "unix", label: "Unix socket" },
  ];

  let transport: string = $state("grpc");
  let address: string = $state("");
  let caFile: string = $state("");
  let certFile: string = $state("");
  let keyFile: string = $state("");
  let saving = $state(false);
  let outcome: Outcome = $state(null);

  let loadedFor: string | null = null;
  $effect(() => {
    if (database.name !== loadedFor) {
      loadedFor = database.name;
      const c = database.connection;
      transport = c?.transport || "grpc";
      address = c?.address ?? "";
      caFile = c?.caFile ?? "";
      certFile = c?.certFile ?? "";
      keyFile = c?.keyFile ?? "";
      outcome = null;
    }
  });

  let placeholder = $derived(
    transport === "unix" ? "/run/qrdb/qrdb.sock" : transport === "rest" ? "https://db.example.com" : "db.example.com:9090",
  );

  let error = $derived.by((): string => {
    const addr = address.trim();
    if (addr === "") return "Address is required.";
    if (transport === "rest") {
      if (!isHttpUrl(addr)) return "Address must be an http:// or https:// URL.";
    } else if (transport !== "unix" && !isHostPort(addr)) {
      return "Address must be host:port.";
    }
    if ((certFile.trim() === "") !== (keyFile.trim() === "")) {
      return "Client certificate and key files must be set together.";
    }
    return "";
  });

  async function save(): Promise<void> {
    outcome = null;
    const connection: DatabaseConnectionConfig = {
      transport,
      address: address.trim(),
      ...(caFile.trim() === "" ? {} : { caFile: caFile.trim() }),
      ...(certFile.trim() === "" ? {} : { certFile: certFile.trim() }),
      ...(keyFile.trim() === "" ? {} : { keyFile: keyFile.trim() }),
    };
    try {
      saving = true;
      onUpdated(await client.database.updateConnection(database.name, connection));
      outcome = { kind: "success", message: "Connection configuration saved." };
      showToast("success", "Connection configuration saved");
    } catch (err: unknown) {
      const msg = errorMessage(err, "Failed to update connection configuration");
      outcome = { kind: "error", message: msg };
      showToast("error", msg);
    } finally {
      saving = false;
    }
  }
</script>

<SettingsSection
  testid="db-settings-connection"
  title="Remote connection"
  description="The server this database connects to and the TLS files it presents."
  saveLabel="Save connection"
  {error}
  {saving}
  {outcome}
  onsave={save}
>
  <div class="grid grid-cols-1 gap-3 md:grid-cols-2">
    <Field label="Transport">
      {#snippet control(a)}<Select {...a} size="sm" options={TRANSPORTS} bind:value={transport} disabled={saving} />{/snippet}
    </Field>
    <Field label="Address">
      {#snippet control(a)}<TextInput {...a} size="sm" mono {placeholder} bind:value={address} disabled={saving} />{/snippet}
    </Field>
    <Field label="CA file">
      {#snippet control(a)}<TextInput {...a} size="sm" mono bind:value={caFile} disabled={saving} />{/snippet}
    </Field>
    <Field label="Client certificate file">
      {#snippet control(a)}<TextInput {...a} size="sm" mono bind:value={certFile} disabled={saving} />{/snippet}
    </Field>
    <Field label="Client key file">
      {#snippet control(a)}<TextInput {...a} size="sm" mono bind:value={keyFile} disabled={saving} />{/snippet}
    </Field>
  </div>
</SettingsSection>
