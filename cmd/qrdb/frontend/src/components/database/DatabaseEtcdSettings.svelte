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

  DatabaseEtcdSettings.svelte
  ===========================
  The database's etcd v3 wire protocol listener: on or off, the address it
  binds and the client URLs it advertises.
-->
<script lang="ts">
  import type { Client, DatabaseEtcdProtocolInfo, DatabaseInfo } from "@qrdb/sdk";
  import { showToast } from "../../stores/toast.svelte.ts";
  import { Field, TextInput, Toggle } from "../ui/index.ts";
  import SettingsSection from "./SettingsSection.svelte";
  import { errorMessage, isHostPort, isHttpUrl, splitList, type Outcome } from "./settings-validation.ts";

  let {
    client,
    database,
    onUpdated,
  }: {
    client: Client;
    database: DatabaseInfo;
    onUpdated: (db: DatabaseInfo) => void;
  } = $props();

  let enabled = $state(false);
  let listenAddr = $state("");
  let advertise = $state("");
  let saving = $state(false);
  let outcome: Outcome = $state(null);

  let loadedFor: string | null = null;
  $effect(() => {
    if (database.name !== loadedFor) {
      loadedFor = database.name;
      const e = database.protocol?.etcd;
      enabled = e?.enabled ?? false;
      listenAddr = e?.listenAddr ?? "";
      advertise = (e?.advertiseClientUrls ?? []).join(", ");
      outcome = null;
    }
  });

  let error = $derived.by((): string => {
    if (!enabled) return "";
    const addr = listenAddr.trim();
    if (addr === "") return "Listen address is required.";
    if (!isHostPort(addr)) return "Listen address must be host:port.";
    if (splitList(advertise).some((u) => !isHttpUrl(u))) return "Each advertised client URL must be an http:// or https:// URL.";
    return "";
  });

  async function save(): Promise<void> {
    outcome = null;
    const urls = splitList(advertise);
    const etcd: DatabaseEtcdProtocolInfo = {
      enabled,
      listenAddr: enabled ? listenAddr.trim() : "",
      ...(enabled && urls.length > 0 ? { advertiseClientUrls: urls } : {}),
    };
    try {
      saving = true;
      onUpdated(await client.database.updateEtcd(database.name, etcd));
      const msg = enabled ? "etcd listener saved." : "etcd listener turned off.";
      outcome = { kind: "success", message: msg };
      showToast("success", msg);
    } catch (err: unknown) {
      const msg = errorMessage(err, "Failed to update the etcd listener");
      outcome = { kind: "error", message: msg };
      showToast("error", msg);
    } finally {
      saving = false;
    }
  }
</script>

<SettingsSection
  testid="db-settings-etcd"
  title="etcd listener"
  description="Serve this database over the etcd v3 wire protocol."
  saveLabel="Save etcd listener"
  {error}
  {saving}
  {outcome}
  onsave={save}
>
  <Toggle label="etcd v3 protocol" bind:checked={enabled} disabled={saving} data-testid="db-settings-etcd-enabled" />
  {#if enabled}
    <div class="grid grid-cols-1 gap-3 md:grid-cols-2">
      <Field label="Listen address">
        {#snippet control(a)}<TextInput {...a} size="sm" mono placeholder="0.0.0.0:2379" bind:value={listenAddr} disabled={saving} />{/snippet}
      </Field>
      <Field label="Advertised client URLs" hint="Comma-separated; optional.">
        {#snippet control(a)}<TextInput {...a} size="sm" mono placeholder="https://db.example.com:2379" bind:value={advertise} disabled={saving} />{/snippet}
      </Field>
    </div>
  {/if}
</SettingsSection>
