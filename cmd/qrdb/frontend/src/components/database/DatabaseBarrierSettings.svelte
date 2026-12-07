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

  DatabaseBarrierSettings.svelte
  ==============================
  A database's encryption barrier as the server holds it. The barrier is
  fixed at creation: the backend refuses enabling, disabling, a strategy
  change and a Shamir M-of-N change (BarrierMigrationNotSupportedError); an
  M-of-N change is a quorum rekey, run from the share holders panel.
-->
<script lang="ts">
  import type { DatabaseInfo } from "@qrdb/sdk";
  import SettingsSection from "./SettingsSection.svelte";

  let { database }: { database: DatabaseInfo } = $props();

  let enabled = $derived(database.barrier?.enabled ?? false);
  let mode = $derived(database.barrier?.mode || "passphrase");
</script>

<SettingsSection testid="db-settings-barrier" title="Encryption barrier">
  <dl class="grid grid-cols-[auto_1fr] gap-x-4 gap-y-1 text-sm text-bone">
    <dt class="text-lichen">Enabled</dt>
    <dd data-testid="barrier-enabled">{enabled ? "Yes" : "No"}</dd>
    {#if enabled}
      <dt class="text-lichen">Mode</dt>
      <dd data-testid="barrier-mode">{mode === "shamir" ? "Shamir" : "Passphrase"}</dd>
      {#if mode === "shamir"}
        <dt class="text-lichen">Shares (M-of-N)</dt>
        <dd class="font-mono" data-testid="barrier-shares">
          {database.barrier?.sharesRequired ?? "?"} of {database.barrier?.sharesTotal ?? "?"}
        </dd>
      {/if}
    {/if}
  </dl>
  <p class="text-sm text-lichen" data-testid="barrier-fixed-note">
    The barrier is fixed when the database is created: it cannot be enabled, disabled or
    switched to another mode afterwards. Changing a Shamir barrier's M-of-N is a quorum
    rekey, run from the share holders panel.
  </p>
</SettingsSection>
