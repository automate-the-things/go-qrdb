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
  import { Button, Field, StatusDot, TextInput } from "../../ui/index.ts";
  import { dbWizardStore } from "$stores/database-wizard.svelte.ts";
  import type { StorageBackend } from "$stores/database-wizard.svelte.ts";
  import { isMultiNodeServer } from "$stores/connection-manager.svelte.ts";

  let { onNext, onBack }: { onNext: () => void; onBack: () => void } =
    $props();

  interface BackendOption {
    readonly id: StorageBackend;
    readonly label: string;
    readonly description: string;
    readonly badge: string | null;
  }

  const backends: readonly BackendOption[] = [
    {
      id: "memory",
      label: "Memory",
      description:
        "Fast, non-persistent storage. Data is lost on restart. Suitable for testing only.",
      badge: "Testing",
    },
    {
      id: "file",
      label: "File",
      description:
        "Simple file-based storage with fsync durability. Good for small datasets.",
      badge: null,
    },
    {
      id: "pebble",
      label: "Pebble",
      description:
        "Production-grade LSM storage engine. Optimized for write-heavy workloads with automatic compaction.",
      badge: "Recommended",
    },
  ];

  // The raft backend makes the database a replicated Raft group; the server
  // refuses it on a standalone node, so it is offered on a raft server only.
  const raftBackend: BackendOption = {
    id: "raft",
    label: "Raft",
    description:
      "Replicated Raft group on this cluster. Required for the etcd protocol and for replicas.",
    badge: null,
  };

  let isRaft = $derived(isMultiNodeServer() || dbWizardStore.serverMode === "raft");
  let options = $derived(isRaft ? [...backends, raftBackend] : backends);

  /** Only the local stores take a data directory of their own. */
  let takesDataDir = $derived(dbWizardStore.backend === "file" || dbWizardStore.backend === "pebble");

  function selectBackend(backend: StorageBackend): void {
    dbWizardStore.backend = backend;
    if (backend === "raft" || backend === "memory") {
      dbWizardStore.dataDir = "";
    }
  }

  function handleNext(): void {
    onNext();
  }
</script>

<div class="flex flex-col items-center gap-6">
  <div class="text-center">
    <h2 class="text-2xl font-semibold text-bone">Storage backend</h2>
    <p class="mt-2 text-lichen">Select the storage engine for your embedded database.</p>
  </div>

  <div class="grid w-full max-w-2xl grid-cols-1 gap-3">
    {#each options as option (option.id)}
      <label
        class="flex cursor-pointer items-center gap-4 rounded-lg border-2 bg-felt px-4 py-4 transition-colors hover:bg-basalt"
        class:border-verdigris={dbWizardStore.backend === option.id}
        class:border-pewter={dbWizardStore.backend !== option.id}
      >
        <input
          type="radio"
          name="db-storage-backend"
          class="size-4 accent-verdigris"
          value={option.id}
          checked={dbWizardStore.backend === option.id}
          onchange={() => selectBackend(option.id)}
        />
        <div class="flex-1">
          <div class="flex items-center gap-2">
            <span class="font-semibold text-bone">{option.label}</span>
            {#if option.badge !== null}
              <StatusDot tone={option.badge === "Recommended" ? "ok" : "warn"} label={option.badge} />
            {/if}
          </div>
          <p class="mt-1 text-sm text-lichen">{option.description}</p>
        </div>
      </label>
    {/each}
  </div>

  <!-- Data directory (file / pebble only) -->
  {#if takesDataDir}
    <div class="w-full max-w-2xl">
      <Field label="Data directory" id="data-dir-input" hint="Leave empty for the default location.">
        {#snippet control(a)}<TextInput {...a} mono placeholder="~/.config/qrdb/data" bind:value={dbWizardStore.dataDir} />{/snippet}
      </Field>
    </div>
  {/if}

  <div class="flex w-full max-w-2xl justify-between">
    <Button variant="ghost" onclick={onBack}>Back</Button>
    <Button variant="primary" onclick={handleNext}>Next</Button>
  </div>
</div>
