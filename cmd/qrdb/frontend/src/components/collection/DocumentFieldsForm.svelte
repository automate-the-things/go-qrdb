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

  A document's fields as a form: one input per field, typed from the
  collection schema (or inferred from the value), plus "add field". The
  parent owns the value; every edit goes out through onchange.
-->
<script lang="ts">
  import { Plus, X } from "@lucide/svelte";
  import { Button, IconButton, Select, TextInput, Toggle } from "../ui/index.ts";
  import type { Option } from "../ui/index.ts";

  let {
    schema,
    value,
    onchange,
    disabled = false,
  }: {
    schema: Record<string, string>;
    value: Record<string, unknown>;
    onchange: (fields: Record<string, unknown>) => void;
    disabled?: boolean;
  } = $props();

  const TYPES: Option[] = ["VARCHAR", "DOUBLE", "BIGINT", "BOOLEAN", "JSON"].map((t) => ({ value: t, label: t }));
  const TEXTAREA =
    "min-h-24 w-full rounded-sm border border-outline bg-basalt p-2 font-mono text-sm text-bone placeholder:text-lichen hover:border-lichen focus-visible:border-verdigris aria-invalid:border-wax";

  let jsonErrors: Record<string, string> = $state({});
  let newFieldName = $state("");
  let newFieldType = $state("VARCHAR");
  // Fields added here that the schema does not name.
  let added: Record<string, string> = $state({});

  const merged = $derived.by((): Record<string, string> => {
    const all: Record<string, string> = { ...schema, ...added };
    for (const key of Object.keys(value)) {
      if (all[key] === undefined) all[key] = inferType(value[key]);
    }
    return all;
  });
  const sorted = $derived(Object.entries(merged).sort(([a], [b]) => a.localeCompare(b)));

  function inferType(v: unknown): string {
    if (typeof v === "boolean") return "BOOLEAN";
    if (typeof v === "number") return Number.isInteger(v) ? "BIGINT" : "DOUBLE";
    if (typeof v === "object" && v !== null) return "JSON";
    return "VARCHAR";
  }

  function parse(type: string, raw: unknown): unknown {
    switch (type.toUpperCase()) {
      case "DOUBLE": {
        const n = parseFloat(String(raw));
        return Number.isNaN(n) ? 0.0 : n;
      }
      case "BIGINT": {
        // A string keeps int64 values exact.
        const s = String(raw).trim();
        return s === "" ? "0" : s.replace(/[^0-9-]/g, "") || "0";
      }
      case "BOOLEAN":
        return Boolean(raw);
      case "JSON":
        try {
          return JSON.parse(String(raw));
        } catch {
          return raw;
        }
      default:
        return String(raw);
    }
  }

  function display(name: string, type: string): string {
    const v = value[name];
    if (v === undefined || v === null) return "";
    if (type.toUpperCase() === "JSON" && typeof v === "object") return JSON.stringify(v, null, 2);
    return String(v);
  }

  function set(name: string, type: string, raw: unknown): void {
    onchange({ ...value, [name]: parse(type, raw) });
  }

  function remove(name: string): void {
    const next = { ...value };
    delete next[name];
    if (added[name] !== undefined) {
      const rest = { ...added };
      delete rest[name];
      added = rest;
    }
    onchange(next);
  }

  function setJson(name: string, raw: string): void {
    try {
      JSON.parse(raw);
      const rest = { ...jsonErrors };
      delete rest[name];
      jsonErrors = rest;
    } catch {
      jsonErrors = { ...jsonErrors, [name]: "Invalid JSON syntax." };
    }
    set(name, "JSON", raw);
  }

  function defaultFor(type: string): unknown {
    switch (type) {
      case "DOUBLE":
        return 0.0;
      case "BIGINT":
        return 0;
      case "BOOLEAN":
        return false;
      case "JSON":
        return {};
      default:
        return "";
    }
  }

  function addField(): void {
    const name = newFieldName.trim();
    if (name === "" || merged[name] !== undefined) return;
    added = { ...added, [name]: newFieldType };
    onchange({ ...value, [name]: defaultFor(newFieldType) });
    newFieldName = "";
  }
</script>

<div class="flex flex-col gap-4">
  {#each sorted as [name, type] (name)}
    {@const upper = type.toUpperCase()}
    <div class="flex flex-col gap-1">
      <div class="flex items-center justify-between gap-2">
        <label for="field-{name}" class="text-sm font-medium text-bone">
          {name} <span class="ml-1 text-xs font-normal text-lichen">{type}</span>
        </label>
        {#if !disabled}
          <IconButton icon={X} size="sm" label="Remove field {name}" onclick={() => remove(name)} />
        {/if}
      </div>
      {#if upper === "BOOLEAN"}
        <Toggle
          id="field-{name}"
          label={value[name] ? "true" : "false"}
          checked={Boolean(value[name])}
          {disabled}
          onchange={(on) => set(name, type, on)}
        />
      {:else if upper === "JSON"}
        <textarea
          id="field-{name}"
          class={TEXTAREA}
          rows="4"
          {disabled}
          aria-invalid={jsonErrors[name] ? true : undefined}
          value={display(name, type)}
          oninput={(e) => setJson(name, e.currentTarget.value)}
        ></textarea>
        {#if jsonErrors[name]}
          <p class="text-xs text-wax-fg" role="alert">{jsonErrors[name]}</p>
        {/if}
      {:else}
        <TextInput
          id="field-{name}"
          type={upper === "DOUBLE" || upper === "BIGINT" ? "number" : "text"}
          step={upper === "DOUBLE" ? "any" : upper === "BIGINT" ? "1" : undefined}
          {disabled}
          value={display(name, type)}
          oninput={(e: Event & { currentTarget: HTMLInputElement }) => set(name, type, e.currentTarget.value)}
        />
      {/if}
    </div>
  {/each}

  <div class="flex items-end gap-2 border-t border-pewter pt-4">
    <div class="flex flex-1 flex-col gap-1">
      <label for="new-field-name" class="text-sm font-medium text-bone">Field name</label>
      <TextInput
        id="new-field-name"
        placeholder="New field name"
        {disabled}
        bind:value={newFieldName}
        onkeydown={(e: KeyboardEvent) => {
          if (e.key === "Enter") {
            e.preventDefault();
            addField();
          }
        }}
      />
    </div>
    <div class="flex w-32 flex-col gap-1">
      <label for="new-field-type" class="text-sm font-medium text-bone">Type</label>
      <Select id="new-field-type" options={TYPES} {disabled} bind:value={newFieldType} />
    </div>
    <Button icon={Plus} {disabled} onclick={addField} aria-label="Add field">Add</Button>
  </div>
</div>
