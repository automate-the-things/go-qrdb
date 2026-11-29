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

  Insert or edit one document, as a typed form or as JSON. Both views edit
  the same object; switching carries the edits across.
-->
<script lang="ts">
  import { untrack } from "svelte";
  import { Button, SegmentedControl, Sheet, TextInput } from "../ui/index.ts";
  import type { Option } from "../ui/index.ts";
  import DocumentFieldsForm from "./DocumentFieldsForm.svelte";

  let {
    open,
    editId,
    initial,
    schema,
    busy,
    onclose,
    onsave,
  }: {
    open: boolean;
    /** The document being edited; null inserts a new one. */
    editId: string | null;
    initial: Record<string, unknown>;
    schema: Record<string, string>;
    busy: boolean;
    onclose: () => void;
    onsave: (document: Record<string, unknown>) => void;
  } = $props();

  const MODES: Option[] = [
    { value: "form", label: "Form" },
    { value: "json", label: "JSON" },
  ];

  let mode = $state("form");
  let fields: Record<string, unknown> = $state({});
  let json = $state("{}");
  let jsonError = $state("");
  // Remounts the fields form so its own added-field state starts fresh.
  let formKey = $state(0);

  $effect(() => {
    if (!open) return;
    void editId;
    untrack(() => {
      mode = "form";
      fields = { ...initial };
      json = JSON.stringify(initial, null, 2);
      jsonError = "";
      formKey++;
    });
  });

  function parseJson(text: string): Record<string, unknown> | null {
    try {
      const parsed: unknown = JSON.parse(text);
      if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
        jsonError = "Document must be a JSON object.";
        return null;
      }
      jsonError = "";
      return parsed as Record<string, unknown>;
    } catch {
      jsonError = "Invalid JSON syntax.";
      return null;
    }
  }

  function switchMode(next: string): void {
    if (next === "json") {
      json = JSON.stringify(fields, null, 2);
    } else {
      const parsed = parseJson(json);
      if (parsed !== null) fields = parsed;
    }
  }

  function submit(e: SubmitEvent): void {
    e.preventDefault();
    const doc = mode === "form" ? fields : parseJson(json);
    if (doc === null) return;
    onsave(doc);
  }
</script>

<Sheet
  {open}
  title={editId !== null ? "Edit document" : "Insert document"}
  {onclose}
  data-testid="document-form-sheet"
>
  <form id="document-form" class="flex flex-col gap-4" novalidate onsubmit={submit}>
    {#if editId !== null}
      <div class="flex flex-col gap-1">
        <label for="document-edit-id" class="text-sm font-medium text-bone">Document ID</label>
        <TextInput id="document-edit-id" mono value={editId} disabled />
        <p class="text-xs text-lichen">ID cannot be changed</p>
      </div>
    {/if}
    <SegmentedControl label="Editor" options={MODES} bind:value={mode} onchange={switchMode} />
    {#if mode === "form"}
      {#key formKey}
        <DocumentFieldsForm
          {schema}
          value={fields}
          disabled={busy}
          onchange={(next) => {
            fields = next;
          }}
        />
      {/key}
    {:else}
      <div class="flex flex-col gap-1">
        <label for="document-json" class="text-sm font-medium text-bone">Document body (JSON)</label>
        <textarea
          id="document-json"
          class="h-64 w-full rounded-sm border border-outline bg-basalt p-2 font-mono text-sm text-bone placeholder:text-lichen hover:border-lichen focus-visible:border-verdigris aria-invalid:border-wax"
          placeholder={'{"key": "value"}'}
          aria-invalid={jsonError !== "" ? true : undefined}
          bind:value={json}
          oninput={() => {
            const parsed = parseJson(json);
            if (parsed !== null) fields = parsed;
          }}
        ></textarea>
        {#if jsonError !== ""}
          <p class="text-xs text-wax-fg" role="alert">{jsonError}</p>
        {/if}
      </div>
    {/if}
  </form>
  {#snippet footer()}
    <Button onclick={onclose} disabled={busy}>Cancel</Button>
    <Button variant="primary" type="submit" form="document-form" {busy}>{editId !== null ? "Save" : "Insert"}</Button>
  {/snippet}
</Sheet>
