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

  Restore to revision: returns a bounded set of keys (a prefix or a key
  list) to the values they held at an earlier revision. The sheet walks
  form, then a dry-run preview, then the result; nothing is written before
  the preview is confirmed.
-->
<script lang="ts">
  import type { Client, RestoreKeyChange, RestoreRevisionRequest, RestoreRevisionResult } from "@qrdb/sdk";
  import { untrack } from "svelte";
  import { Button, Field, Sheet, SegmentedControl, Table, TextInput, Toggle } from "../ui/index.ts";
  import type { Column, Option } from "../ui/index.ts";
  import { showToast } from "../../stores/toast.svelte.ts";

  let {
    client,
    open,
    revision = "",
    prefix = "",
    keys = [],
    onclose,
    onapplied,
  }: {
    client: Client;
    open: boolean;
    /** Target revision the form starts with (the as-of revision being viewed). */
    revision?: string;
    /** Prefix the form starts with when keys is empty. */
    prefix?: string;
    /** Keys the form starts with; set, the scope starts as "By keys". */
    keys?: readonly string[];
    onclose: () => void;
    /** Called after a restore was applied, so the listing can reload. */
    onapplied: () => void;
  } = $props();

  type Phase = "form" | "preview" | "result";

  const SCOPES: Option[] = [
    { value: "prefix", label: "By prefix" },
    { value: "keys", label: "By keys" },
  ];

  let phase: Phase = $state("form");
  let revisionInput = $state("");
  let scopeType = $state("prefix");
  let scopePrefix = $state("");
  let scopeKeysText = $state("");
  let force = $state(false);
  let busy = $state(false);
  let plan = $state<RestoreRevisionResult | null>(null);
  let outcome = $state<RestoreRevisionResult | null>(null);
  let requestBase = $state<RestoreRevisionRequest | null>(null);

  const changeColumns: Column<RestoreKeyChange>[] = [
    { id: "action", label: "Action", value: (c) => c.action },
    { id: "key", label: "Key", mono: true, value: (c) => c.key },
    { id: "from", label: "From revision", numeric: true, value: (c) => c.fromRevision || "-" },
    { id: "to", label: "To revision", numeric: true, value: (c) => c.toRevision || "-" },
  ];

  const title = $derived(
    phase === "form" ? "Restore to revision" : phase === "preview" ? "Confirm restore plan" : "Restore result",
  );
  const submitLabel = $derived.by((): string => {
    if (phase === "form") return "Preview";
    if (phase === "preview") return "Confirm and apply";
    return outcome !== null && outcome.conflicted > 0 ? "Retry with force" : "Close";
  });

  // Each opening starts a fresh workflow from the browse context.
  $effect(() => {
    if (!open) return;
    untrack(() => {
      phase = "form";
      revisionInput = revision;
      if (keys.length > 0) {
        scopeType = "keys";
        scopeKeysText = keys.join("\n");
        scopePrefix = "";
      } else {
        scopeType = "prefix";
        scopePrefix = prefix;
        scopeKeysText = "";
      }
      force = false;
      busy = false;
      plan = null;
      outcome = null;
      requestBase = null;
    });
  });

  /** Splits a keys textarea on newlines and commas, trimming and dropping blanks. */
  function parseKeysText(text: string): string[] {
    return text
      .split(/[\n,]/)
      .map((k) => k.trim())
      .filter((k) => k.length > 0);
  }

  function buildScope(): { prefix?: string; keys?: string[] } | null {
    if (scopeType === "prefix") {
      const p = scopePrefix.trim();
      return p === "" ? null : { prefix: p };
    }
    const list = parseKeysText(scopeKeysText);
    return list.length === 0 ? null : { keys: list };
  }

  async function preview(): Promise<void> {
    const rev = Number(revisionInput);
    if (!Number.isFinite(rev) || rev <= 0) {
      showToast("warning", "Enter a positive target revision.");
      return;
    }
    const scope = buildScope();
    if (scope === null) {
      showToast("warning", scopeType === "prefix" ? "Enter a key prefix." : "Enter at least one key.");
      return;
    }
    const req: RestoreRevisionRequest = { revision: rev, ...scope, dryRun: true, force };
    busy = true;
    try {
      plan = await client.mvcc.restoreToRevision(req);
      requestBase = { ...req, dryRun: false };
      phase = "preview";
    } catch (err: unknown) {
      // The server's message is shown as is: a daemon without MVCC state
      // says it needs raft.sm_type: mvcc.
      showToast("error", err instanceof Error ? err.message : String(err));
    } finally {
      busy = false;
    }
  }

  async function apply(withForce: boolean): Promise<void> {
    if (requestBase === null) return;
    busy = true;
    try {
      const result = await client.mvcc.restoreToRevision({ ...requestBase, force: withForce });
      outcome = result;
      force = withForce;
      phase = "result";
      if (result.conflicted > 0) {
        showToast(
          "warning",
          `Restored ${result.applied}, skipped ${result.skipped}; ${result.conflicted} key(s) left unrestored due to conflicts.`,
        );
      } else {
        showToast("success", `Restore applied: ${result.applied} key(s) updated.`);
      }
      onapplied();
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : String(err));
    } finally {
      busy = false;
    }
  }

  function submit(e: SubmitEvent): void {
    e.preventDefault();
    if (phase === "form") void preview();
    else if (phase === "preview") void apply(force);
    else if (outcome !== null && outcome.conflicted > 0) void apply(true);
    else onclose();
  }
</script>

<Sheet {open} {title} onclose={onclose} data-testid="kv-restore-sheet">
  <form id="kv-restore-form" class="flex flex-col gap-4" onsubmit={submit}>
    {#if phase === "form"}
      <p class="text-sm text-lichen">
        Restore returns a bounded set of keys to the value they held at an earlier revision by
        proposing new writes: a logical undo, never a Raft rewind. The daemon must run
        <code class="font-mono">raft.sm_type: mvcc</code>.
      </p>
      <Field label="Target revision" required>
        {#snippet control(a)}
          <TextInput {...a} type="number" min="1" mono placeholder="Revision to restore to" bind:value={revisionInput} />
        {/snippet}
      </Field>
      <SegmentedControl label="Scope" options={SCOPES} bind:value={scopeType} />
      {#if scopeType === "prefix"}
        <Field label="Key prefix" hint="Every key beginning with this prefix">
          {#snippet control(a)}<TextInput {...a} mono placeholder="e.g. users/" bind:value={scopePrefix} />{/snippet}
        </Field>
      {:else}
        <div class="flex flex-col gap-1">
          <label for="kv-restore-keys" class="text-sm font-medium text-bone">Keys</label>
          <textarea
            id="kv-restore-keys"
            class="min-h-24 w-full rounded-sm border border-outline bg-basalt p-2 font-mono text-sm text-bone placeholder:text-lichen hover:border-lichen focus-visible:border-verdigris"
            placeholder={"users/1\nusers/2"}
            bind:value={scopeKeysText}
          ></textarea>
          <p class="text-xs text-lichen">One key per line, or comma-separated</p>
        </div>
      {/if}
      <Toggle label="Force" hint="Overwrite keys modified since the plan was computed" bind:checked={force} />
    {:else if phase === "preview" && plan !== null}
      <p role="status" class="rounded-md border border-pewter bg-basalt p-3 text-sm text-bone">
        This is a preview. Nothing has been written yet; confirm to apply {plan.changes.length} change(s) as new revisions.
      </p>
      <Table
        caption="Planned changes"
        columns={changeColumns}
        rows={plan.changes}
        rowkey={(c) => c.key}
        data-testid="kv-restore-plan"
      />
      <p class="text-xs text-lichen tabular-nums">
        Revision {plan.revision} · {plan.changes.length} planned change(s) · {plan.skipped} already match and will
        be skipped{force ? " · Force is on" : ""}
      </p>
    {:else if phase === "result" && outcome !== null}
      {#if outcome.conflicted > 0}
        <p role="alert" class="rounded-md border border-wax bg-basalt p-3 text-sm text-bone">
          {outcome.conflicted} key(s) changed since the plan was computed and were left untouched. Retry with force
          to overwrite them, or close and run the restore again once the newer values may be discarded.
        </p>
      {:else}
        <p role="status" class="rounded-md border border-pewter bg-basalt p-3 text-sm text-bone">
          Restore applied with no conflicts.
        </p>
      {/if}
      <dl class="grid grid-cols-3 gap-3 text-sm" data-testid="kv-restore-result">
        <div><dt class="text-xs text-lichen">Applied</dt><dd class="text-lg text-bone tabular-nums">{outcome.applied}</dd></div>
        <div><dt class="text-xs text-lichen">Skipped</dt><dd class="text-lg text-bone tabular-nums">{outcome.skipped}</dd></div>
        <div><dt class="text-xs text-lichen">Conflicted</dt><dd class="text-lg text-bone tabular-nums">{outcome.conflicted}</dd></div>
      </dl>
      {#if outcome.conflicts && outcome.conflicts.length > 0}
        <Table
          caption="Conflicts"
          columns={changeColumns}
          rows={outcome.conflicts}
          rowkey={(c) => c.key}
          data-testid="kv-restore-conflicts"
        />
      {/if}
    {/if}
  </form>
  {#snippet footer()}
    {#if phase !== "result" || (outcome !== null && outcome.conflicted > 0)}
      <Button onclick={onclose} disabled={busy}>Cancel</Button>
    {/if}
    <Button variant="primary" type="submit" form="kv-restore-form" {busy}>{submitLabel}</Button>
  {/snippet}
</Sheet>
