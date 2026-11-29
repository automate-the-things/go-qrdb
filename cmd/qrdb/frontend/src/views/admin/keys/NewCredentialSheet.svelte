<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  New credential (#/keys/credentials?sheet=new-credential). Store persists a
  value under a name; submit hands it to a retriever blocked on the manual
  strategy.
-->
<script lang="ts">
  import type { Client } from "@qrdb/sdk";
  import { Button, Field, SegmentedControl, Sheet, TextInput } from "../../../components/ui/index.ts";
  import { showToast } from "$stores/toast.svelte.ts";

  let {
    client,
    open,
    onclose,
    oncreated,
  }: { client: Client; open: boolean; onclose: () => void; oncreated: (name: string) => void | Promise<void> } = $props();

  let method = $state<"store" | "submit">("store");
  let name = $state("");
  let value = $state("");
  let busy = $state(false);

  const methods = [
    { value: "store", label: "Store" },
    { value: "submit", label: "Submit" },
  ];

  async function save(): Promise<void> {
    const n = name.trim();
    if (n === "") {
      showToast("warning", "Enter a name for the credential.");
      return;
    }
    busy = true;
    try {
      if (method === "store") await client.credentials.store(n, value);
      else await client.credentials.submit(n, value);
      showToast("success", `Credential "${n}" ${method === "store" ? "stored" : "submitted"}`);
      name = "";
      value = "";
      method = "store";
      await oncreated(n);
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : "The credential could not be saved");
    } finally {
      busy = false;
    }
  }
</script>

<Sheet
  {open}
  {onclose}
  title="New credential"
  description="Store keeps the value under the name; submit hands it to a retriever waiting on the manual strategy."
  data-testid="new-credential-sheet"
>
  <form
    class="flex flex-col gap-3"
    onsubmit={(e) => {
      e.preventDefault();
      void save();
    }}
  >
    <SegmentedControl
      label="Method"
      options={methods}
      value={method}
      onchange={(v) => (method = v === "submit" ? "submit" : "store")}
      data-testid="new-credential-method"
    />
    <Field label="Name" required>
      {#snippet control(c)}
        <TextInput {...c} mono autocomplete="off" placeholder="db-password" bind:value={name} data-testid="new-credential-name" />
      {/snippet}
    </Field>
    <Field label="Value" hint="Plain text or base64, as the consumer reads it.">
      {#snippet control(c)}
        <TextInput {...c} mono autocomplete="off" bind:value={value} data-testid="new-credential-value" />
      {/snippet}
    </Field>
    <div class="flex justify-end gap-2">
      <Button variant="ghost" size="sm" onclick={onclose}>Cancel</Button>
      <Button type="submit" variant="primary" size="sm" {busy} disabled={busy} data-testid="new-credential-submit">
        {method === "store" ? "Store" : "Submit"}
      </Button>
    </div>
  </form>
</Sheet>
