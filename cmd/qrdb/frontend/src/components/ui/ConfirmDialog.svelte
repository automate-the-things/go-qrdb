<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  ConfirmDialog: the only modal, for destructive or irreversible actions.
  The message names exactly what happens ("Delete tenant acme and its 14
  users"); the confirm button is the action's verb. With `confirmText` the
  person types that text (a tenant name, say) before the action unlocks.

  A native <dialog> opened with showModal(): the browser traps focus, makes
  the page behind it inert, and Escape cancels. Focus starts on Cancel, the
  safe choice.
-->
<script lang="ts">
  import Button from "./Button.svelte";
  import TextInput from "./TextInput.svelte";

  let {
    open = $bindable(false),
    title,
    message,
    confirmLabel,
    danger = true,
    confirmText = "",
    busy = false,
    onconfirm,
    oncancel,
    "data-testid": testid = "confirm-dialog",
  }: {
    open?: boolean;
    title: string;
    message: string;
    confirmLabel: string;
    danger?: boolean;
    confirmText?: string;
    busy?: boolean;
    onconfirm: () => void | Promise<void>;
    oncancel?: () => void;
    "data-testid"?: string;
  } = $props();

  const uid = $props.id();
  let dialog: HTMLDialogElement | undefined = $state();
  let typed = $state("");
  const locked = $derived(confirmText !== "" && typed !== confirmText);

  $effect(() => {
    if (!dialog) return;
    if (open && !dialog.open) {
      typed = "";
      dialog.showModal();
    } else if (!open && dialog.open) {
      dialog.close();
    }
  });

  function cancel(): void {
    if (busy) return;
    open = false;
    oncancel?.();
  }

  async function confirm(): Promise<void> {
    if (locked || busy) return;
    await onconfirm();
  }

  function oncancelEvent(event: Event): void {
    event.preventDefault();
    cancel();
  }
</script>

<dialog
  bind:this={dialog}
  aria-labelledby="{uid}-title"
  aria-describedby="{uid}-msg"
  data-testid={testid}
  class="m-auto w-[min(28rem,calc(100vw-2rem))] rounded-lg border border-pewter bg-felt p-0 text-bone shadow-lg backdrop:bg-(--scrim)"
  oncancel={oncancelEvent}
>
  <form
    method="dialog"
    class="flex flex-col gap-4 p-6"
    onsubmit={(e) => {
      e.preventDefault();
      void confirm();
    }}
  >
    <h2 id="{uid}-title" class="text-lg font-semibold">{title}</h2>
    <p id="{uid}-msg" class="text-sm text-bone">{message}</p>
    {#if confirmText}
      <div class="flex flex-col gap-1">
        <label for="{uid}-typed" class="text-sm text-lichen">
          Type <span class="font-mono text-bone">{confirmText}</span> to confirm
        </label>
        <TextInput
          id="{uid}-typed"
          mono
          bind:value={typed}
          autocomplete="off"
          data-testid="{testid}-typed"
        />
      </div>
    {/if}
    <div class="flex justify-end gap-2 pt-2">
      <!-- showModal() focuses the autofocus element: Cancel, the safe choice. -->
      <Button autofocus onclick={cancel} disabled={busy} data-testid="{testid}-cancel"
        >Cancel</Button
      >
      <Button
        type="submit"
        variant={danger ? "danger" : "primary"}
        disabled={locked}
        {busy}
        data-testid="{testid}-confirm">{confirmLabel}</Button
      >
    </div>
  </form>
</dialog>
