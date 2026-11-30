<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Toast: the region that shows the toast store's notifications (showToast in
  stores/toast.svelte.ts), bottom right. A confirmation uses the action's
  verb ("Unseal" gives "Unsealed"); an error says what happened and how to
  fix it. Errors are announced at once (role="alert"), the rest politely.
-->
<script lang="ts">
  import { CircleCheck, CircleAlert, Info, TriangleAlert, X } from "@lucide/svelte";
  import { dismissToast, toastStore, type ToastType } from "../../stores/toast.svelte.ts";
  import type { IconComponent } from "./types.ts";

  const look: Record<ToastType, { icon: IconComponent; tint: string; name: string }> = {
    success: { icon: CircleCheck, tint: "text-verdigris-fg", name: "Done" },
    error: { icon: CircleAlert, tint: "text-wax-fg", name: "Error" },
    warning: { icon: TriangleAlert, tint: "text-brass-fg", name: "Warning" },
    info: { icon: Info, tint: "text-series-3", name: "Note" },
  };
</script>

<div
  class="pointer-events-none fixed right-4 bottom-4 z-[70] flex w-[min(24rem,calc(100vw-2rem))] flex-col gap-2"
  aria-live="polite"
  data-testid="toast-region"
>
  {#each toastStore.toasts as toast (toast.id)}
    {@const l = look[toast.type]}
    {@const Icon = l.icon}
    <div
      class="pointer-events-auto flex items-start gap-3 rounded-lg border border-pewter bg-felt p-3 text-sm text-bone shadow-lg"
      role={toast.type === "error" ? "alert" : "status"}
      data-testid="toast"
      data-type={toast.type}
    >
      <Icon class="mt-0.5 size-4 shrink-0 {l.tint}" aria-label={l.name} role="img" />
      <p class="min-w-0 flex-1 break-words">{toast.message}</p>
      <button
        type="button"
        class="-m-1 rounded-sm p-1 text-lichen hover:bg-bone/8 hover:text-bone"
        aria-label="Dismiss notification"
        onclick={() => dismissToast(toast.id)}
      >
        <X class="size-4" aria-hidden="true" />
      </button>
    </div>
  {/each}
</div>
