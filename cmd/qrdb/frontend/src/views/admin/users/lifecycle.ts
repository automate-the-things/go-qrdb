// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

import type { Tone } from "../../../components/ui/types.ts";

/** The lifecycle states of an account (pkg/user/lifecycle.go), in order. */
export const LIFECYCLES = [
  "pending",
  "active",
  "suspended",
  "locked",
  "disabled",
  "deleting",
] as const;

/** The label of a lifecycle state, sentence case. */
export function lifecycleLabel(lifecycle: string): string {
  return lifecycle === "" ? "" : lifecycle.charAt(0).toUpperCase() + lifecycle.slice(1);
}

/** The status tone of a lifecycle state. */
export function lifecycleTone(lifecycle: string): Tone {
  switch (lifecycle) {
    case "active":
      return "ok";
    case "pending":
      return "info";
    case "suspended":
    case "locked":
      return "warn";
    case "disabled":
    case "deleting":
      return "danger";
    default:
      return "neutral";
  }
}
