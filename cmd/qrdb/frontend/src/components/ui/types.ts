// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * Types shared by the ui component set (docs/gui/design.md, Components).
 */

import type { Component } from "svelte";
import type { LucideProps } from "@lucide/svelte";

/** A lucide icon from the Svelte 5 package (`@lucide/svelte`). */
export type IconComponent = Component<LucideProps>;

/** Severity, shared by StatusDot, Toast and Field messages. */
export type Tone = "neutral" | "ok" | "warn" | "danger" | "info";

/** The attributes a Field hands its control, so label, hint and error wire up. */
export interface FieldControl {
  id: string;
  "aria-describedby": string | undefined;
  "aria-invalid": boolean | undefined;
  required: boolean;
}

/** One option of a Select, SegmentedControl or Tabs. */
export interface Option<V extends string = string> {
  readonly value: V;
  readonly label: string;
  readonly icon?: IconComponent;
  readonly disabled?: boolean;
}

/** One action in a Menu. */
export interface MenuItem {
  readonly id: string;
  readonly label: string;
  readonly icon?: IconComponent;
  /** Destructive: drawn in wax. */
  readonly danger?: boolean;
  readonly disabled?: boolean;
  readonly onselect: () => void;
}

/**
 * One numbered step of a Timeline (a ceremony): done, the current step,
 * still to come, or failed.
 */
export interface TimelineStep {
  readonly id: string;
  readonly title: string;
  readonly description?: string;
  readonly state: "done" | "current" | "pending" | "failed";
}

/** A Table column. */
export interface Column<R> {
  readonly id: string;
  readonly label: string;
  /** The value sorted and filtered on; defaults to row[id]. */
  readonly value?: (row: R) => string | number | boolean | null | undefined;
  readonly sortable?: boolean;
  /** Right-aligned, tabular figures. */
  readonly numeric?: boolean;
  /** The data face (keys, hashes, revisions). */
  readonly mono?: boolean;
  /** Tailwind width class, e.g. "w-32". */
  readonly width?: string;
}

/**
 * Seal state of whatever is in scope, as the Signet draws it: an open
 * verdigris ring (unsealed), a wax disc (sealed), or one arc per share
 * received while a ceremony waits for quorum.
 */
export type SealMark =
  | { readonly state: "unsealed" }
  | { readonly state: "sealed" }
  | { readonly state: "ceremony"; readonly received: number; readonly threshold: number }
  | { readonly state: "unknown" };
