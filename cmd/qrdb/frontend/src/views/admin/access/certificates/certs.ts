// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * Shared helpers of the certificates page: a record's status, its time left,
 * date display and the download of PEM or PKCS#12 output.
 */

import type { CertRecord } from "@qrdb/sdk";
import type { Tone } from "../../../../components/ui/types.ts";

export type CertStatus = "Active" | "Expiring soon" | "Revoked";

const THIRTY_DAYS_MS = 30 * 86_400_000;

/** A revoked record is Revoked; one that expires within 30 days is Expiring soon. */
export function certStatus(cert: CertRecord, now = Date.now()): CertStatus {
  if (cert.revoked) return "Revoked";
  const expires = new Date(cert.expiresAt).getTime();
  return expires - now <= THIRTY_DAYS_MS ? "Expiring soon" : "Active";
}

export function statusTone(status: CertStatus): Tone {
  if (status === "Revoked") return "danger";
  return status === "Expiring soon" ? "warn" : "ok";
}

/** Time left until `expiresAt` ("364 days", "5 hours"), or "Expired". */
export function validityRemaining(expiresAt: string, now = Date.now()): string {
  const ms = new Date(expiresAt).getTime() - now;
  if (Number.isNaN(ms)) return "";
  if (ms <= 0) return "Expired";
  const days = Math.floor(ms / 86_400_000);
  if (days >= 1) return `${days} day${days === 1 ? "" : "s"}`;
  const hours = Math.floor(ms / 3_600_000);
  return hours >= 1 ? `${hours} hour${hours === 1 ? "" : "s"}` : "less than an hour";
}

export function formatDate(value: string): string {
  if (!value) return "";
  const d = new Date(value);
  return Number.isNaN(d.getTime()) ? value : d.toLocaleString();
}

/** Saves `content` (text, or bytes) as a file named `filename`. */
export function download(filename: string, content: string | Uint8Array, type = "application/x-pem-file"): void {
  const part: BlobPart = typeof content === "string" ? content : new Uint8Array(content);
  const url = URL.createObjectURL(new Blob([part], { type }));
  const a = document.createElement("a");
  a.href = url;
  a.download = filename;
  a.click();
  URL.revokeObjectURL(url);
}

/** Decodes base64 to bytes (PKCS#12 output). */
export function fromBase64(b64: string): Uint8Array {
  const bin = atob(b64.replace(/\s+/g, ""));
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out;
}
