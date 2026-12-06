// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import type { Client } from "@qrdb/sdk";

/** The text of an error that says the server has no embedding service. */
const ABSENT_TEXT =
  /must not be nil|\b501\b|not implemented|\bunimplemented\b|unknown method|does not implement the embedding service/i;

/**
 * The text of the server's EmbeddingProviderNotFoundError
 * (pkg/service/embedding_errors.go), which REST maps to 404: the route is
 * registered, only the provider it resolved is missing.
 */
const PROVIDER_NOT_FOUND = /embedding provider not found/i;

/**
 * Reports whether err says the server has no embedding service, as an answer
 * to a call that names no provider. The server registers the embedding routes
 * only when a provider is configured, so such a call is answered:
 *
 * - over REST, 404 (the route is not registered) or 501;
 * - by the SDK, NotImplementedError;
 * - by the desktop binding, the embedded NilServiceError ("... must not be
 *   nil") or the transport's "does not implement the embedding service";
 *   over a REST profile, the Go RequestError text "... failed (status 404)
 *   ...", whose status errorStatus reads back;
 * - over gRPC or QUIC, Unimplemented or "unknown method".
 *
 * A 404 on a call that names a provider means the provider is unknown, not
 * that the service is absent, so the caller passes namedProvider and the 404
 * is then not absence. A 404 on a provider-free call whose text is the
 * server's EmbeddingProviderNotFoundError ("embedding provider not found")
 * means the configured default provider is missing or was deregistered: the
 * service is there and other named providers may still work, so that 404 is
 * not absence either. Any other failure (a refusal, an unreachable provider)
 * leaves the service present, so the page can show it.
 */
export function isEmbeddingServiceAbsent(err: unknown, namedProvider = false): boolean {
  let msg = "";
  if (typeof err === "string") {
    msg = err;
  } else if (typeof err === "object" && err !== null) {
    const e = err as { name?: unknown; message?: unknown };
    if (e.name === "NotImplementedError" || e.name === "NilServiceError") return true;
    if (typeof e.message === "string") msg = e.message;
  } else {
    return false;
  }
  // The desktop binding over a REST or QUIC profile rejects with the Go
  // transport error's text, so errorStatus reads the status from it.
  const status = errorStatus(err);
  if (status === 501) return true;
  if (status === 404) return !namedProvider && !PROVIDER_NOT_FOUND.test(msg);
  return ABSENT_TEXT.test(msg);
}

/**
 * Asks the server for its default provider's models and reports whether it
 * has an embedding service. Only an answer that says the service is absent
 * (see {@link isEmbeddingServiceAbsent}) reports false.
 */
export async function probeEmbeddingService(client: Client): Promise<boolean> {
  try {
    await client.embedding.listModels();
    return true;
  } catch (err) {
    return !isEmbeddingServiceAbsent(err);
  }
}

/**
 * The status the Go transports write into an error's text: the REST
 * transport's RequestError ("transport: request <Method> failed (status 404):
 * ...") and the QUIC one ("quic transport: <Method> failed (status 404): ...").
 * The desktop binding's rejection reaches the page as that text alone, with no
 * numeric status field, so the status is read back from it.
 */
const TRANSPORT_STATUS = /\bfailed \(status (\d{3})\)/;

/**
 * The HTTP status an error carries, or 0 when it carries none: the SDK's
 * numeric statusCode or status, else the status a Go transport error names in
 * its text (see {@link TRANSPORT_STATUS}).
 */
export function errorStatus(err: unknown): number {
  if (typeof err === "string") return statusInText(err);
  if (typeof err !== "object" || err === null) return 0;
  const e = err as { statusCode?: unknown; status?: unknown; message?: unknown };
  if (typeof e.statusCode === "number") return e.statusCode;
  if (typeof e.status === "number") return e.status;
  return typeof e.message === "string" ? statusInText(e.message) : 0;
}

function statusInText(text: string): number {
  const m = TRANSPORT_STATUS.exec(text);
  return m ? Number(m[1]) : 0;
}

/**
 * The text the embeddings page shows for a failed call. A 403 names the
 * permission the caller lacks; a 503 says the provider is unreachable and
 * nothing was kept; a 404 on a call that names a provider says the provider
 * is not configured. Any other error shows its own text.
 */
export function embeddingErrorText(
  err: unknown,
  permission: "embedding:embed" | "embedding:list_models",
  provider: string,
): string {
  const msg = err instanceof Error ? err.message : String(err);
  switch (errorStatus(err)) {
    case 403:
      return `Permission denied: this needs ${permission}. ${msg}`;
    case 503:
      return `The embedding provider is unreachable; no results were kept. ${msg}`;
    case 404:
      if (provider !== "") return `Provider "${provider}" was not found on this server. ${msg}`;
      return msg;
    default:
      return msg;
  }
}
