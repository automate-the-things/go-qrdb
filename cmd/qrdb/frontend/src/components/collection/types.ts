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

/** One document collection as the collection API lists it. */
export interface CollectionInfo {
  name: string;
  database: string;
  id_strategy: string;
  field_hash?: string;
  schema?: Record<string, string>;
  document_count: number;
  created_at: string;
}

/** One stored document. */
export interface DocumentResponse {
  id: string;
  document: Record<string, unknown>;
}

/**
 * The collection operations the pages use. Matches the SDK's
 * CollectionClient so the client's collection field casts through safely.
 */
export interface CollectionClient {
  list(database: string): Promise<CollectionInfo[]>;
  create(req: { database: string; name: string; id_strategy: string; field_hash?: string }): Promise<CollectionInfo>;
  drop(database: string, name: string): Promise<void>;
  listDocuments(req: {
    database: string;
    collection: string;
    page_size?: number;
    page_token?: string;
  }): Promise<{ documents: DocumentResponse[]; next_page_token?: string; total_count?: number }>;
  insertDocument(req: { database: string; collection: string; document: Record<string, unknown> }): Promise<{ id: string }>;
  getDocument(database: string, collection: string, id: string): Promise<DocumentResponse>;
  updateDocument(req: { database: string; collection: string; id: string; document: Record<string, unknown> }): Promise<void>;
  deleteDocument(database: string, collection: string, id: string): Promise<void>;
  get(database: string, name: string): Promise<CollectionInfo>;
}

/** Internal index keys end in "/{docId}"; this returns the document ID. */
export function extractDocId(internalKey: string): string {
  const slash = internalKey.lastIndexOf("/");
  return slash >= 0 ? internalKey.slice(slash + 1) : internalKey;
}

/** Sheet names under ?sheet=, all prefixed "coll-". */
export const COLL_SHEETS = "coll-";
export const CREATE_COLLECTION_SHEET = "coll-create";
export const INSERT_DOC_SHEET = "coll-doc-new";
/** The edit sheet names its document: coll-doc-edit-<collection>/<id>. */
export const EDIT_DOC_PREFIX = "coll-doc-edit-";
/** Followed by "{collection}/{id}". */
export const DOC_SHEET = "coll-document-";
export const CREATE_INDEX_SHEET = "coll-index-create";
