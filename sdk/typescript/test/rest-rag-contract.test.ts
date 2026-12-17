/**
 * RestClient.rag wire contract: the requests docs/rag/api.md specifies for
 * ingest, query, list and delete (pkg/api/rest/handlers_rag.go), and the mapping of
 * the documented error statuses to the SDK's typed errors.
 */
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { RestClient } from '../src/rest.js';
import {
    DocumentTooLargeError,
    NamespaceNotFoundError,
    NotImplementedError,
    RAGDocumentNotFoundError,
    RAGIngestError,
    TransportError,
} from '../src/errors.js';

interface CapturedRequest {
    url: string;
    method: string;
    body: unknown;
    headers: Headers;
}

const BASE = 'https://localhost:63002';

function stubFetch(status: number, responseBody: unknown): CapturedRequest[] {
    const calls: CapturedRequest[] = [];
    vi.stubGlobal(
        'fetch',
        async (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
            const url = typeof input === 'string' ? input : (input as URL).toString();
            let body: unknown = undefined;
            if (typeof init?.body === 'string') body = JSON.parse(init.body);
            calls.push({ url, method: init?.method ?? 'GET', body, headers: new Headers(init?.headers) });
            const text = typeof responseBody === 'string' ? responseBody : JSON.stringify(responseBody);
            return new Response(text, { status, headers: { 'Content-Type': 'application/json' } });
        },
    );
    return calls;
}

async function connectedClient(): Promise<RestClient> {
    stubFetch(200, { status: 'ok' });
    const client = new RestClient(BASE);
    await client.connection.connect(BASE);
    return client;
}

describe('RestClient.rag — REST wire', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('ingestDocument POSTs /v1/rag/ingest with the snake_case body', async () => {
        const client = await connectedClient();
        const calls = stubFetch(200, { document_id: 'doc-1', chunk_count: 3, namespace: 'kb' });

        const resp = await client.rag!.ingestDocument({
            documentId: 'doc-1',
            text: 'hello world',
            namespace: 'kb',
            model: 'm',
            provider: 'p',
            metadata: { sourceFile: 'a.txt' },
            chunkStrategy: 'fixed',
            chunkSize: 128,
            chunkOverlap: 16,
            chunkMinSize: 8,
        });

        expect(calls).toHaveLength(1);
        expect(calls[0]!.method).toBe('POST');
        expect(new URL(calls[0]!.url).pathname).toBe('/v1/rag/ingest');
        expect(calls[0]!.body).toEqual({
            document_id: 'doc-1',
            text: 'hello world',
            namespace: 'kb',
            model: 'm',
            provider: 'p',
            // Metadata keys are the user's and travel unchanged.
            metadata: { sourceFile: 'a.txt' },
            chunk_strategy: 'fixed',
            chunk_size: 128,
            chunk_overlap: 16,
            chunk_min_size: 8,
        });
        expect(resp).toEqual({ documentId: 'doc-1', chunkCount: 3, namespace: 'kb' });
    });

    it('query POSTs /v1/rag/query and keeps the server order', async () => {
        const client = await connectedClient();
        const calls = stubFetch(200, {
            results: [
                { chunk_text: 'b', score: 0.2, document_id: 'd2', chunk_index: 1 },
                { chunk_text: 'a', score: 0.9, document_id: 'd1', chunk_index: 0, metadata: { lang: 'en' } },
            ],
        });

        const resp = await client.rag!.query({
            query: 'what', namespace: 'kb', topK: 2, filter: { docType: 'faq' },
        });

        expect(calls[0]!.method).toBe('POST');
        expect(new URL(calls[0]!.url).pathname).toBe('/v1/rag/query');
        expect(calls[0]!.body).toEqual({
            query: 'what', namespace: 'kb', top_k: 2, filter: { docType: 'faq' },
        });
        expect(resp.results.map((r) => r.documentId)).toEqual(['d2', 'd1']);
        expect(resp.results[1]).toEqual({
            chunkText: 'a', score: 0.9, documentId: 'd1', chunkIndex: 0, metadata: { lang: 'en' },
        });
    });

    it('query answers an empty list when the server sends null results', async () => {
        const client = await connectedClient();
        stubFetch(200, { results: null });

        const resp = await client.rag!.query({ query: 'q', namespace: 'kb' });

        expect(resp.results).toEqual([]);
    });

    it('listDocuments GETs /v1/rag/documents with namespace, limit and offset', async () => {
        const client = await connectedClient();
        const calls = stubFetch(200, {
            documents: [{ id: 'd1', namespace: 'kb', chunk_count: 4, metadata: { k: 'v' } }],
            total: 11,
        });

        const resp = await client.rag!.listDocuments({ namespace: 'kb', limit: 10, offset: 10 });

        expect(calls[0]!.method).toBe('GET');
        const url = new URL(calls[0]!.url);
        expect(url.pathname).toBe('/v1/rag/documents');
        expect(url.searchParams.get('namespace')).toBe('kb');
        expect(url.searchParams.get('limit')).toBe('10');
        expect(url.searchParams.get('offset')).toBe('10');
        expect(calls[0]!.body).toBeUndefined();
        expect(resp).toEqual({
            documents: [{ id: 'd1', namespace: 'kb', chunkCount: 4, metadata: { k: 'v' } }],
            total: 11,
        });
    });

    it('listDocuments answers an empty page when the server sends null documents', async () => {
        const client = await connectedClient();
        stubFetch(200, { documents: null, total: 0 });

        expect(await client.rag!.listDocuments({ namespace: 'kb' })).toEqual({ documents: [], total: 0 });
    });

    it('ingest 400 and 404 are RAGIngestError carrying the server reason', async () => {
        const client = await connectedClient();
        for (const status of [400, 404]) {
            stubFetch(status, { error: 'chunk_size must be positive' });
            const err = await client.rag!.ingestDocument({ documentId: 'd', text: 'x', namespace: 'kb' })
                .catch((e: unknown) => e);
            expect(err).toBeInstanceOf(RAGIngestError);
            expect(err).not.toBeInstanceOf(DocumentTooLargeError);
            expect((err as RAGIngestError).documentId).toBe('d');
        }
    });

    it('ingest 413 is DocumentTooLargeError', async () => {
        const client = await connectedClient();
        stubFetch(413, { error: 'document too large' });

        const err = await client.rag!.ingestDocument({ documentId: 'big', text: 'x', namespace: 'kb' })
            .catch((e: unknown) => e);

        expect(err).toBeInstanceOf(DocumentTooLargeError);
        expect(err).toBeInstanceOf(RAGIngestError);
        expect((err as DocumentTooLargeError).documentId).toBe('big');
    });

    it('query 404 is NamespaceNotFoundError', async () => {
        const client = await connectedClient();
        stubFetch(404, { error: 'namespace not found' });

        const err = await client.rag!.query({ query: 'q', namespace: 'nope' }).catch((e: unknown) => e);

        expect(err).toBeInstanceOf(NamespaceNotFoundError);
        expect((err as NamespaceNotFoundError).namespace).toBe('nope');
    });

    it('list 404 (route unregistered) and 501 are NotImplementedError', async () => {
        const client = await connectedClient();
        for (const status of [404, 501]) {
            stubFetch(status, '404 page not found');
            const err = await client.rag!.listDocuments({ namespace: 'kb' }).catch((e: unknown) => e);
            expect(err).toBeInstanceOf(NotImplementedError);
        }
    });

    it('other statuses stay TransportError with the status', async () => {
        const client = await connectedClient();
        stubFetch(403, { error: 'permission denied' });

        const err = await client.rag!.query({ query: 'q', namespace: 'kb' }).catch((e: unknown) => e);

        expect(err).toBeInstanceOf(TransportError);
        expect((err as TransportError).statusCode).toBe(403);
    });

    it('deleteDocument POSTs /v1/rag/documents/delete with the JSON body docs/rag/api.md specifies', async () => {
        // Ruling 1888, QR-12a (a): the body carries document_id and namespace;
        // nothing travels in the path or the query.
        const client = await connectedClient();
        const calls = stubFetch(200, { document_id: 'doc 1/a', chunks_removed: 37 });

        const resp = await client.rag!.deleteDocument({ documentId: 'doc 1/a', namespace: 'kb' });

        expect(calls).toHaveLength(1);
        expect(calls[0]!.method).toBe('POST');
        const url = new URL(calls[0]!.url);
        expect(url.pathname).toBe('/v1/rag/documents/delete');
        expect(url.search).toBe('');
        expect(calls[0]!.headers.get('Content-Type')).toBe('application/json');
        expect(calls[0]!.body).toEqual({ document_id: 'doc 1/a', namespace: 'kb' });
        expect(resp).toEqual({ documentId: 'doc 1/a', chunksRemoved: 37 });
    });

    it('deleteDocument 404 is RAGDocumentNotFoundError', async () => {
        const client = await connectedClient();
        stubFetch(404, { error: 'rag document not found: gone' });

        const err = await client.rag!.deleteDocument({ documentId: 'gone', namespace: 'kb' })
            .catch((e: unknown) => e);

        expect(err).toBeInstanceOf(RAGDocumentNotFoundError);
        expect((err as RAGDocumentNotFoundError).documentId).toBe('gone');
    });

    it('deleteDocument 501 is NotImplementedError', async () => {
        const client = await connectedClient();
        stubFetch(501, { error: 'rag service not implemented' });

        const err = await client.rag!.deleteDocument({ documentId: 'd', namespace: 'kb' })
            .catch((e: unknown) => e);

        expect(err).toBeInstanceOf(NotImplementedError);
    });

    it('deleteDocument 400 stays TransportError with the status', async () => {
        const client = await connectedClient();
        stubFetch(400, { error: 'read body' });

        const err = await client.rag!.deleteDocument({ documentId: 'd', namespace: 'kb' })
            .catch((e: unknown) => e);

        expect(err).toBeInstanceOf(TransportError);
        expect((err as TransportError).statusCode).toBe(400);
    });

    it('an unscoped client sends no X-QRDB-Database on RAG calls', async () => {
        const client = await connectedClient();
        const calls = stubFetch(200, { results: [], documents: [], total: 0 });

        await client.rag!.query({ query: 'q', namespace: 'kb' });
        await client.rag!.listDocuments({ namespace: 'kb' });

        for (const c of calls) {
            expect(c.headers.get('X-QRDB-Database')).toBeNull();
        }
    });

    it('a databaseScoped client sends X-QRDB-Database on every RAG call', async () => {
        const client = await connectedClient();
        const calls = stubFetch(200, { document_id: 'd', chunk_count: 1, namespace: 'kb', results: [], documents: [], total: 0, chunks_removed: 1 });
        const rag = client.databaseScoped('db2').rag!;

        await rag.ingestDocument({ documentId: 'd', text: 'x', namespace: 'kb' });
        await rag.query({ query: 'q', namespace: 'kb' });
        await rag.listDocuments({ namespace: 'kb' });
        await rag.deleteDocument({ documentId: 'd', namespace: 'kb' });

        expect(calls).toHaveLength(4);
        for (const c of calls) {
            expect(c.headers.get('X-QRDB-Database')).toBe('db2');
        }
    });
});
