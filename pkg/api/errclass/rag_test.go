// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package errclass

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/rag"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestClassify_RAGIngestRefusals pins the classes of an ingest the request
// itself decides: a document over max_document_size is TooLarge (413,
// RESOURCE_EXHAUSTED) and a chunking failure is the caller's input
// (InvalidArgument). Both arrive wrapped in the service's RAGIngestError, so
// the wrapped form is what a transport sees.
func TestClassify_RAGIngestRefusals(t *testing.T) {
	tooLarge := &rag.DocumentTooLargeError{Size: 2048, MaxSize: 1024}
	chunking := &rag.ChunkingError{Cause: errors.New("chunk size must be positive")}
	cases := []struct {
		name string
		err  error
		want Class
	}{
		{"document too large", tooLarge, TooLarge},
		{"document too large, wrapped", &service.RAGIngestError{Cause: tooLarge}, TooLarge},
		{"chunking", chunking, InvalidArgument},
		{"chunking, wrapped", &service.RAGIngestError{Cause: chunking}, InvalidArgument},
	}
	for _, tc := range cases {
		if got := Classify(tc.err); got != tc.want {
			t.Errorf("%s: Classify(%T) = %v, want %v", tc.name, tc.err, got, tc.want)
		}
	}
}

// TestClassify_RAGStoreFailureIsNotTheCaller pins that a chunk or vector
// store failure is not reported as the caller's input: it carries no class of
// its own, so an unrecognised cause is a server fault.
func TestClassify_RAGStoreFailureIsNotTheCaller(t *testing.T) {
	err := &service.RAGIngestError{Cause: &rag.StoreError{Op: "store chunk text", Cause: errors.New("disk")}}
	if got := Classify(err); got == InvalidArgument || got == TooLarge {
		t.Errorf("Classify(store failure) = %v, want a server-side class", got)
	}
}
