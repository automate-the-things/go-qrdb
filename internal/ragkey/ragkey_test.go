// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package ragkey

import (
	"context"
	"strings"
	"testing"
)

// names holds namespaces and document IDs whose joined forms meet: colons, the
// words and numbers the keys end with, and the encoder's own end mark.
var names = []string{
	"a", "b", "c", "a:b", "b:c", "a:b:c", ":", "a:", ":a", "meta", "a:meta", "0", "a:0",
	"record", "chunk", "a\x00", "a\x00\x00", "a\x00\x00b", "\x00", "a\x00\xff", "é", "",
}

// The stored form is part of the on-disk format: a change to it strands every
// document stored before.
func TestLayout_StoredForm(t *testing.T) {
	for _, tc := range []struct{ name, got, want string }{
		{"record", Members.Record("a", "b:c"), "rag:a\x00\x00b:c\x00\x00record\x00\x00"},
		{"chunk", Members.Chunk("a", "b:c", 12), "rag:a\x00\x00b:c\x00\x00chunk\x00\x0012\x00\x00"},
		{"colon record", Colon.Record("a", "b"), "rag:a:b:meta"},
		{"colon chunk", Colon.Chunk("a", "b", 12), "rag:a:b:12"},
	} {
		if tc.got != tc.want {
			t.Errorf("%s key = %q, want %q", tc.name, tc.got, tc.want)
		}
	}
}

func TestMembers_NoTwoDocumentsShareAKey(t *testing.T) {
	owner := make(map[string]string)
	for _, ns := range names {
		for _, doc := range names {
			for _, key := range []string{Members.Record(ns, doc), Members.Chunk(ns, doc, 0), Members.Chunk(ns, doc, 10)} {
				who := strings.Join([]string{ns, doc}, "\x01")
				if other, taken := owner[key]; taken {
					t.Errorf("documents %q and %q share key %q", other, who, key)
				}
				owner[key] = who
			}
		}
	}
	if Colon.Record("a", "b:c") != Colon.Record("a:b", "c") {
		t.Error("the previous layout no longer shares the key this layout tells apart")
	}
}

// Every key is read back as exactly the document, and kind, it was built for.
func TestMembers_ReadsOnlyItsOwnKeys(t *testing.T) {
	for _, ns := range names {
		for _, doc := range names {
			record, chunk := Members.Record(ns, doc), Members.Chunk(ns, doc, 7)
			for _, in := range names {
				got, ok := Members.RecordDocument(record, in)
				if ok != (in == ns) || (ok && got != doc) {
					t.Errorf("record of %q/%q read in namespace %q = %q, %v", ns, doc, in, got, ok)
				}
				if got, ok := Members.RecordDocument(chunk, in); ok {
					t.Errorf("chunk of %q/%q read as the record of %q", ns, doc, got)
				}
				n, ok := Members.ChunkNumber(chunk, ns, in)
				if ok != (in == doc) || (ok && n != 7) {
					t.Errorf("chunk 7 of %q/%q read for document %q = %d, %v", ns, doc, in, n, ok)
				}
			}
			if _, ok := Members.ChunkNumber(record, ns, doc); ok {
				t.Errorf("record of %q/%q read as a chunk", ns, doc)
			}
		}
	}
}

func TestMembers_RefusesMalformedKeys(t *testing.T) {
	for _, key := range []string{
		"", "rag:", Members.NamespacePrefix("a"), Members.NamespacePrefix("a") + "b",
		Members.Record("a", "b") + "x", Colon.Record("a", "b"),
	} {
		if doc, ok := Members.RecordDocument(key, "a"); ok {
			t.Errorf("RecordDocument(%q) = %q, want refusal", key, doc)
		}
	}
	prefix := Members.ChunkPrefix("a", "b")
	for _, rest := range []string{"", "1", "x\x00\x00", "01\x00\x00", "-1\x00\x00", "1\x00\x00x"} {
		if n, ok := Members.ChunkNumber(prefix+rest, "a", "b"); ok {
			t.Errorf("ChunkNumber(%q) = %d, want refusal", prefix+rest, n)
		}
	}
}

func TestColon_ReadsItsKeys(t *testing.T) {
	if doc, ok := Colon.RecordDocument("rag:a:b:meta", "a"); !ok || doc != "b" {
		t.Errorf("RecordDocument = %q, %v", doc, ok)
	}
	if n, ok := Colon.ChunkNumber("rag:a:b:12", "a", "b"); !ok || n != 12 {
		t.Errorf("ChunkNumber = %d, %v", n, ok)
	}
	for _, key := range []string{"rag:a:b:0", "rag:z:b:meta", Members.Record("a", "b")} {
		if doc, ok := Colon.RecordDocument(key, "a"); ok {
			t.Errorf("RecordDocument(%q) = %q, want refusal", key, doc)
		}
	}
	// "rag:a:b:c:0" is chunk 0 of document "b:c", not a chunk of "b".
	for _, key := range []string{"rag:a:b:c:0", "rag:a:b:meta", "rag:a:b:01", "rag:a:b:", Members.Chunk("a", "b", 0)} {
		if n, ok := Colon.ChunkNumber(key, "a", "b"); ok {
			t.Errorf("ChunkNumber(%q) = %d, want refusal", key, n)
		}
	}
}

func TestFromContext(t *testing.T) {
	ctx := context.Background()
	if got := FromContext(ctx); got != Members {
		t.Errorf("layout of a plain context = %v, want Members", got)
	}
	if got := FromContext(WithLayout(ctx, Colon)); got != Colon {
		t.Errorf("layout = %v, want Colon", got)
	}
}
