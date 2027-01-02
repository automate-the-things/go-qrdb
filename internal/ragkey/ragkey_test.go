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

package ragkey

import (
	"context"
	"strings"
	"testing"
	"unicode/utf8"
)

// names holds namespaces and document IDs whose joined forms meet: colons, the
// words and numbers the keys end with, and the encoder's own end mark.
var names = []string{
	"a", "b", "c", "a:b", "b:c", "a:b:c", ":", "a:", ":a", "meta", "a:meta", "0", "a:0",
	"record", "chunk", "a\x00", "a\x00\x00", "a\x00\x00b", "\x00", "a\x00\xff", "é", "",
	"\x01", "\x01a", "a\x00\x01", "a\x00\x01b", "\x00\x00\x01",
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

// A generic list or scan carries its keys as text, so the key of a name that is
// valid text is valid text too, a zero byte in the name included.
func TestLayout_KeyOfTextIsText(t *testing.T) {
	for _, l := range []Layout{Members, Colon} {
		for _, ns := range names {
			for _, doc := range names {
				if !utf8.ValidString(ns) || !utf8.ValidString(doc) {
					continue
				}
				for _, key := range []string{
					l.NamespacePrefix(ns), l.DocumentPrefix(ns, doc), l.ChunkPrefix(ns, doc),
					l.Record(ns, doc), l.Chunk(ns, doc, 7),
				} {
					if !utf8.ValidString(key) {
						t.Errorf("layout %v: key %q of %q/%q is not valid UTF-8", l, key, ns, doc)
					}
				}
			}
		}
	}
	if got, want := Members.Record("a\x00b", "c"), "rag:a\x00\x01b\x00\x00c\x00\x00record\x00\x00"; got != want {
		t.Errorf("record key = %q, want %q", got, want)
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

// Every pair of documents that meets in one key is reported as sharing it, and
// a document without a colon in its names never is.
func TestLayout_Shared(t *testing.T) {
	owner := make(map[string][2]string)
	for _, ns := range names {
		for _, doc := range names {
			if Members.Shared(ns, doc) {
				t.Errorf("Members reports the keys of %q/%q as shared", ns, doc)
			}
			if !strings.Contains(ns+doc, ":") && Colon.Shared(ns, doc) {
				t.Errorf("Colon reports the keys of %q/%q as shared", ns, doc)
			}
			key := Colon.Record(ns, doc)
			other, taken := owner[key]
			if taken && (!Colon.Shared(ns, doc) || !Colon.Shared(other[0], other[1])) {
				t.Errorf("%q and %q/%q share key %q unreported", other, ns, doc, key)
			}
			owner[key] = [2]string{ns, doc}
		}
	}
	if !Colon.Shared("a", "b:c") || !Colon.Shared("a:b", "c") {
		t.Error("two documents that share a key are not reported")
	}
}

func TestLayout_DocumentPrefix(t *testing.T) {
	for _, l := range []Layout{Members, Colon} {
		prefix := l.DocumentPrefix("a", "b")
		for _, key := range []string{l.Record("a", "b"), l.Chunk("a", "b", 0), l.Chunk("a", "b", 12)} {
			if !strings.HasPrefix(key, prefix) {
				t.Errorf("layout %v: key %q is not under %q", l, key, prefix)
			}
		}
		for _, key := range []string{l.Record("a", "bc"), l.Record("a", "c"), l.Chunk("ab", "b", 0)} {
			if strings.HasPrefix(key, prefix) {
				t.Errorf("layout %v: key %q of another document is under %q", l, key, prefix)
			}
		}
	}
}

func TestLayout_Other(t *testing.T) {
	if Members.Other() != Colon || Colon.Other() != Members {
		t.Errorf("Other = %v and %v, want each the other layout", Members.Other(), Colon.Other())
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
