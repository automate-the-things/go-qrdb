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

package seed

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/testutil/formatgolden"
)

// The seed document golden fixture is the signed payload of a seed (the
// Document JSON) for two tenants: one whose first Admin presents a
// certificate, with a custom role, an assignment and a database, and one
// whose first Admin is bound by a CSR. The test certificates and CSR are
// generated with fresh keys, so their PEM text is taken from the fixture: the
// guard re-encodes the fixture's document byte for byte, encodes today's
// document and compares everything but the PEM text, and checks every
// fixture decodes strictly and validates with current code.
const (
	seedDocumentFormat       = "seed-document"
	seedDocumentVersionConst = "seed.DocumentVersion"
)

// goldenSeedDocument is the document the fixture holds.
func goldenSeedDocument(t *testing.T) Document {
	t.Helper()
	return Document{
		Version:         DocumentVersion,
		SignatureScheme: testScheme,
		Tenants: []Tenant{
			{
				ID:          "acme",
				DisplayName: "Acme Corp",
				FirstAdmin:  FirstAdmin{Username: "alice", CertPEM: testCertPEM(t), TrustAnchorsPEM: testCertPEM(t)},
				Roles:       []Role{{Name: "reader", Permissions: []string{"db:read"}}},
				Assignments: []Assignment{{Username: "alice", Role: "reader"}},
				Databases:   []Database{{Name: "orders"}},
			},
			{
				ID:         "globex",
				FirstAdmin: FirstAdmin{Username: "bob", CSRPEM: testCSRPEM(t)},
				Databases:  []Database{{Name: "ledger"}},
			},
		},
	}
}

// decodeSeedDocument reads a document as Open does: strictly, then
// validated.
func decodeSeedDocument(raw []byte) (Document, error) {
	var doc Document
	if err := strictUnmarshal(raw, &doc); err != nil {
		return Document{}, err
	}
	if err := validate(&doc); err != nil {
		return Document{}, err
	}
	return doc, nil
}

func encodeSeedDocument(t *testing.T, doc Document) []byte {
	t.Helper()
	b, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		t.Fatalf("marshal seed document: %v", err)
	}
	return append(b, '\n')
}

// withoutPEM returns the document's JSON with its PEM text cleared, the part
// of the golden document that is deterministic.
func withoutPEM(t *testing.T, doc Document) []byte {
	t.Helper()
	doc.Tenants = append([]Tenant(nil), doc.Tenants...)
	for i := range doc.Tenants {
		a := &doc.Tenants[i].FirstAdmin
		for _, p := range []*string{&a.CertPEM, &a.CSRPEM, &a.ChainPEM, &a.TrustAnchorsPEM} {
			if *p != "" {
				*p = "PEM"
			}
		}
	}
	b, err := json.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal seed document: %v", err)
	}
	return b
}

// TestSeedDocument_Current guards the seed document at DocumentVersion: a
// change to its encoding without a version bump fails here.
func TestSeedDocument_Current(t *testing.T) {
	fresh := goldenSeedDocument(t)
	doc := formatgolden.Value(t, seedDocumentFormat, DocumentVersion, "json",
		decodeSeedDocument, func() Document { return fresh })
	formatgolden.Current(t, seedDocumentFormat, seedDocumentVersionConst, DocumentVersion, "json", encodeSeedDocument(t, doc))

	if got, want := withoutPEM(t, fresh), withoutPEM(t, doc); !bytes.Equal(got, want) {
		t.Fatalf("the seed document encodes as %s, golden fixture has %s.\n%s",
			got, want, formatgolden.Advice(seedDocumentFormat, seedDocumentVersionConst))
	}
}

// TestSeedDocument_Fixtures decodes and validates every checked-in seed
// document with current code and reads the golden fields back.
func TestSeedDocument_Fixtures(t *testing.T) {
	for _, f := range formatgolden.Fixtures(t, seedDocumentFormat) {
		doc, err := decodeSeedDocument(f.Data)
		if err != nil {
			formatgolden.DecodeFailed(t, seedDocumentFormat, seedDocumentVersionConst, f, err)
		}
		field := func(name string, got, want any) {
			t.Helper()
			formatgolden.Field(t, seedDocumentFormat, seedDocumentVersionConst, f, name, got, want)
		}
		field("version", doc.Version, f.Version)
		field("signature_scheme", doc.SignatureScheme, testScheme)
		field("tenant count", len(doc.Tenants), 2)
		acme, globex := doc.Tenants[0], doc.Tenants[1]
		field("tenant 0 id", acme.ID, "acme")
		field("tenant 0 display_name", acme.DisplayName, "Acme Corp")
		field("tenant 0 first_admin username", acme.FirstAdmin.Username, "alice")
		field("tenant 0 first_admin has cert_pem", acme.FirstAdmin.CertPEM != "", true)
		field("tenant 0 first_admin has trust_anchors_pem", acme.FirstAdmin.TrustAnchorsPEM != "", true)
		field("tenant 0 roles", acme.Roles, []Role{{Name: "reader", Permissions: []string{"db:read"}}})
		field("tenant 0 assignments", acme.Assignments, []Assignment{{Username: "alice", Role: "reader"}})
		field("tenant 0 databases", acme.Databases, []Database{{Name: "orders"}})
		field("tenant 1 id", globex.ID, "globex")
		field("tenant 1 first_admin username", globex.FirstAdmin.Username, "bob")
		field("tenant 1 first_admin has csr_pem", globex.FirstAdmin.CSRPEM != "", true)
		field("tenant 1 databases", globex.Databases, []Database{{Name: "ledger"}})
	}
}
