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

package delegation

import (
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"golang.org/x/crypto/cryptobyte"
	cbasn1 "golang.org/x/crypto/cryptobyte/asn1"
)

func recordsGrant() Grant {
	g := validGrant()
	g.Holders = []Record{{Tenant: "system", ID: "h1"}, {Tenant: "acme", ID: "h2"}}
	g.Maker = Record{Tenant: "acme", ID: "m1"}
	return g
}

func grantVersion(t *testing.T, g Grant) (version int64, value []byte) {
	t.Helper()
	ext, err := g.Extension()
	if err != nil {
		t.Fatal(err)
	}
	in, seq := cryptobyte.String(ext.Value), cryptobyte.String(nil)
	if !in.ReadASN1(&seq, cbasn1.SEQUENCE) || !seq.ReadASN1Integer(&version) {
		t.Fatal("the extension has no version")
	}
	return version, ext.Value
}

// A grant that names records says so with its version, so that a member that
// does not know them refuses it; one that names none keeps the first form.
func TestGrant_RecordsRoundTrip(t *testing.T) {
	holder, maker := recordsGrant(), recordsGrant()
	holder.Maker = Record{}
	maker.Holders = nil
	for name, tc := range map[string]struct {
		grant   Grant
		version int64
	}{
		"none":         {validGrant(), Version},
		"both":         {recordsGrant(), RecordsVersion},
		"holders only": {holder, RecordsVersion},
		"maker only":   {maker, RecordsVersion},
	} {
		version, _ := grantVersion(t, tc.grant)
		if version != tc.version || tc.grant.NamesRecords() != (tc.version == RecordsVersion) {
			t.Errorf("%s: version = %d, NamesRecords = %v; want version %d", name, version, tc.grant.NamesRecords(), tc.version)
		}
		ext, err := tc.grant.Extension()
		if err != nil {
			t.Fatal(err)
		}
		leaf, _ := issue(t, time.Hour, ext)
		got, found, err := FromCertificate(leaf)
		if err != nil || !found || !reflect.DeepEqual(got, tc.grant) {
			t.Errorf("%s: FromCertificate = %+v, %v, %v; want %+v", name, got, found, err, tc.grant)
		}
	}
}

func TestFromCertificate_RefusesMalformedRecords(t *testing.T) {
	build := func(version int64, rest func(b *cryptobyte.Builder)) []byte {
		var b cryptobyte.Builder
		b.AddASN1(cbasn1.SEQUENCE, func(b *cryptobyte.Builder) {
			b.AddASN1Int64(version)
			addUTF8(b, "acme")
			addUTF8(b, "xkms")
			b.AddASN1(cbasn1.SEQUENCE, func(b *cryptobyte.Builder) { addUTF8(b, "kv:read") })
			rest(b)
		})
		der, err := b.Bytes()
		if err != nil {
			t.Fatal(err)
		}
		return der
	}
	holders := func(records ...Record) func(*cryptobyte.Builder) {
		return func(b *cryptobyte.Builder) {
			b.AddASN1(cbasn1.SEQUENCE, func(b *cryptobyte.Builder) {
				for _, r := range records {
					addRecord(b, r)
				}
			})
		}
	}
	one := holders(Record{Tenant: "acme", ID: "h"})
	for name, value := range map[string][]byte{
		"records in the first form": build(Version, one),
		"no records":                build(RecordsVersion, func(*cryptobyte.Builder) {}),
		"an empty record list":      build(RecordsVersion, holders()),
		"a version not known":       build(RecordsVersion+1, one),
		"a holder that is no record": build(RecordsVersion, func(b *cryptobyte.Builder) {
			b.AddASN1(cbasn1.SEQUENCE, func(b *cryptobyte.Builder) { addUTF8(b, "h") })
		}),
		"a maker with more in it": build(RecordsVersion, func(b *cryptobyte.Builder) {
			one(b)
			b.AddASN1(cbasn1.SEQUENCE, func(b *cryptobyte.Builder) {
				addUTF8(b, "acme")
				addUTF8(b, "m")
				addUTF8(b, "more")
			})
		}),
		"content after the maker": build(RecordsVersion, func(b *cryptobyte.Builder) {
			one(b)
			addRecord(b, Record{Tenant: "acme", ID: "m"})
			addUTF8(b, "more")
		}),
	} {
		leaf := &x509.Certificate{Extensions: []pkix.Extension{{Id: OID, Critical: true, Value: value}}}
		_, found, err := FromCertificate(leaf)
		var extErr *ExtensionError
		if !found || !errors.As(err, &extErr) {
			t.Errorf("%s: FromCertificate = %v, %v; want found with *ExtensionError", name, found, err)
		}
	}
}

func TestGrant_ValidateRefusesEachMalformedRecord(t *testing.T) {
	for name, mutate := range map[string]func(*Grant){
		"a holder with no tenant":      func(g *Grant) { g.Holders[0].Tenant = "" },
		"a holder with no identifier":  func(g *Grant) { g.Holders[0].ID = "" },
		"two holders of one tenant":    func(g *Grant) { g.Holders[0].Tenant = "acme" },
		"three holders":                func(g *Grant) { g.Holders = append(g.Holders, Record{Tenant: "acme", ID: "h3"}) },
		"a maker with no identifier":   func(g *Grant) { g.Maker.ID = "" },
		"a maker of another tenant":    func(g *Grant) { g.Maker.Tenant = "globex" },
		"an identifier that is a list": func(g *Grant) { g.Maker.ID = "m 1" },
	} {
		g := recordsGrant()
		mutate(&g)
		var gErr *GrantError
		if err := g.Validate(); !errors.As(err, &gErr) {
			t.Errorf("%s: Validate = %v, want *GrantError", name, err)
		}
	}
	if err := recordsGrant().Validate(); err != nil {
		t.Fatalf("a well-formed grant is refused: %v", err)
	}
}

// Everything a policy mints rests on the principal that wrote the policy.
func TestPolicy_BoundCarriesItsMaker(t *testing.T) {
	p := Policy{Tenant: "acme", Principal: "xkms", Scope: []string{"kv:read"}, TTL: time.Hour}
	bare, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(bare), "maker") {
		t.Errorf("a policy without a maker is stored as %s", bare)
	}
	p.Maker = Record{Tenant: "acme", ID: "m1"}
	stored, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	var back Policy
	if err := json.Unmarshal(stored, &back); err != nil || back.Maker != p.Maker {
		t.Fatalf("stored maker = %+v, %v", back.Maker, err)
	}
	g, _, err := back.Bound(nil, 0)
	if err != nil || g.Maker != p.Maker {
		t.Fatalf("Bound = %+v, %v; want maker %+v", g, err, p.Maker)
	}
}
