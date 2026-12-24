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

package seed

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/role"
)

func TestErrorsNameTheirCause(t *testing.T) {
	cause := errors.New("the cause")
	cases := []struct {
		err  error
		want string
	}{
		{&NoVerifierError{}, "no seed verifier"},
		{&MalformedSeedError{Reason: "bad json"}, "malformed: bad json"},
		{&SchemeRefusedError{Scheme: "rsa"}, `"rsa"`},
		{&VerificationError{Scheme: "ed25519", Cause: cause}, "(ed25519) failed verification: the cause"},
		{&PrivateKeyError{Where: "payload"}, "private key (payload)"},
		{&InvalidSeedError{Reason: "no tenants"}, "invalid: no tenants"},
		{&UnverifiedSeedError{}, "not opened through a verifier"},
		{&SeedMismatchError{Applied: "aaa", Presented: "bbb"}, "seed aaa; refused seed bbb"},
		{&SeedInProgressError{Digest: "aaa", Holder: "node-2"}, "aaa is being applied by node-2"},
		{&ClusterInitialisedError{Tenants: []string{"initech"}}, "[initech]"},
		{&ApplyError{Step: "tenant acme", Cause: cause, RolledBack: true}, "tenant acme: the cause (rolled back)"},
		{&ApplyError{Step: "tenant acme", Cause: cause, RollbackErr: errors.New("stuck")}, "(rollback incomplete: stuck)"},
		{&LedgerError{Op: "claim", Cause: cause}, "ledger claim: the cause"},
	}
	for _, c := range cases {
		if msg := c.err.Error(); !strings.HasPrefix(msg, "firstboot seed: ") || !strings.Contains(msg, c.want) {
			t.Errorf("%T: message %q, want it to contain %q", c.err, msg, c.want)
		}
	}
	for _, err := range []error{
		&VerificationError{Cause: cause},
		&ApplyError{Cause: cause},
		&LedgerError{Cause: cause},
	} {
		if !errors.Is(err, cause) {
			t.Errorf("%T does not unwrap to its cause", err)
		}
	}
}

func TestItemStringNamesItsParts(t *testing.T) {
	cases := map[Item]string{
		{Kind: KindTenant, Tenant: "acme"}:                                "tenant acme",
		{Kind: KindDatabase, Tenant: "acme", Name: "orders"}:              "database acme/orders",
		{Kind: KindAssignment, Tenant: "acme", Name: "alice", Role: "rd"}: "assignment acme/alice=rd",
	}
	for it, want := range cases {
		if got := it.String(); got != want {
			t.Errorf("%#v.String() = %q, want %q", it, got, want)
		}
	}
}

func TestOpenVerifiesThroughAVerifierFunc(t *testing.T) {
	s := newSigner(t)
	var gotScheme string
	v := VerifierFunc(func(ctx context.Context, scheme string, pae []byte, sigs []Signature) error {
		gotScheme = scheme
		return s.v.VerifySeed(ctx, scheme, pae, sigs)
	})
	if _, err := Open(context.Background(), s.sealDoc(t, testDoc(t)), v, testPolicy); err != nil || gotScheme != testScheme {
		t.Fatalf("Open: %v (scheme %q)", err, gotScheme)
	}
	refused := errors.New("refused by the func")
	v = VerifierFunc(func(context.Context, string, []byte, []Signature) error { return refused })
	_, err := Open(context.Background(), s.sealDoc(t, testDoc(t)), v, testPolicy)
	var want *VerificationError
	if !errors.As(err, &want) || !errors.Is(err, refused) {
		t.Fatalf("err = %v, want *VerificationError wrapping the func's error", err)
	}
}

func TestOpenRefusesAMalformedEnvelope(t *testing.T) {
	s := newSigner(t)
	good, err := json.Marshal(testDoc(t))
	if err != nil {
		t.Fatal(err)
	}
	envelope := func(edit func(*Envelope)) []byte {
		env := Envelope{PayloadType: PayloadType, Payload: base64.StdEncoding.EncodeToString(good),
			Signatures: []Signature{{Sig: []byte("sig")}}}
		edit(&env)
		raw, err := json.Marshal(env)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	cases := map[string][]byte{
		"not json":           []byte("not json"),
		"trailing data":      append(s.seal(t, good), []byte(` {}`)...),
		"trailing brace":     append(s.seal(t, good), '}'),
		"trailing bracket":   append(s.seal(t, good), []byte(` ]`)...),
		"unknown field":      []byte(`{"payloadType":"x","payload":"","signatures":[],"extra":1}`),
		"other payload type": envelope(func(e *Envelope) { e.PayloadType = "application/json" }),
		"payload not base64": envelope(func(e *Envelope) { e.Payload = "!!!" }),
		"no signatures":      envelope(func(e *Envelope) { e.Signatures = nil }),
		"empty signature":    envelope(func(e *Envelope) { e.Signatures = append(e.Signatures, Signature{KeyID: "k2"}) }),
		"payload not json":   s.seal(t, []byte("not json")),
	}
	for name, raw := range cases {
		s.v.calls = 0
		_, err := Open(context.Background(), raw, s.v, testPolicy)
		var want *MalformedSeedError
		if !errors.As(err, &want) {
			t.Errorf("%s: err = %v, want *MalformedSeedError", name, err)
		}
		if s.v.calls != 0 {
			t.Errorf("%s: the verifier ran on a malformed envelope", name)
		}
	}
}

func TestOpenRefusesInvalidItems(t *testing.T) {
	s := newSigner(t)
	builtIn := role.BuiltInRoles("")[0].Name
	garbageCert := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("garbage")}))
	garbageCSR := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: []byte("garbage")}))
	cases := map[string]func(*Document){
		"invalid tenant id":      func(d *Document) { d.Tenants[0].ID = ".." },
		"admin with no username": func(d *Document) { d.Tenants[0].FirstAdmin.Username = " " },
		"cert not PEM":           func(d *Document) { d.Tenants[0].FirstAdmin.CertPEM = "not pem" },
		"cert of another type":   func(d *Document) { d.Tenants[0].FirstAdmin.CertPEM = d.Tenants[1].FirstAdmin.CSRPEM },
		"cert, two blocks":       func(d *Document) { d.Tenants[0].FirstAdmin.CertPEM += d.Tenants[0].FirstAdmin.TrustAnchorsPEM },
		"cert does not parse":    func(d *Document) { d.Tenants[0].FirstAdmin.CertPEM = garbageCert },
		"CSR does not parse":     func(d *Document) { d.Tenants[1].FirstAdmin.CSRPEM = garbageCSR },
		"CSR not PEM":            func(d *Document) { d.Tenants[1].FirstAdmin.CSRPEM = "not pem" },
		"anchors not PEM":        func(d *Document) { d.Tenants[0].FirstAdmin.TrustAnchorsPEM = "not pem" },
		"anchor does not parse":  func(d *Document) { d.Tenants[0].FirstAdmin.TrustAnchorsPEM = garbageCert },
		"role with no name":      func(d *Document) { d.Tenants[0].Roles[0].Name = " " },
		"built-in role":          func(d *Document) { d.Tenants[0].Roles[0].Name = builtIn },
		"role listed twice":      func(d *Document) { d.Tenants[0].Roles = append(d.Tenants[0].Roles, d.Tenants[0].Roles[0]) },
		"role grants nothing":    func(d *Document) { d.Tenants[0].Roles[0].Permissions = nil },
		"assignment twice": func(d *Document) {
			d.Tenants[0].Assignments = append(d.Tenants[0].Assignments, d.Tenants[0].Assignments[0])
		},
		"database with no name": func(d *Document) { d.Tenants[0].Databases[0].Name = "" },
		"database twice": func(d *Document) {
			d.Tenants[0].Databases = append(d.Tenants[0].Databases, d.Tenants[0].Databases[0])
		},
	}
	for name, edit := range cases {
		doc := testDoc(t)
		edit(&doc)
		_, err := Open(context.Background(), s.sealDoc(t, doc), s.v, testPolicy)
		var want *InvalidSeedError
		if !errors.As(err, &want) {
			t.Errorf("%s: err = %v, want *InvalidSeedError", name, err)
		}
	}
	// A built-in role may be assigned without the seed defining it.
	doc := testDoc(t)
	doc.Tenants[0].Assignments = append(doc.Tenants[0].Assignments, Assignment{Username: "alice", Role: builtIn})
	if _, err := Open(context.Background(), s.sealDoc(t, doc), s.v, testPolicy); err != nil {
		t.Fatalf("built-in role assignment: %v", err)
	}
}

// faultLedger is a memLedger whose claim, read or release fails on demand.
type faultLedger struct {
	*memLedger
	claimErr, getErr, deleteErr error
}

func (l *faultLedger) PutIfAbsent(ctx context.Context, k string, v []byte) (bool, error) {
	if l.claimErr != nil {
		return false, l.claimErr
	}
	return l.memLedger.PutIfAbsent(ctx, k, v)
}

func (l *faultLedger) Get(ctx context.Context, k string) ([]byte, error) {
	if l.getErr != nil {
		return nil, l.getErr
	}
	return l.memLedger.Get(ctx, k)
}

func (l *faultLedger) CompareAndDelete(ctx context.Context, k string, expected []byte) (bool, error) {
	if l.deleteErr != nil {
		return false, l.deleteErr
	}
	return l.memLedger.CompareAndDelete(ctx, k, expected)
}

func TestApplyRefusesWithoutItsCollaborators(t *testing.T) {
	sd := openTestSeed(t, newSigner(t), testDoc(t))
	ctx := context.Background()
	for name, call := range map[string]func() error{
		"no ledger": func() error { _, err := Apply(ctx, sd, nil, newTarget(), "node-1"); return err },
		"no target": func() error { _, err := Apply(ctx, sd, newLedger(), nil, "node-1"); return err },
		"no holder": func() error { _, err := Apply(ctx, sd, newLedger(), newTarget(), ""); return err },
	} {
		if err := call(); err == nil {
			t.Errorf("%s: Apply succeeded", name)
		}
	}
}

func TestApplyReportsLedgerFailuresWithNoWrite(t *testing.T) {
	ctx := context.Background()
	sd := openTestSeed(t, newSigner(t), testDoc(t))
	injected := errors.New("injected ledger failure")

	claim := &faultLedger{memLedger: newLedger(), claimErr: injected}
	target := newTarget()
	_, err := Apply(ctx, sd, claim, target, "node-1")
	var le *LedgerError
	if !errors.As(err, &le) || le.Op != "claim" || !errors.Is(err, injected) || target.calls != 0 {
		t.Fatalf("claim failure: err = %v, target calls %d", err, target.calls)
	}

	read := &faultLedger{memLedger: newLedger(), getErr: injected}
	read.kv[LedgerKey] = []byte(`{}`)
	if _, err := Apply(ctx, sd, read, target, "node-1"); !errors.As(err, &le) || le.Op != "read" || target.calls != 0 {
		t.Fatalf("read failure: err = %v, target calls %d", err, target.calls)
	}

	for _, raw := range []string{`not json`, `{"state":"applied"}`} {
		garbled := newLedger()
		garbled.kv[LedgerKey] = []byte(raw)
		if _, err := Apply(ctx, sd, garbled, target, "node-1"); !errors.As(err, &le) || le.Op != "read" || target.calls != 0 {
			t.Fatalf("claim %s: err = %v, target calls %d", raw, err, target.calls)
		}
	}
}

func TestApplyRefusesASeedAnotherHolderIsApplying(t *testing.T) {
	ctx := context.Background()
	sd := openTestSeed(t, newSigner(t), testDoc(t))
	ledger, target := newLedger(), newTarget()
	raw, err := json.Marshal(ledgerRecord{Digest: sd.Digest, State: stateApplying, Holder: "node-2"})
	if err != nil {
		t.Fatal(err)
	}
	ledger.kv[LedgerKey] = raw
	_, err = Apply(ctx, sd, ledger, target, "node-1")
	var want *SeedInProgressError
	if !errors.As(err, &want) || want.Holder != "node-2" || target.calls != 0 {
		t.Fatalf("err = %v, target calls %d; want *SeedInProgressError naming node-2", err, target.calls)
	}
}

func TestApplyReleasesTheClaimWhenTheInitialisedCheckFails(t *testing.T) {
	ctx := context.Background()
	sd := openTestSeed(t, newSigner(t), testDoc(t))
	injected := errors.New("injected list failure")
	ledger := newLedger()
	target := &initialisedTarget{memTarget: newTarget(), err: injected}
	if _, err := Apply(ctx, sd, ledger, target, "node-1"); !errors.Is(err, injected) {
		t.Fatalf("err = %v, want the list failure", err)
	}
	if ledger.record(t) != nil || target.calls != 0 {
		t.Fatalf("claim %+v left, target calls %d", ledger.record(t), target.calls)
	}

	stuck := &faultLedger{memLedger: newLedger(), deleteErr: injected}
	target = &initialisedTarget{memTarget: newTarget(), tenants: []string{"initech"}}
	_, err := Apply(ctx, sd, stuck, target, "node-1")
	var le *LedgerError
	var ci *ClusterInitialisedError
	if !errors.As(err, &le) || le.Op != "release" || !errors.As(err, &ci) {
		t.Fatalf("err = %v, want a release *LedgerError joining *ClusterInitialisedError", err)
	}
}

func TestApplyRollsBackWhenTheJournalCannotBeWritten(t *testing.T) {
	ctx := context.Background()
	sd := openTestSeed(t, newSigner(t), testDoc(t))
	for name, failOn := range map[string]string{
		"write-ahead entry": `"status":"intended"`,
		"created status":    `"status":"created"`,
	} {
		ledger, target := newLedger(), newTarget()
		ledger.failPut = func(v []byte) bool { return strings.Contains(string(v), failOn) }
		_, err := Apply(ctx, sd, ledger, target, "node-1")
		var ae *ApplyError
		var le *LedgerError
		if !errors.As(err, &ae) || ae.Step != "tenant acme" || !ae.RolledBack || !errors.As(err, &le) || le.Op != "journal" {
			t.Errorf("%s: err = %v, want a rolled-back journal failure at tenant acme", name, err)
			continue
		}
		if len(target.items) != 0 || ledger.record(t) != nil {
			t.Errorf("%s: items %v and claim %+v left", name, target.items, ledger.record(t))
		}
	}
}

func TestApplyKeepsTheClaimWhenItCannotBeReleased(t *testing.T) {
	ctx := context.Background()
	sd := openTestSeed(t, newSigner(t), testDoc(t))
	injected := errors.New("injected release failure")
	ledger := &faultLedger{memLedger: newLedger(), deleteErr: injected}
	target := newTarget()
	target.failOn = Item{Kind: KindDatabase, Tenant: "acme", Name: "orders"}
	_, err := Apply(ctx, sd, ledger, target, "node-1")
	var ae *ApplyError
	var le *LedgerError
	if !errors.As(err, &ae) || ae.RolledBack || !errors.As(ae.RollbackErr, &le) || le.Op != "release" {
		t.Fatalf("err = %v, want an incomplete rollback with a release *LedgerError", err)
	}
	if len(target.items) != 0 {
		t.Fatalf("items left: %v", target.items)
	}
	rec := ledger.record(t)
	if rec == nil || rec.State != stateApplying || rec.Holder != "node-1" || len(rec.Journal) != 0 {
		t.Fatalf("claim = %+v, want node-1's applying claim with an empty journal", rec)
	}
}
