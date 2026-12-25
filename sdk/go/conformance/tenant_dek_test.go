// Copyright (c) 2026 Jeremy Hahn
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

package conformance

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"

	"google.golang.org/grpc/codes"

	mcpwire "github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	quicwire "github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// fakeDEKKeyWrapProvider is a same-shaped keywrap.Provider test double --
// it "wraps" by copying bytes verbatim, the identical shape
// pkg/keywrap's own fakeHardwareProvider test double uses.
type fakeDEKKeyWrapProvider struct{}

func (fakeDEKKeyWrapProvider) ProviderID() string { return keywrap.SoftwareProviderID }

func (fakeDEKKeyWrapProvider) Wrap(_ context.Context, _ string, dek []byte) ([]byte, error) {
	out := make([]byte, len(dek))
	copy(out, dek)
	return out, nil
}

func (fakeDEKKeyWrapProvider) Unwrap(_ context.Context, _ string, wrapped []byte) ([]byte, error) {
	out := make([]byte, len(wrapped))
	copy(out, wrapped)
	return out, nil
}

// fakeSoftwareKeyWrapRegistry returns a Registry pre-populated with
// fakeDEKKeyWrapProvider under the built-in "software" ID. Passed as
// server.WithKeyWrapRegistry -- never WithKeyWrapProvider, whose own ID
// would collide with the Backup service's own lazily-registered default
// "software" factory -- it lets a real node's tenant DEK keyring (and
// Backup, sharing the same registry) round-trip with no filesystem key
// directory.
func fakeSoftwareKeyWrapRegistry() keywrap.Registry {
	r := keywrap.NewRegistry()
	_ = r.Register(keywrap.SoftwareProviderID, func() (keywrap.Provider, error) {
		return fakeDEKKeyWrapProvider{}, nil
	})
	return r
}

// The tenant DEK keyring conformance matrix.
//
// Every transport carries the six keyring verbs, and the promise is that they
// behave IDENTICALLY however the keyring is reached. Each cell drives the
// whole lifecycle over ONE transport against a real node, through the real
// authentication and RBAC stack on the remote cells: encrypt, rotate (the old
// ciphertext still decrypts), rewrap, retire the old version (its ciphertext
// stops decrypting, the rewrapped one does not), plus the three refusals —
// a mismatched AAD, retiring the current version, and naming another tenant.

// seedDEKIdentity grants the "matrix" identity the keyring permissions and
// returns the role id so the embedded cell, which authenticates nothing on
// its own, can bind the same identity into its own context.
func seedDEKIdentity(t *testing.T, n *node.Node) (roleID string) {
	t.Helper()
	return seedDEKIdentityWith(t, n,
		permission.DEKEncrypt, permission.DEKDecrypt, permission.DEKRewrap,
		permission.DEKRotate, permission.DEKRetire, permission.DEKStatus,
		permission.DEKCreate, permission.DEKList, permission.DEKDisable, permission.DEKDestroy,
	)
}

// seedDEKIdentityWith creates the "matrix" identity holding exactly grants
// and the two permissions a client needs to connect.
func seedDEKIdentityWith(t *testing.T, n *node.Node, grants ...permission.Permission) (roleID string) {
	t.Helper()
	svc := n.Services()
	ctx := boundedCtx(t)
	r, err := svc.Role.CreateRole(ctx, &role.CreateRoleRequest{
		Name:        "dek-matrix",
		TenantID:    tenantid.System,
		Permissions: append([]permission.Permission{permission.AdminHealth, permission.AdminStatus}, grants...),
	})
	if err != nil {
		t.Fatalf("create role: %v", err)
	}
	if _, err := svc.User.CreateUser(ctx, &user.CreateUserRequest{
		WithoutEmailLoginKey: true,
		Username:             "matrix",
		TenantID:             tenantid.System,
		RoleIDs:              []string{r.ID},
	}); err != nil {
		t.Fatalf("create user: %v", err)
	}
	return r.ID
}

func TestTenantDEK_LifecycleOnEveryTransport(t *testing.T) {
	for _, tk := range transportKinds {
		t.Run(string(tk), func(t *testing.T) {
			var roleID string
			opts := []server.ServerOption{server.WithKeyWrapRegistry(fakeSoftwareKeyWrapRegistry())}
			c := bootCellAs(t, tk, tenantid.System, opts, func(n *node.Node) { roleID = seedDEKIdentity(t, n) }).DEK()
			ctx := boundedCtx(t)
			if tk == embeddedTransport {
				ctx = tenant.WithTenantID(auth.WithIdentity(ctx, &auth.Identity{
					Subject:  "matrix",
					TenantID: tenantid.System,
					Roles:    []string{roleID},
				}), tenantid.System)
			}
			aad := []byte("system/app/secret/v1")

			enc, err := c.TenantDEKEncrypt(ctx, &transport.TenantDEKEncryptRequest{Plaintext: []byte("s3cret"), AAD: aad})
			if err != nil {
				t.Fatalf("%s: encrypt: %v", tk, err)
			}
			if enc.Version != 1 {
				t.Fatalf("%s: first encryption under v%d, want v1", tk, enc.Version)
			}

			st, err := c.TenantDEKRotate(ctx, &transport.TenantDEKRequest{})
			if err != nil || st.CurrentVersion != 2 {
				t.Fatalf("%s: rotate = %+v, %v", tk, st, err)
			}
			dec, err := c.TenantDEKDecrypt(ctx, &transport.TenantDEKDecryptRequest{Ciphertext: enc.Ciphertext, AAD: aad})
			if err != nil || !bytes.Equal(dec.Plaintext, []byte("s3cret")) || dec.Version != 1 {
				t.Fatalf("%s: v1 after rotate = %+v, %v", tk, dec, err)
			}

			rw, err := c.TenantDEKRewrap(ctx, &transport.TenantDEKRewrapRequest{Ciphertext: enc.Ciphertext, AAD: aad})
			if err != nil || rw.FromVersion != 1 || rw.ToVersion != 2 {
				t.Fatalf("%s: rewrap = %+v, %v", tk, rw, err)
			}

			if _, err := c.TenantDEKDecrypt(ctx, &transport.TenantDEKDecryptRequest{Ciphertext: rw.Ciphertext, AAD: []byte("other")}); err == nil {
				t.Errorf("%s: a mismatched AAD decrypted", tk)
			}
			if _, err := c.TenantDEKRetire(ctx, &transport.TenantDEKRetireRequest{Version: 2}); err == nil {
				t.Errorf("%s: the current version was retired", tk)
			}
			if _, err := c.TenantDEKStatus(ctx, &transport.TenantDEKRequest{TenantID: "someone-else"}); err == nil {
				t.Errorf("%s: another tenant's keyring was reachable", tk)
			}

			if st, err = c.TenantDEKRetire(ctx, &transport.TenantDEKRetireRequest{Version: 1}); err != nil || st.Versions[0].RetiredAt == nil {
				t.Fatalf("%s: retire v1 = %+v, %v", tk, st, err)
			}
			if _, err := c.TenantDEKDecrypt(ctx, &transport.TenantDEKDecryptRequest{Ciphertext: enc.Ciphertext, AAD: aad}); err == nil {
				t.Errorf("%s: a retired version still decrypts", tk)
			}
			dec, err = c.TenantDEKDecrypt(ctx, &transport.TenantDEKDecryptRequest{Ciphertext: rw.Ciphertext, AAD: aad})
			if err != nil || !bytes.Equal(dec.Plaintext, []byte("s3cret")) {
				t.Fatalf("%s: rewrapped ciphertext after retire = %+v, %v", tk, dec, err)
			}
			if st, err = c.TenantDEKStatus(ctx, &transport.TenantDEKRequest{}); err != nil || st.TenantID != tenantid.System || len(st.Versions) != 2 {
				t.Fatalf("%s: status = %+v, %v", tk, st, err)
			}
		})
	}
}

// TestTenantDEK_PermissionIsEnforcedOnEveryRemoteTransport: an identity
// without the dek:* grants is refused over the wire, so the method-level
// permission is wired on every transport rather than defaulting open.
func TestTenantDEK_PermissionIsEnforcedOnEveryRemoteTransport(t *testing.T) {
	for _, tk := range transportKinds {
		if !tk.remote() {
			continue
		}
		t.Run(string(tk), func(t *testing.T) {
			// seedGuardedIdentity only creates the role; bootCellAs's remote
			// branch looks "matrix" up by username (enrollMatrixCert) before
			// this closure returns, so the seed must create the user too --
			// see createMatrixUser's own doc comment ("must run before
			// enrollMatrixCert, which looks that user up by username").
			c := bootAuthorizedCell(t, tk, func(n *node.Node) {
				roleID := seedGuardedIdentity(t, n)
				createMatrixUser(t, n, roleID)
			}).DEK()
			_, err := c.TenantDEKEncrypt(boundedCtx(t), &transport.TenantDEKEncryptRequest{Plaintext: []byte("x")})
			if err == nil {
				t.Fatalf("%s: an identity without dek:encrypt encrypted", tk)
			}
			// The refusal must be the RBAC decision on dek:encrypt, not some
			// other failure that happens to be an error.
			if !strings.Contains(err.Error(), "cannot encrypt on dek") {
				t.Fatalf("%s: refused for the wrong reason: %v", tk, err)
			}
		})
	}
}

// recordingDEKKeyWrapProvider is a keywrap.Provider test double that keeps a
// copy of every key it wraps, raw and wrapped, so a test can prove neither
// reaches a client. Its wrapped form differs from the raw key in every byte.
type recordingDEKKeyWrapProvider struct {
	mu   sync.Mutex
	keys [][]byte
}

func (*recordingDEKKeyWrapProvider) ProviderID() string { return keywrap.SoftwareProviderID }

func (p *recordingDEKKeyWrapProvider) Wrap(_ context.Context, _ string, raw []byte) ([]byte, error) {
	wrapped := flipBytes(raw)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.keys = append(p.keys, bytes.Clone(raw), bytes.Clone(wrapped))
	return wrapped, nil
}

func (*recordingDEKKeyWrapProvider) Unwrap(_ context.Context, _ string, wrapped []byte) ([]byte, error) {
	return flipBytes(wrapped), nil
}

func flipBytes(in []byte) []byte {
	out := make([]byte, len(in))
	for i, b := range in {
		out[i] = b ^ 0xa5
	}
	return out
}

// assertNoKeyMaterial fails when resp, or the text of err, holds a recorded
// key, or when no key was recorded and the comparison would prove nothing.
func (p *recordingDEKKeyWrapProvider) assertNoKeyMaterial(t *testing.T, op string, resp any, err error) {
	t.Helper()
	compared, found := p.findKeyMaterial(t, resp, err)
	if compared == 0 {
		t.Fatalf("%s: the provider recorded no key, so there is nothing to compare against", op)
	}
	if found {
		t.Errorf("%s: the response holds key material", op)
	}
}

// findKeyMaterial reports how many recorded keys it looked for in resp and
// the text of err, and whether any is there as raw bytes, hex or base64.
func (p *recordingDEKKeyWrapProvider) findKeyMaterial(t *testing.T, resp any, err error) (compared int, found bool) {
	t.Helper()
	encoded, jerr := json.Marshal(resp)
	if jerr != nil {
		t.Fatalf("marshal %T: %v", resp, jerr)
	}
	// %x prints every string and byte slice of the response as hex, so raw
	// key bytes inside a longer field are found at any offset.
	rawHex := fmt.Sprintf("%x", resp)
	text := string(encoded)
	if err != nil {
		text += err.Error()
		rawHex += hex.EncodeToString([]byte(err.Error()))
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, key := range p.keys {
		asHex := hex.EncodeToString(key)
		if strings.Contains(rawHex, asHex) || strings.Contains(text, asHex) ||
			strings.Contains(text, base64.RawStdEncoding.EncodeToString(key)) {
			found = true
		}
	}
	return len(p.keys), found
}

// TestRecordingDEKKeyWrapProviderFindsKeyMaterial proves the leak check can
// fail: it recognises a raw and a wrapped key in each form a response could
// carry one.
func TestRecordingDEKKeyWrapProviderFindsKeyMaterial(t *testing.T) {
	raw := []byte("0123456789abcdef0123456789abcdef")
	for name, key := range map[string][]byte{"raw": raw, "wrapped": flipBytes(raw)} {
		for form, resp := range map[string]any{
			"bytes at an odd offset": &transport.TenantDEKEncryptResponse{Ciphertext: append([]byte("x"), key...)},
			"base64 in a string":     &transport.TenantDEKKey{KeyRef: base64.StdEncoding.EncodeToString(key)},
			"hex in a list":          &transport.TenantDEKListKeysResponse{Keys: []transport.TenantDEKKey{{Name: hex.EncodeToString(key)}}},
		} {
			p := &recordingDEKKeyWrapProvider{}
			if _, err := p.Wrap(context.Background(), "", raw); err != nil {
				t.Fatal(err)
			}
			if _, found := p.findKeyMaterial(t, resp, nil); !found {
				t.Errorf("%s key as %s was not found", name, form)
			}
		}
	}
}

// dekCell is one transport's keyring client against a real node. Every call
// goes through its methods, which check the response for key material.
type dekCell struct {
	t    *testing.T
	ctx  context.Context
	c    transport.DEKClient
	keys *recordingDEKKeyWrapProvider
	node *node.Node
}

// bootDEKCell boots a node over tk whose key-wrap provider records every key,
// with the "matrix" identity seeded by seed.
func bootDEKCell(t *testing.T, tk transportKind, seed func(*testing.T, *node.Node) string) *dekCell {
	t.Helper()
	cell := &dekCell{t: t, keys: &recordingDEKKeyWrapProvider{}}
	registry := keywrap.NewRegistry()
	if err := registry.Register(keywrap.SoftwareProviderID, func() (keywrap.Provider, error) { return cell.keys, nil }); err != nil {
		t.Fatalf("register key-wrap provider: %v", err)
	}
	var roleID string
	cell.c = bootCellAs(t, tk, tenantid.System, []server.ServerOption{server.WithKeyWrapRegistry(registry)}, func(n *node.Node) {
		cell.node = n
		roleID = seed(t, n)
	}).DEK()
	cell.ctx = boundedCtx(t)
	if tk == embeddedTransport {
		cell.ctx = tenant.WithTenantID(auth.WithIdentity(cell.ctx, &auth.Identity{
			Subject:  "matrix",
			TenantID: tenantid.System,
			Roles:    []string{roleID},
		}), tenantid.System)
	}
	return cell
}

// checked runs one keyring call and checks its answer for key material.
func checked[Req, Resp any](d *dekCell, op string, call func(context.Context, Req) (Resp, error), req Req) (Resp, error) {
	d.t.Helper()
	resp, err := call(d.ctx, req)
	d.keys.assertNoKeyMaterial(d.t, op, resp, err)
	return resp, err
}

func (d *dekCell) create(name string) (*transport.TenantDEKKey, error) {
	d.t.Helper()
	return checked(d, "create", d.c.TenantDEKCreateKey, &transport.TenantDEKKeyRequest{KeyName: name})
}

func (d *dekCell) list() (*transport.TenantDEKListKeysResponse, error) {
	d.t.Helper()
	return checked(d, "list", d.c.TenantDEKListKeys, &transport.TenantDEKRequest{})
}

func (d *dekCell) status(name string) (*transport.TenantDEKStatusResponse, error) {
	d.t.Helper()
	return checked(d, "status", d.c.TenantDEKStatus, &transport.TenantDEKRequest{KeyName: name})
}

func (d *dekCell) rotate(name string) (*transport.TenantDEKStatusResponse, error) {
	d.t.Helper()
	return checked(d, "rotate", d.c.TenantDEKRotate, &transport.TenantDEKRequest{KeyName: name})
}

func (d *dekCell) disable(name string) (*transport.TenantDEKStatusResponse, error) {
	d.t.Helper()
	return checked(d, "disable", d.c.TenantDEKDisableKey, &transport.TenantDEKKeyRequest{KeyName: name})
}

func (d *dekCell) destroy(name string) (*transport.TenantDEKStatusResponse, error) {
	d.t.Helper()
	return checked(d, "destroy", d.c.TenantDEKDestroyKey, &transport.TenantDEKKeyRequest{KeyName: name})
}

func (d *dekCell) encrypt(name, plaintext string) (*transport.TenantDEKEncryptResponse, error) {
	d.t.Helper()
	return checked(d, "encrypt", d.c.TenantDEKEncrypt, &transport.TenantDEKEncryptRequest{KeyName: name, Plaintext: []byte(plaintext)})
}

func (d *dekCell) decrypt(name string, ciphertext []byte) (*transport.TenantDEKDecryptResponse, error) {
	d.t.Helper()
	return checked(d, "decrypt", d.c.TenantDEKDecrypt, &transport.TenantDEKDecryptRequest{KeyName: name, Ciphertext: ciphertext})
}

// mustSeal returns plaintext sealed under name.
func (d *dekCell) mustSeal(name, plaintext string) []byte {
	d.t.Helper()
	enc, err := d.encrypt(name, plaintext)
	if err != nil {
		d.t.Fatalf("encrypt under %q: %v", name, err)
	}
	return enc.Ciphertext
}

// assertOpens fails unless ciphertext decrypts under name to want.
func (d *dekCell) assertOpens(name string, ciphertext []byte, want string) {
	d.t.Helper()
	dec, err := d.decrypt(name, ciphertext)
	if err != nil || string(dec.Plaintext) != want {
		d.t.Errorf("decrypt under %q = %+v, %v; want %q", name, dec, err, want)
	}
}

// dekRefusal is one keyring refusal in each transport's own vocabulary.
type dekRefusal struct {
	sentinel error
	grpc     codes.Code
	rest     int
	quic     uint16
	mcp      mcpwire.Code
}

var (
	dekKeyUnusable = dekRefusal{dek.ErrKeyDisabled, codes.FailedPrecondition, http.StatusConflict,
		quicwire.StatusFailedPrecondition, mcpwire.CodeFailedPrecondition}
	dekKeyGone = dekRefusal{dek.ErrKeyDestroyed, codes.FailedPrecondition, http.StatusConflict,
		quicwire.StatusFailedPrecondition, mcpwire.CodeFailedPrecondition}
	dekWrongKey = dekRefusal{dek.ErrAuthenticationFailed, codes.InvalidArgument, http.StatusBadRequest,
		quicwire.StatusInvalidArgument, mcpwire.CodeInvalidArgument}
	// A named key's ciphertext and the default keyring's differ in their format
	// byte, so the wrong one is refused before any key is tried.
	dekWrongFormat = dekRefusal{dek.ErrMalformedCiphertext, codes.InvalidArgument, http.StatusBadRequest,
		quicwire.StatusInvalidArgument, mcpwire.CodeInvalidArgument}
	dekKeyTaken = dekRefusal{dek.ErrKeyExists, codes.AlreadyExists, http.StatusConflict,
		quicwire.StatusAlreadyExists, mcpwire.CodeAlreadyExists}
)

// matches reports whether err is this refusal as tk carries it.
func (r dekRefusal) matches(tk transportKind, err error) bool {
	switch tk {
	case embeddedTransport:
		return errors.Is(err, r.sentinel)
	case grpcTransport, unixTransport:
		st, ok := grpcStatusOf(err)
		return ok && st.Code() == r.grpc
	case restTransport:
		return requestStatus(err, r.rest)
	case quicTransport:
		return requestStatus(err, int(r.quic))
	case mcpTransport:
		return requestStatus(err, int(r.mcp))
	default:
		return false
	}
}

func assertDEKRefused(t *testing.T, tk transportKind, op string, want dekRefusal, err error) {
	t.Helper()
	if !want.matches(tk, err) {
		t.Errorf("%s: %s: %T %v, want the refusal for %q", tk, op, err, err, want.sentinel)
	}
}

// TestTenantDEK_NamedKeyLifecycleOnEveryTransport drives one named key from
// create to destroy by name, and checks every response for key material.
func TestTenantDEK_NamedKeyLifecycleOnEveryTransport(t *testing.T) {
	for _, tk := range transportKinds {
		t.Run(string(tk), func(t *testing.T) {
			d := bootDEKCell(t, tk, seedDEKIdentity)

			key, err := d.create("billing")
			if err != nil || key.Name != "billing" || key.TenantID != tenantid.System || key.CurrentVersion != 1 {
				t.Fatalf("%s: create = %+v, %v", tk, key, err)
			}
			_, err = d.create("billing")
			assertDEKRefused(t, tk, "create of a taken name", dekKeyTaken, err)

			st, err := d.status("billing")
			if err != nil || st.KeyName != "billing" || st.CurrentVersion != 1 || len(st.Versions) != 1 || st.DisabledAt != nil {
				t.Fatalf("%s: status = %+v, %v", tk, st, err)
			}
			list, err := d.list()
			if err != nil || len(list.Keys) != 1 || list.Keys[0].Name != "billing" || list.Keys[0].DisabledAt != nil {
				t.Fatalf("%s: list = %+v, %v", tk, list, err)
			}

			v1 := d.mustSeal("billing", "s3cret")
			if st, err = d.rotate("billing"); err != nil || st.KeyName != "billing" || st.CurrentVersion != 2 {
				t.Fatalf("%s: rotate = %+v, %v", tk, st, err)
			}
			enc, err := d.encrypt("billing", "s3cret2")
			if err != nil || enc.Version != 2 {
				t.Fatalf("%s: encrypt after rotate = %+v, %v; want v2", tk, enc, err)
			}
			d.assertOpens("billing", v1, "s3cret")
			d.assertOpens("billing", enc.Ciphertext, "s3cret2")

			if st, err = d.disable("billing"); err != nil || st.DisabledAt == nil || st.DestroyedAt != nil || st.CurrentVersion != 2 {
				t.Fatalf("%s: disable = %+v, %v", tk, st, err)
			}
			if st, err = d.destroy("billing"); err != nil || st.DestroyedAt == nil {
				t.Fatalf("%s: destroy = %+v, %v", tk, st, err)
			}
			_, err = d.decrypt("billing", v1)
			assertDEKRefused(t, tk, "decrypt under a destroyed key", dekKeyGone, err)
			_, err = d.create("billing")
			assertDEKRefused(t, tk, "create over a tombstone", dekKeyTaken, err)
			if list, err = d.list(); err != nil || len(list.Keys) != 1 || list.Keys[0].DestroyedAt == nil {
				t.Fatalf("%s: list after destroy = %+v, %v; want the tombstone", tk, list, err)
			}
		})
	}
}

// TestTenantDEK_NamedKeysAreSeparateOnEveryTransport: two names in one tenant
// are two keys, and so is one name in two tenants. The second tenant's side
// runs through the same node's keyring service in process, because a cell
// dials with one identity in one tenant.
func TestTenantDEK_NamedKeysAreSeparateOnEveryTransport(t *testing.T) {
	const otherTenant = "acme"
	for _, tk := range transportKinds {
		t.Run(string(tk), func(t *testing.T) {
			d := bootDEKCell(t, tk, func(t *testing.T, n *node.Node) string {
				t.Helper()
				if _, err := n.Services().Tenant.CreateTenant(boundedCtx(t), otherTenant, "Acme", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
					t.Fatalf("CreateTenant(%s): %v", otherTenant, err)
				}
				return seedDEKIdentity(t, n)
			})
			for _, name := range []string{"billing", "payments"} {
				if _, err := d.create(name); err != nil {
					t.Fatalf("%s: create %s: %v", tk, name, err)
				}
			}
			other := d.node.Services().DEK
			otherCtx := tenant.WithTenantID(boundedCtx(t), otherTenant)
			if _, err := other.CreateKey(otherCtx, otherTenant, "billing"); err != nil {
				t.Fatalf("%s: create billing in %s: %v", tk, otherTenant, err)
			}
			otherSealed, err := other.Encrypt(otherCtx, otherTenant, "billing", []byte("acme"), nil)
			if err != nil {
				t.Fatalf("%s: encrypt in %s: %v", tk, otherTenant, err)
			}

			billing, payments := d.mustSeal("billing", "b"), d.mustSeal("payments", "p")
			d.assertOpens("billing", billing, "b")
			d.assertOpens("payments", payments, "p")
			for _, swap := range []struct {
				name       string
				ciphertext []byte
				what       string
				want       dekRefusal
			}{
				{"payments", billing, "billing's ciphertext under payments", dekWrongKey},
				{"billing", payments, "payments' ciphertext under billing", dekWrongKey},
				{"", billing, "billing's ciphertext under the default keyring", dekWrongFormat},
				{"billing", otherSealed.Ciphertext, "another tenant's billing ciphertext", dekWrongKey},
			} {
				_, err := d.decrypt(swap.name, swap.ciphertext)
				assertDEKRefused(t, tk, swap.what, swap.want, err)
			}
			if _, err := other.Decrypt(otherCtx, otherTenant, "billing", billing, nil); !errors.Is(err, dek.ErrAuthenticationFailed) {
				t.Errorf("%s: %s opened this tenant's billing ciphertext: %v", tk, otherTenant, err)
			}

			list, err := d.list()
			if err != nil || len(list.Keys) != 2 || list.Keys[0].Name != "billing" || list.Keys[1].Name != "payments" {
				t.Errorf("%s: list = %+v, %v; want this tenant's two keys, sorted", tk, list, err)
			}

			if _, err := d.disable("billing"); err != nil {
				t.Fatalf("%s: disable billing: %v", tk, err)
			}
			d.assertOpens("payments", payments, "p")
			d.assertOpens("payments", d.mustSeal("payments", "again"), "again")
			if opened, err := other.Decrypt(otherCtx, otherTenant, "billing", otherSealed.Ciphertext, nil); err != nil || string(opened.Plaintext) != "acme" {
				t.Errorf("%s: disabling billing here reached %s's billing: %v", tk, otherTenant, err)
			}
		})
	}
}

// TestTenantDEK_DisabledKeyRefusesOnEveryTransport: encrypt, decrypt and
// rotate under a disabled key all return the disabled-key refusal, in the
// transport's own code for it.
func TestTenantDEK_DisabledKeyRefusesOnEveryTransport(t *testing.T) {
	for _, tk := range transportKinds {
		t.Run(string(tk), func(t *testing.T) {
			d := bootDEKCell(t, tk, seedDEKIdentity)
			if _, err := d.create("billing"); err != nil {
				t.Fatalf("%s: create: %v", tk, err)
			}
			sealed := d.mustSeal("billing", "s3cret")
			if _, err := d.disable("billing"); err != nil {
				t.Fatalf("%s: disable: %v", tk, err)
			}
			_, encErr := d.encrypt("billing", "more")
			assertDEKRefused(t, tk, "encrypt under a disabled key", dekKeyUnusable, encErr)
			_, decErr := d.decrypt("billing", sealed)
			assertDEKRefused(t, tk, "decrypt under a disabled key", dekKeyUnusable, decErr)
			_, rotErr := d.rotate("billing")
			assertDEKRefused(t, tk, "rotate of a disabled key", dekKeyUnusable, rotErr)

			st, err := d.status("billing")
			if err != nil || st.DisabledAt == nil || st.CurrentVersion != 1 {
				t.Errorf("%s: status of the disabled key = %+v, %v", tk, st, err)
			}
		})
	}
}

// TestTenantDEK_NamedKeyPermissionsAreEnforcedOnEveryRemoteTransport: each
// named-key method needs its own permission. An identity holding two of the
// four may call those two and is refused the others, so no method borrows
// another's grant or defaults open.
func TestTenantDEK_NamedKeyPermissionsAreEnforcedOnEveryRemoteTransport(t *testing.T) {
	grantSets := map[string][]permission.Permission{
		"create+list":     {permission.DEKCreate, permission.DEKList},
		"disable+destroy": {permission.DEKDisable, permission.DEKDestroy},
	}
	for _, tk := range transportKinds {
		if !tk.remote() {
			continue
		}
		t.Run(string(tk), func(t *testing.T) {
			for set, grants := range grantSets {
				d := bootDEKCell(t, tk, func(t *testing.T, n *node.Node) string {
					t.Helper()
					ctx := tenant.WithTenantID(boundedCtx(t), tenantid.System)
					if _, err := n.Services().DEK.CreateKey(ctx, tenantid.System, "seeded"); err != nil {
						t.Fatalf("seed key: %v", err)
					}
					return seedDEKIdentityWith(t, n, grants...)
				})
				held := map[permission.Permission]bool{}
				for _, p := range grants {
					held[p] = true
				}
				for _, m := range []struct {
					verb string
					need permission.Permission
					call func() error
				}{
					{"create", permission.DEKCreate, func() error { _, err := d.create("fresh"); return err }},
					{"list", permission.DEKList, func() error { _, err := d.list(); return err }},
					{"disable", permission.DEKDisable, func() error { _, err := d.disable("seeded"); return err }},
					{"destroy", permission.DEKDestroy, func() error { _, err := d.destroy("seeded"); return err }},
				} {
					err := m.call()
					if held[m.need] {
						if err != nil {
							t.Errorf("%s: %s with %s: %v", tk, m.verb, set, err)
						}
						continue
					}
					// The refusal must be the RBAC decision on this verb.
					if err == nil || !strings.Contains(err.Error(), "cannot "+m.verb+" on dek") {
						t.Errorf("%s: %s with only %s: err = %v, want the RBAC refusal", tk, m.verb, set, err)
					}
				}
			}
		})
	}
}
