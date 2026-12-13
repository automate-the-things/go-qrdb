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

package unix

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	unixserver "github.com/jeremyhahn/go-qrdb/pkg/api/unix"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// lifecycleCredentialSvc is a credential service stand-in that also serves
// the lifecycle verbs, recording what the transport sent and returning err.
type lifecycleCredentialSvc struct {
	mockCredentialSvc
	err      error
	info     *credentials.CredentialInfo
	gotName  string
	gotVers  []uint64
	gotMD    map[string]string
	gotVerbs []string
}

func (m *lifecycleCredentialSvc) CredentialSoftDelete(_ context.Context, name string) error {
	m.gotName = name
	m.gotVerbs = append(m.gotVerbs, "SoftDelete")
	return m.err
}

func (m *lifecycleCredentialSvc) CredentialUndelete(_ context.Context, name string) error {
	m.gotName = name
	m.gotVerbs = append(m.gotVerbs, "Undelete")
	return m.err
}

func (m *lifecycleCredentialSvc) CredentialDestroyVersions(_ context.Context, name string, versions ...uint64) error {
	m.gotName = name
	m.gotVers = versions
	m.gotVerbs = append(m.gotVerbs, "DestroyVersions")
	return m.err
}

func (m *lifecycleCredentialSvc) CredentialSetMetadata(_ context.Context, name string, md map[string]string) error {
	m.gotName = name
	m.gotMD = md
	m.gotVerbs = append(m.gotVerbs, "SetMetadata")
	return m.err
}

func (m *lifecycleCredentialSvc) CredentialDescribe(_ context.Context, name string) (*credentials.CredentialInfo, error) {
	m.gotName = name
	m.gotVerbs = append(m.gotVerbs, "Describe")
	if m.err != nil {
		return nil, m.err
	}
	return m.info, nil
}

// startUnixTestServerWithCredentialServicer starts a Unix server whose
// credential service is svc.
func startUnixTestServerWithCredentialServicer(t *testing.T, svc service.CredentialServicer) (string, func()) {
	t.Helper()
	socketPath := tempSocketPath(t)
	srv := unixserver.NewServer(newMockKVService(), newMockAdminService(), socketPath,
		unixserver.WithCredentialService(svc),
		unixserver.WithTLS(testUnixServerTLS),
	)
	if err := srv.Start(); err != nil {
		t.Fatalf("failed to start Unix server: %v", err)
	}
	return socketPath, func() { srv.Stop() }
}

// connectLifecycleTransport starts a Unix server whose credential service is
// svc and returns a transport connected to it.
func connectLifecycleTransport(t *testing.T, svc *lifecycleCredentialSvc) (*Transport, func()) {
	t.Helper()
	socketPath, stopSrv := startUnixTestServerWithCredentialServicer(t, svc)
	tr, err := New(transport.WithAddress(socketPath), testClientTLSOption())
	if err != nil {
		stopSrv()
		t.Fatalf("New: %v", err)
	}
	if connErr := tr.Connect(context.Background()); connErr != nil {
		stopSrv()
		t.Fatalf("Connect: %v", connErr)
	}
	return tr, func() {
		_ = tr.Close()
		stopSrv()
	}
}

func TestTransport_CredentialLifecycle_RoundTrip(t *testing.T) {
	deletedAt := time.Unix(1_700_000_000, 42).UTC()
	svc := &lifecycleCredentialSvc{info: &credentials.CredentialInfo{
		Name:           "db-pass",
		CurrentVersion: 3,
		DeletedAt:      deletedAt,
		Destroyed:      []uint64{1},
		Metadata:       map[string]string{"owner": "ops"},
	}}
	tr, cleanup := connectLifecycleTransport(t, svc)
	defer cleanup()
	ctx := context.Background()

	if err := tr.CredentialSoftDelete(ctx, &transport.CredentialSoftDeleteRequest{Name: "db-pass"}); err != nil {
		t.Fatalf("CredentialSoftDelete: %v", err)
	}
	if svc.gotName != "db-pass" {
		t.Fatalf("SoftDelete name = %q, want db-pass", svc.gotName)
	}
	if err := tr.CredentialUndelete(ctx, &transport.CredentialUndeleteRequest{Name: "db-pass"}); err != nil {
		t.Fatalf("CredentialUndelete: %v", err)
	}
	if err := tr.CredentialDestroyVersions(ctx, &transport.CredentialDestroyVersionsRequest{Name: "db-pass", Versions: []uint64{1, 2}}); err != nil {
		t.Fatalf("CredentialDestroyVersions: %v", err)
	}
	if !reflect.DeepEqual(svc.gotVers, []uint64{1, 2}) {
		t.Fatalf("DestroyVersions versions = %v, want [1 2]", svc.gotVers)
	}
	md := map[string]string{"owner": "ops", "env": "prod"}
	if err := tr.CredentialSetMetadata(ctx, &transport.CredentialSetMetadataRequest{Name: "db-pass", Metadata: md}); err != nil {
		t.Fatalf("CredentialSetMetadata: %v", err)
	}
	if !reflect.DeepEqual(svc.gotMD, md) {
		t.Fatalf("SetMetadata metadata = %v, want %v", svc.gotMD, md)
	}
	got, err := tr.CredentialDescribe(ctx, &transport.CredentialDescribeRequest{Name: "db-pass"})
	if err != nil {
		t.Fatalf("CredentialDescribe: %v", err)
	}
	if got.Name != "db-pass" || got.CurrentVersion != 3 {
		t.Fatalf("Describe = %+v, want db-pass v3", got)
	}
	if got.DeletedAt == nil || !got.DeletedAt.Equal(deletedAt) {
		t.Fatalf("Describe DeletedAt = %v, want %v", got.DeletedAt, deletedAt)
	}
	if !reflect.DeepEqual(got.Destroyed, []uint64{1}) || got.Metadata["owner"] != "ops" {
		t.Fatalf("Describe = %+v, want destroyed [1] owner ops", got)
	}
	want := []string{"SoftDelete", "Undelete", "DestroyVersions", "SetMetadata", "Describe"}
	if !reflect.DeepEqual(svc.gotVerbs, want) {
		t.Fatalf("server verbs = %v, want %v", svc.gotVerbs, want)
	}
}

// lifecycleCalls drives every lifecycle verb with a request of name "x".
func lifecycleCalls(tr *Transport) map[string]func() error {
	ctx := context.Background()
	return map[string]func() error{
		"SoftDelete": func() error {
			return tr.CredentialSoftDelete(ctx, &transport.CredentialSoftDeleteRequest{Name: "x"})
		},
		"Undelete": func() error {
			return tr.CredentialUndelete(ctx, &transport.CredentialUndeleteRequest{Name: "x"})
		},
		"DestroyVersions": func() error {
			return tr.CredentialDestroyVersions(ctx, &transport.CredentialDestroyVersionsRequest{Name: "x", Versions: []uint64{1}})
		},
		"SetMetadata": func() error {
			return tr.CredentialSetMetadata(ctx, &transport.CredentialSetMetadataRequest{Name: "x", Metadata: map[string]string{"k": "v"}})
		},
		"Describe": func() error {
			resp, err := tr.CredentialDescribe(ctx, &transport.CredentialDescribeRequest{Name: "x"})
			if resp != nil {
				return errors.New("Describe returned a response with its error")
			}
			return err
		},
	}
}

func TestTransport_CredentialLifecycle_NotFound(t *testing.T) {
	svc := &lifecycleCredentialSvc{err: credentials.ErrCredentialNotFound}
	tr, cleanup := connectLifecycleTransport(t, svc)
	defer cleanup()

	for name, fn := range lifecycleCalls(tr) {
		t.Run(name, func(t *testing.T) {
			var nf *transport.KeyNotFoundError
			if err := fn(); !errors.As(err, &nf) {
				t.Fatalf("expected *transport.KeyNotFoundError, got %T: %v", err, err)
			}
		})
	}
}

func TestTransport_CredentialLifecycle_NotSupported(t *testing.T) {
	// The plain credential stand-in does not serve the lifecycle verbs: the
	// server refuses every one, and the transport reports the refusal.
	tr, cleanup := connectTransportWithCredentials(t, &mockCredentialSvc{})
	defer cleanup()

	for name, fn := range lifecycleCalls(tr) {
		t.Run(name, func(t *testing.T) {
			err := fn()
			if err == nil {
				t.Fatal("expected a refusal, got nil")
			}
			var nf *transport.KeyNotFoundError
			if errors.As(err, &nf) {
				t.Fatalf("refusal classified as not found: %v", err)
			}
		})
	}
}

func TestTransport_CredentialLifecycle_NilRequest(t *testing.T) {
	tr, cleanup := connectLifecycleTransport(t, &lifecycleCredentialSvc{})
	defer cleanup()
	ctx := context.Background()

	cases := map[string]func() error{
		"CredentialSoftDelete":      func() error { return tr.CredentialSoftDelete(ctx, nil) },
		"CredentialUndelete":        func() error { return tr.CredentialUndelete(ctx, nil) },
		"CredentialDestroyVersions": func() error { return tr.CredentialDestroyVersions(ctx, nil) },
		"CredentialSetMetadata":     func() error { return tr.CredentialSetMetadata(ctx, nil) },
		"CredentialDescribe": func() error {
			resp, err := tr.CredentialDescribe(ctx, nil)
			if resp != nil {
				return errors.New("Describe returned a response with its error")
			}
			return err
		},
	}
	for method, fn := range cases {
		t.Run(method, func(t *testing.T) {
			err := fn()
			var reqErr *transport.RequestError
			if !errors.As(err, &reqErr) {
				t.Fatalf("expected *transport.RequestError, got %T: %v", err, err)
			}
			if reqErr.Method != method {
				t.Fatalf("RequestError.Method = %q, want %q", reqErr.Method, method)
			}
			var nilErr *transport.NilRequestError
			if !errors.As(err, &nilErr) {
				t.Fatalf("expected *transport.NilRequestError inside, got %v", err)
			}
		})
	}
}

func TestTransport_CredentialLifecycle_Closed(t *testing.T) {
	svc := &lifecycleCredentialSvc{}
	tr, cleanup := connectLifecycleTransport(t, svc)
	defer cleanup()
	if err := tr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	for name, fn := range lifecycleCalls(tr) {
		t.Run(name, func(t *testing.T) {
			var closed *transport.ClosedError
			if err := fn(); !errors.As(err, &closed) {
				t.Fatalf("expected *transport.ClosedError, got %T: %v", err, err)
			}
		})
	}
	if len(svc.gotVerbs) != 0 {
		t.Fatalf("closed transport reached the server: %v", svc.gotVerbs)
	}
}
