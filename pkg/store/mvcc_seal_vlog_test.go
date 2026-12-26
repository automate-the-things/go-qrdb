package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

func sealVlogHeadKey(t *testing.T, key vlog.SigningKey) vlog.HeadKey {
	t.Helper()
	signer, _, err := key.Signer()
	if err != nil {
		t.Fatalf("Signer: %v", err)
	}
	hk, err := vlog.NewHeadKey(key.Version, vlog.KeyRef(key.Version), signer.Public())
	if err != nil {
		t.Fatalf("NewHeadKey: %v", err)
	}
	return hk
}

// An MVCC Update admitted before a seal's gate closes reads through its
// admission for the whole apply, the engine's own reads included: the key
// rotation of an existing verifiable log reads the log's descriptor after
// the gate closed and completes, the seal's drain waits for it, and a
// public read made after the close is refused. MVCCStateMachine is the
// apply path of both a standalone and a raft store.
func TestMVCCUpdate_AdmittedVlogRotationReadsThroughItsAdmission(t *testing.T) {
	var gate quiesce.Gate
	fs := &sealableFS{FS: vfs.NewMem(), gate: &gate}
	s := NewMVCCStateMachine(&pebble.Options{FS: fs})
	s.SetLogs(vlog.NewChain())
	if _, err := s.Open(context.Background(), "sm", nil); err != nil {
		t.Fatalf("Open: %v", err)
	}

	id := vlog.LogID{TenantID: "acme", Database: "certs", Log: "issued"}
	first, err := vlog.GenerateSigningKey(vlog.SignatureEd25519, vlog.FirstKeyVersion)
	if err != nil {
		t.Fatalf("GenerateSigningKey: %v", err)
	}
	second, err := vlog.GenerateSigningKey(vlog.SignatureECDSAP256SHA256, vlog.FirstKeyVersion+1)
	if err != nil {
		t.Fatalf("GenerateSigningKey: %v", err)
	}
	desc := vlog.Descriptor{Origin: "db.example.com/acme/certs", Hash: vlog.HashSHA256, VerifierKeys: []string{"key-1"}}
	desc.Keys = []vlog.HeadKey{sealVlogHeadKey(t, first)}
	create, err := protocol.EncodeVerifiableLogCreateWithKey(id, desc, first)
	if err != nil {
		t.Fatal(err)
	}
	results := make([]sm.Result, 1)
	if err := s.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: create}}, results); err != nil {
		t.Fatalf("create Update: %v", err)
	}
	if _, ok := protocol.DecodeAppError(results[0].Data); ok {
		t.Fatalf("create refused: %+v", results[0])
	}

	rotate, err := protocol.EncodeVerifiableLogRotateKey(id, sealVlogHeadKey(t, second), &second)
	if err != nil {
		t.Fatal(err)
	}
	public := s.storage
	drained := make(chan error, 1)
	var publicAfterClose error
	t.Cleanup(func() { mvccUpdateAdmittedHook = nil })
	mvccUpdateAdmittedHook = func() {
		// The seal begins once the Update holds its admission.
		gate.Close()
		_, publicAfterClose = public.Get([]byte("k"))
		if err := gate.Drain(time.Millisecond); err == nil {
			drained <- errors.New("the drain ended while the admitted Update was in flight")
			return
		}
		go func() {
			err := gate.Drain(time.Minute)
			if err == nil {
				fs.sealed.Store(true)
			}
			drained <- err
		}()
	}
	results = make([]sm.Result, 1)
	if err := s.Update(context.Background(), []sm.Entry{{Index: 2, Cmd: rotate}}, results); err != nil {
		t.Fatalf("rotation Update across a seal = %v; want it to complete", err)
	}
	mvccUpdateAdmittedHook = nil
	if _, ok := protocol.DecodeAppError(results[0].Data); ok {
		t.Fatalf("rotation refused: %+v", results[0])
	}
	var sealed *pebbleStorage.SealedError
	if !errors.As(publicAfterClose, &sealed) {
		t.Fatalf("public Get after the gate closed = %v; want a *SealedError", publicAfterClose)
	}
	if err := <-drained; err != nil {
		t.Fatalf("Drain after the admitted Update = %v", err)
	}
	if !fs.sealed.Load() {
		t.Fatal("the seal did not complete after the admitted Update")
	}

	fs.sealed.Store(false)
	gate.Reopen()
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
}
