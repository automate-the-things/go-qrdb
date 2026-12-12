package service

import (
	"context"
	"testing"
)

// TestVerifyBackup_EncryptedBackupMissingEnvelopeIsInvalid covers an
// encrypted backup whose envelope object was deleted from the sink: the
// manifest can no longer be authenticated, so verify must report the backup
// invalid instead of trusting the artifact checksum alone.
func TestVerifyBackup_EncryptedBackupMissingEnvelopeIsInvalid(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme")
	src.put(t, "default/x", "1", src.system, src.tenants["acme"])
	sink := newMapSink()
	svc := newStandaloneService(t, src, sink)
	info, err := svc.CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	if info.Encryption == EncryptionNone {
		t.Fatalf("standalone backup encryption = %q, want encrypted", info.Encryption)
	}

	sink.mu.Lock()
	delete(sink.envs, info.ID)
	sink.mu.Unlock()

	// A fresh service reads the backup back from the sink, as a restart or
	// an offline verify does.
	fresh := newStandaloneService(t, src, sink)
	vr, err := fresh.VerifyBackup(ctx, info.ID)
	if err != nil {
		t.Fatalf("VerifyBackup: %v", err)
	}
	if vr.Valid || len(vr.Errors) == 0 {
		t.Fatalf("VerifyBackup with the envelope deleted = %+v, want invalid with a reason", vr)
	}
}
