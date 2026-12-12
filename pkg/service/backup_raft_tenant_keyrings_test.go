package service

import (
	"bytes"
	"context"
	"errors"
	"testing"
)

type fakeRaftKeyrings struct {
	out []RaftTenantKeyring
	err error
}

func (f fakeRaftKeyrings) RaftTenantKeyrings(context.Context) ([]RaftTenantKeyring, error) {
	return f.out, f.err
}

// An encrypted raft backup carries its source's tenant keyrings inside the
// sealed manifest and gives them back to the restore; with no source wired,
// or for a plaintext backup, it carries none; a source failure fails the
// backup (plan 1777 F18, option (b)).
func TestBackupService_RaftBackupCarriesTenantKeyrings(t *testing.T) {
	ctx := context.Background()
	want := RaftTenantKeyring{TenantID: "auto", AutoUnseal: true, Keyring: []byte(`{"version":1}`)}
	keyRef := writeTestKeyFile(t, 0x51)

	svc := mustNewBackupService(t, newMockSnapshotProvider(), WithRaftTenantKeyrings(fakeRaftKeyrings{out: []RaftTenantKeyring{want}})).(*BackupService)
	created, err := svc.CreateBackup(ctx, BackupOptions{Destination: "/backups/raft-keyrings", KeyRef: keyRef})
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	got, err := svc.CarriedTenantKeyrings(ctx, created.ID, "")
	if err != nil || len(got) != 1 || got[0].TenantID != want.TenantID || !got[0].AutoUnseal || !bytes.Equal(got[0].Keyring, want.Keyring) {
		t.Fatalf("CarriedTenantKeyrings = %+v, %v; want %+v", got, err, want)
	}
	for _, shard := range storedShardBytes(t, svc, created.ID) {
		if bytes.Contains(shard, want.Keyring) {
			t.Fatal("the keyring travelled in a shard's bytes")
		}
	}

	plain, err := svc.CreateBackup(ctx, BackupOptions{Destination: "/backups/raft-keyrings-plain", Encryption: EncryptionNone})
	if err != nil {
		t.Fatalf("CreateBackup plaintext: %v", err)
	}
	if got, err := svc.CarriedTenantKeyrings(ctx, plain.ID, ""); err != nil || len(got) != 0 {
		t.Fatalf("plaintext backup carries %+v, %v; want none", got, err)
	}

	unwired := mustNewBackupService(t, newMockSnapshotProvider()).(*BackupService)
	bare, err := unwired.CreateBackup(ctx, BackupOptions{Destination: "/backups/raft-keyrings-unwired", KeyRef: keyRef})
	if err != nil {
		t.Fatalf("CreateBackup unwired: %v", err)
	}
	if got, err := unwired.CarriedTenantKeyrings(ctx, bare.ID, ""); err != nil || len(got) != 0 {
		t.Fatalf("unwired backup carries %+v, %v; want none", got, err)
	}

	if _, err := unwired.CarriedTenantKeyrings(ctx, "no-such-backup", ""); err == nil {
		t.Fatal("CarriedTenantKeyrings of an unknown backup succeeded")
	}

	boom := errors.New("barrier gone")
	failing := mustNewBackupService(t, newMockSnapshotProvider(), WithRaftTenantKeyrings(fakeRaftKeyrings{err: boom})).(*BackupService)
	info, err := failing.CreateBackup(ctx, BackupOptions{Destination: "/backups/raft-keyrings-fail", KeyRef: keyRef})
	if !errors.Is(err, boom) || info == nil || info.Status != BackupStatusFailed {
		t.Fatalf("CreateBackup with a failing keyring source = %+v, %v; want failed with %v", info, err, boom)
	}
}
