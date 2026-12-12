package service

import "context"

// RaftTenantKeyring is a volume tenant's key material a raft backup carries
// (plan 1777 F18, option (b)): the tenant barrier's recovery keyring, the
// root key sealed under the tenant's own recovery domain, never under the
// operator or system key (ruling 1888, DS-11434), and the tenant barrier's
// posture. A raft backup is otherwise shard data only, and a wiped node's
// new system barrier cannot open the tenant's old system-managed wrap.
type RaftTenantKeyring struct {
	TenantID string `json:"tenant_id"`
	// AutoUnseal is the barrier's posture: true for a system-managed
	// tenant.
	AutoUnseal bool `json:"auto_unseal,omitempty"`
	// Keyring is seal.StorageBarrier.ExportRecoveryKeyring's output.
	Keyring []byte `json:"keyring"`
}

// RaftTenantKeyringSource lists the keyrings a raft backup carries: one per
// volume tenant whose barrier has recovery keys, none for any other tenant.
type RaftTenantKeyringSource interface {
	RaftTenantKeyrings(ctx context.Context) ([]RaftTenantKeyring, error)
}

// WithRaftTenantKeyrings makes a raft backup carry src's keyrings inside its
// sealed manifest. Only an encrypted backup has a manifest; a plaintext one
// carries none.
func WithRaftTenantKeyrings(src RaftTenantKeyringSource) BackupServiceOption {
	return func(s *BackupService) {
		s.raftKeyrings = src
	}
}

// CarriedTenantKeyrings returns the tenant keyrings raft backup id carries,
// read from its authenticated manifest (keyRef overrides the recorded key
// reference, as for DecryptBackupShard). A plaintext backup carries none.
func (s *BackupService) CarriedTenantKeyrings(ctx context.Context, id, keyRef string) ([]RaftTenantKeyring, error) {
	entry, err := s.loadEntry(ctx, id)
	if err != nil {
		return nil, err
	}
	if entry.envelope == nil {
		return nil, nil
	}
	_, manifest, err := s.resolveManifest(ctx, entry, keyRef)
	if err != nil {
		return nil, err
	}
	return manifest.Tenants, nil
}
