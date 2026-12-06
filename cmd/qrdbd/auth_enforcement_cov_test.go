package main

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/firstboot"
)

// TestBootstrapAuthEnforcement_InvalidAuditFailurePolicyFailsBoot covers an
// auth.audit_failure_policy the parser does not know: boot refuses it rather
// than guessing how a failed audit write should be handled.
func TestBootstrapAuthEnforcement_InvalidAuditFailurePolicyFailsBoot(t *testing.T) {
	store := make(map[string][]byte)
	mock := newMockKVStore(store)
	tx := newMockTransactionServicer(store)
	node := &mockRaftNode{}
	mgmt, err := bootstrapUserRoleStores(
		context.Background(), mock, mock, tx, node, testLeaderWait,
		1, 1, &mockTenantServicer{}, false, nil, "", nil,
		auth.MTLSBindingEnrolled, nil, nil, nil, soTrustSeams{},
	)
	require.NoError(t, err)

	_, err = bootstrapAuthEnforcement(
		context.Background(), mgmt, t.TempDir(), node,
		audit.NewNoopLogger(), false, "", qrdbconfig.AuthABACConfig{},
		nil, nil, nil, nil, nil, "", "not-a-policy", "",
		firstboot.NewAwaitingAdminCredentialProbe(), nil, nil,
	)
	require.Error(t, err)
	var abe *AuthBootstrapError
	require.True(t, errors.As(err, &abe))
	assert.Equal(t, "auth.audit_failure_policy", abe.Step)
}
