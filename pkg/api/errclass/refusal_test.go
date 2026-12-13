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

package errclass

import (
	"errors"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/wireconflict"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	dberrors "github.com/jeremyhahn/go-qrdb/pkg/errors"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/lock"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestRefusal_factorConditionFailed(t *testing.T) {
	want := &auth.FactorConditionFailedError{
		UserID: 9, Type: auth.AuthFactorMTLS, Condition: auth.FactorConditionNoActiveOfType,
		CurrentVersion: 3, ExistingFactorID: "f-1",
	}
	reason, md, ok := Refusal(&wrappedError{want})
	if !ok || reason != auth.ReasonFactorConditionFailed {
		t.Fatalf("Refusal() = %q, %v; want %q, true", reason, ok, auth.ReasonFactorConditionFailed)
	}
	if got := auth.FactorConditionFailedFromMetadata(md); *got != *want {
		t.Fatalf("metadata decodes to %+v, want %+v", got, want)
	}
}

func TestRefusal_userConcurrentUpdate(t *testing.T) {
	want := &user.ConcurrentUpdateError{ID: 9}
	reason, md, ok := Refusal(&wrappedError{want})
	if !ok || reason != transport.ReasonUserConcurrentUpdate {
		t.Fatalf("Refusal() = %q, %v; want %q, true", reason, ok, transport.ReasonUserConcurrentUpdate)
	}
	if got := transport.UserConcurrentUpdateFromMetadata(md); *got != *want {
		t.Fatalf("metadata decodes to %+v, want %+v", got, want)
	}
	if got := Classify(want); got != Aborted {
		t.Fatalf("Classify(lost race) = %v, want Aborted", got)
	}
}

// TestRefusal_accountNotPending pins that a refused activation travels as its
// own ACCOUNT_NOT_PENDING refusal under FailedPrecondition and rebuilds into
// the same typed value on the client.
func TestRefusal_accountNotPending(t *testing.T) {
	for _, want := range []*user.AccountNotPendingError{
		{ID: 9, Lifecycle: string(user.LifecycleActive)},
		{ID: 9, Lifecycle: string(user.LifecyclePending), HasCredential: true},
	} {
		reason, md, ok := Refusal(&wrappedError{want})
		if !ok || reason != transport.ReasonAccountNotPending {
			t.Fatalf("Refusal(%+v) = %q, %v; want %q, true", want, reason, ok, transport.ReasonAccountNotPending)
		}
		if got := transport.RefusalError(reason, md); !reflect.DeepEqual(got, want) {
			t.Fatalf("Refusal(%+v) rebuilds %#v, want %#v", want, got, want)
		}
		if got := Classify(want); got != FailedPrecondition {
			t.Fatalf("Classify(not pending) = %v, want FailedPrecondition", got)
		}
	}
}

// An activation refusal wrapped by an error of another class keeps that class
// and carries no refusal a client would rebuild as a lost race.
func TestRefusal_accountNotPendingUnderDataLossCarriesNone(t *testing.T) {
	err := &user.IndexCompensationError{Op: "activate", Cause: &user.AccountNotPendingError{ID: 9, Lifecycle: "active"}}
	if got := Classify(err); got != DataLoss {
		t.Fatalf("Classify() = %v, want DataLoss", got)
	}
	if reason, md, ok := Refusal(err); ok || reason != "" || md != nil {
		t.Fatalf("Refusal() = %q, %v, %v; want none", reason, md, ok)
	}
}

func TestRefusal_commandConflict(t *testing.T) {
	want := &service.CommandConflictError{Message: "unique index system/system/member.Email: value already taken"}
	reason, md, ok := Refusal(&wrappedError{want})
	if !ok || reason != wireconflict.Reason {
		t.Fatalf("Refusal() = %q, %v; want %q, true", reason, ok, wireconflict.Reason)
	}
	if got := wireconflict.Message(md); got != want.Message {
		t.Fatalf("metadata decodes to %q, want Message %q", got, want.Message)
	}
	// The client rebuild of the same refusal is the public conflict error.
	var qe *dberrors.QRDBError
	if rebuilt := transport.RefusalError(reason, md); !errors.As(rebuilt, &qe) || qe.Code != dberrors.ErrConflict {
		t.Fatalf("client rebuild = %v, want a *QRDBError with Code ErrConflict", rebuilt)
	}
	if got := Classify(want); got != AlreadyExists {
		t.Fatalf("Classify(command conflict) = %v, want AlreadyExists", got)
	}
}

func TestRefusal_barrierSentinels(t *testing.T) {
	cases := map[error]string{
		seal.ErrNotInitialized:           transport.ReasonBarrierNotInitialized,
		seal.ErrCredentialMismatch:       transport.ReasonBarrierCredentialMismatch,
		seal.ErrPassphraseChangeConflict: transport.ReasonBarrierPassphraseChangeConflict,
		seal.ErrRootKeyWriteInProgress:   transport.ReasonBarrierRootKeyWriteInProgress,
		seal.ErrUnsealFailed:             transport.ReasonBarrierUnsealFailed,
	}
	for sentinel, want := range cases {
		reason, md, ok := Refusal(&wrappedError{sentinel})
		if !ok || reason != want || md != nil {
			t.Fatalf("Refusal(%v) = %q, %v, %v; want %q, nil, true", sentinel, reason, md, ok, want)
		}
		if got := transport.RefusalError(reason, md); !errors.Is(got, sentinel) {
			t.Fatalf("RefusalError(%q) = %v, want %v", reason, got, sentinel)
		}
	}
}

func TestClassify_unsealFailedIsInternal(t *testing.T) {
	err := &seal.UnsealError{Strategy: "passphrase", Err: seal.ErrSealed}
	if got := Classify(err); got != Internal {
		t.Fatalf("Classify(%v) = %v, want Internal", err, got)
	}
	reason, md, ok := Refusal(err)
	if !ok || reason != transport.ReasonBarrierUnsealFailed {
		t.Fatalf("Refusal(%v) = %q, %v, %v; want %q, true", err, reason, md, ok, transport.ReasonBarrierUnsealFailed)
	}
	got := transport.RefusalError(reason, nil)
	if !errors.Is(got, seal.ErrUnsealFailed) {
		t.Fatalf("RefusalError(%q) = %v, want it to match seal.ErrUnsealFailed", reason, got)
	}
	if errors.Is(got, seal.ErrCredentialMismatch) {
		t.Fatalf("RefusalError(%q) = %v, must not match seal.ErrCredentialMismatch", reason, got)
	}
}

// TestRefusal_vlog checks each verifiable-log refusal a client rebuilds typed
// carries its reason and metadata through a wrap, and keeps its class.
func TestRefusal_vlog(t *testing.T) {
	id := vlog.LogID{TenantID: "acme", Database: "ledger", Log: "certs"}
	cases := []struct {
		err    error
		reason string
		class  Class
	}{
		{&vlog.LogExistsError{ID: id}, vlog.ReasonLogExists, AlreadyExists},
		{&vlog.CheckpointExistsError{Size: 5}, vlog.ReasonCheckpointExists, AlreadyExists},
		{&vlog.ExpireNotAllowedError{ID: id}, vlog.ReasonExpireNotAllowed, FailedPrecondition},
	}
	for _, c := range cases {
		reason, md, ok := Refusal(&wrappedError{c.err})
		if !ok || reason != c.reason {
			t.Fatalf("Refusal(%T) = %q, %v; want %q, true", c.err, reason, ok, c.reason)
		}
		if got := transport.RefusalError(reason, md); !reflect.DeepEqual(got, c.err) {
			t.Fatalf("Refusal(%T) rebuilds %#v, want %#v", c.err, got, c.err)
		}
		if got := Classify(c.err); got != c.class {
			t.Fatalf("Classify(%T) = %v, want %v", c.err, got, c.class)
		}
	}
}

// A failed rollback over a lost race is DataLoss, not a conflict to retry, so
// it carries no refusal a client would rebuild as one.
func TestRefusal_userConcurrentUpdateUnderDataLossCarriesNone(t *testing.T) {
	err := &user.IndexCompensationError{Op: "update", Cause: &user.ConcurrentUpdateError{ID: 9}}
	if got := Classify(err); got != DataLoss {
		t.Fatalf("Classify() = %v, want DataLoss", got)
	}
	if reason, md, ok := Refusal(err); ok || reason != "" || md != nil {
		t.Fatalf("Refusal() = %q, %v, %v; want none", reason, md, ok)
	}
}

// TestRefusal_lockOutcomes pins that each typed lock outcome carries its
// reason and metadata, so a remote client rebuilds it with its key, holder
// and tokens rather than a bare status.
func TestRefusal_lockOutcomes(t *testing.T) {
	tests := []struct {
		name   string
		err    error
		reason string
		decode func(map[string]string) error
	}{
		{
			name:   "held",
			err:    &lock.LockHeldError{Key: "k", HolderID: "h"},
			reason: lock.ReasonLockHeld,
			decode: func(md map[string]string) error { return lock.LockHeldFromMetadata(md) },
		},
		{
			name:   "not holder",
			err:    &lock.NotLockHolderError{Key: "k", ExpectedToken: 3, ActualToken: 4},
			reason: lock.ReasonNotLockHolder,
			decode: func(md map[string]string) error { return lock.NotLockHolderFromMetadata(md) },
		},
		{
			name:   "not found",
			err:    &lock.LockNotFoundError{Key: "k"},
			reason: lock.ReasonLockNotFound,
			decode: func(md map[string]string) error { return lock.LockNotFoundFromMetadata(md) },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reason, md, ok := Refusal(&wrappedError{tt.err})
			if !ok || reason != tt.reason {
				t.Fatalf("Refusal() = %q, %v; want %q, true", reason, ok, tt.reason)
			}
			if got := tt.decode(md); !reflect.DeepEqual(got, tt.err) {
				t.Fatalf("metadata decodes to %+v, want %+v", got, tt.err)
			}
		})
	}
}

// TestRefusal_lockOutcomeUnderAnotherClassCarriesNone pins that a lock
// outcome wrapped by an error of another class is not sent as the lock
// outcome: the client would rebuild the lock error and lose the real class.
func TestRefusal_lockOutcomeUnderAnotherClassCarriesNone(t *testing.T) {
	err := &user.IndexCompensationError{Op: "update", Cause: &lock.LockNotFoundError{Key: "k"}}
	if got := Classify(err); got != DataLoss {
		t.Fatalf("Classify() = %v, want DataLoss", got)
	}
	if reason, md, ok := Refusal(err); ok || reason != "" || md != nil {
		t.Fatalf("Refusal() = %q, %v, %v; want none", reason, md, ok)
	}
}

// TestRefusal_serverWriteRefusals proves the four refusals a SQLite page
// store write reads as outcomes cross the wire with a reason and metadata
// that rebuild the typed error (go-qrdb#926).
func TestRefusal_serverWriteRefusals(t *testing.T) {
	tests := []struct {
		name   string
		err    error
		reason string
		decode func(map[string]string) error
	}{
		{
			name:   "write guard refused",
			err:    &service.WriteGuardRefusedError{Key: "sqlite/db/writer"},
			reason: service.ReasonWriteGuardRefused,
			decode: func(md map[string]string) error { return service.WriteGuardRefusedFromMetadata(md) },
		},
		{
			name:   "command conflict",
			err:    &service.CommandConflictError{Message: "prefix moved"},
			reason: service.ReasonCommandConflict,
			decode: func(md map[string]string) error { return service.CommandConflictFromMetadata(md) },
		},
		{
			name:   "quota exceeded",
			err:    &quota.ExceededError{TenantID: "t1", Resource: quota.ResourceSQLiteDatabases, Current: 3, Limit: 3},
			reason: quota.ReasonQuotaExceeded,
			decode: func(md map[string]string) error { return quota.ExceededFromMetadata(md) },
		},
		{
			name:   "entitlement denied",
			err:    &quota.EntitlementError{TenantID: "t1", Feature: "sqlite_vfs"},
			reason: quota.ReasonEntitlementDenied,
			decode: func(md map[string]string) error { return quota.EntitlementFromMetadata(md) },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reason, md, ok := Refusal(&wrappedError{tt.err})
			if !ok || reason != tt.reason {
				t.Fatalf("Refusal() = %q, %v; want %q, true", reason, ok, tt.reason)
			}
			if got := tt.decode(md); !reflect.DeepEqual(got, tt.err) {
				t.Fatalf("metadata decodes to %+v, want %+v", got, tt.err)
			}
		})
	}
}

// TestRefusal_serverWriteRefusalUnderAnotherClassCarriesNone proves a write
// refusal wrapped by an error of another class does not reach the client as
// the refusal.
func TestRefusal_serverWriteRefusalUnderAnotherClassCarriesNone(t *testing.T) {
	err := &user.IndexCompensationError{Op: "update", Cause: &quota.ExceededError{TenantID: "t1"}}
	if got := Classify(err); got != DataLoss {
		t.Fatalf("Classify() = %v, want DataLoss", got)
	}
	if reason, md, ok := Refusal(err); ok || reason != "" || md != nil {
		t.Fatalf("Refusal() = %q, %v, %v; want none", reason, md, ok)
	}
}

func TestRefusal_adminCredentialRequiresCA(t *testing.T) {
	want := &ceremony.AdminCredentialRequiresCAError{Path: "generate"}
	reason, md, ok := Refusal(&wrappedError{want})
	if !ok || reason != ceremony.ReasonAdminCredentialRequiresCA {
		t.Fatalf("Refusal() = %q, %v; want %q, true", reason, ok, ceremony.ReasonAdminCredentialRequiresCA)
	}
	if got := ceremony.AdminCredentialRequiresCAFromMetadata(md); *got != *want {
		t.Fatalf("metadata decodes to %+v, want %+v", got, want)
	}
	if got := Classify(want); got != FailedPrecondition {
		t.Fatalf("Classify(no CA) = %v, want FailedPrecondition", got)
	}
}

func TestRefusal_featureNotActive(t *testing.T) {
	want := &feature.NotActiveError{Feature: featuregate.StrictIsolation, ShardID: 7}
	reason, md, ok := Refusal(&wrappedError{want})
	if !ok || reason != transport.ReasonFeatureNotActive {
		t.Fatalf("Refusal() = %q, %v; want %q, true", reason, ok, transport.ReasonFeatureNotActive)
	}
	if got := transport.FeatureNotActiveFromMetadata(md); *got != *want {
		t.Fatalf("metadata decodes to %+v, want %+v", got, want)
	}
	if got := transport.FeatureNotActiveFromMetadata(map[string]string{}); got.ShardID != 0 {
		t.Fatalf("a missing shard id decodes to %d, want 0", got.ShardID)
	}
}

func TestRefusal_invalidIsolationPolicy(t *testing.T) {
	want := &tenant.InvalidIsolationPolicyError{Value: "loose"}
	reason, md, ok := Refusal(&wrappedError{want})
	if !ok || reason != transport.ReasonInvalidIsolationPolicy {
		t.Fatalf("Refusal() = %q, %v; want %q, true", reason, ok, transport.ReasonInvalidIsolationPolicy)
	}
	if got := transport.InvalidIsolationPolicyFromMetadata(md); *got != *want {
		t.Fatalf("metadata decodes to %+v, want %+v", got, want)
	}
}


func TestRefusal_isolationPolicyChange(t *testing.T) {
	want := &tenant.IsolationPolicyChangeError{From: "strict", To: "operator-access"}
	reason, md, ok := Refusal(&wrappedError{want})
	if !ok || reason != transport.ReasonIsolationPolicyChange {
		t.Fatalf("Refusal() = %q, %v; want %q, true", reason, ok, transport.ReasonIsolationPolicyChange)
	}
	if got := transport.IsolationPolicyChangeFromMetadata(md); *got != *want {
		t.Fatalf("metadata decodes to %+v, want %+v", got, want)
	}
	if got, ok := transport.RefusalError(reason, md).(*tenant.IsolationPolicyChangeError); !ok || *got != *want {
		t.Fatalf("RefusalError() = %v, want %+v", got, want)
	}
}

// TestRefusal_sameClassOtherErrorsCarryNone pins that the feature-not-active
// and invalid-isolation-policy encoders key on the error's type, not only its
// class: another Unavailable or InvalidArgument error carries no refusal.
func TestRefusal_sameClassOtherErrorsCarryNone(t *testing.T) {
	for want, err := range map[Class]error{
		Unavailable:     &tenant.TenantUndoPendingError{TenantID: "t", Pending: []string{"n"}},
		InvalidArgument: &tenant.InitStatementRequiredError{TenantID: "t"},
	} {
		if got := Classify(err); got != want {
			t.Fatalf("Classify(%v) = %s, want %s", err, got, want)
		}
		if reason, md, ok := Refusal(err); ok || reason != "" || md != nil {
			t.Fatalf("Refusal(%v) = %q, %v, %v; want none", err, reason, md, ok)
		}
	}
}

// A feature refusal wrapped by an error that reclassifies it keeps the
// wrapper's own wire shape.
func TestRefusal_reclassifiedFeatureRefusalsCarryNone(t *testing.T) {
	for _, err := range []error{
		&service.VectorMetricNotActiveError{IndexType: "FLAT", Feature: featuregate.VectorManhattan},
	} {
		if reason, _, ok := Refusal(err); ok && reason == transport.ReasonFeatureNotActive {
			t.Fatalf("Refusal(%T) = %q, want no feature refusal", err, reason)
		}
	}
}

func TestRefusal_replicaRefusalsUnchanged(t *testing.T) {
	cases := map[string]struct {
		err  error
		want string
	}{
		"not a replica": {err: &placement.NotAReplicaError{TenantID: "t", Database: "d"}, want: replicaforward.ReasonNotAReplica},
		"not leader":    {err: &service.NotLeaderError{LeaderAddress: "leader.example.com:7000"}, want: replicaforward.ReasonNotLeader},
		"lease ttl on a follower": {
			err:  &service.LeaseTTLNotLeaderError{NotLeaderError: service.NotLeaderError{LeaderAddress: "leader.example.com:7000"}},
			want: replicaforward.ReasonNotLeader,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			wantReason, wantMD, _ := replicaforward.Refusal(tc.err)
			reason, md, ok := Refusal(tc.err)
			if !ok || reason != tc.want || reason != wantReason || len(md) != len(wantMD) {
				t.Fatalf("Refusal() = %q, %v, %v; want %q with %v", reason, md, ok, tc.want, wantMD)
			}
		})
	}
}

func TestRefusal_otherErrorsCarryNone(t *testing.T) {
	for _, err := range []error{nil, errors.New("boom"), auth.ErrFactorAlreadyExists, service.ErrFactorSetContended} {
		if reason, md, ok := Refusal(err); ok || reason != "" || md != nil {
			t.Fatalf("Refusal(%v) = %q, %v, %v; want none", err, reason, md, ok)
		}
	}
}

func TestRefusal_vectorNamespaceNotFound(t *testing.T) {
	for _, ns := range []string{"docs", ""} {
		reason, md, ok := Refusal(&wrappedError{&service.NamespaceNotFoundError{Namespace: ns}})
		if !ok || reason != transport.ReasonVectorNamespaceNotFound {
			t.Fatalf("Refusal() = %q, %v; want %q, true", reason, ok, transport.ReasonVectorNamespaceNotFound)
		}
		want := &transport.NamespaceNotFoundError{Namespace: ns}
		if got := transport.NamespaceNotFoundFromMetadata(md); *got != *want {
			t.Fatalf("metadata decodes to %+v, want %+v", got, want)
		}
	}
}

func TestRefusal_vectorDimensionMismatch(t *testing.T) {
	for _, e := range []*service.DimensionMismatchError{{Expected: 768, Actual: 384}, {Expected: 3, Actual: 0}} {
		reason, md, ok := Refusal(&wrappedError{e})
		if !ok || reason != transport.ReasonVectorDimensionMismatch {
			t.Fatalf("Refusal() = %q, %v; want %q, true", reason, ok, transport.ReasonVectorDimensionMismatch)
		}
		want := &transport.DimensionMismatchError{Expected: e.Expected, Got: e.Actual}
		if got := transport.DimensionMismatchFromMetadata(md); *got != *want {
			t.Fatalf("metadata decodes to %+v, want %+v", got, want)
		}
	}
}

func TestVectorRefusal_otherErrorsCarryNone(t *testing.T) {
	for _, err := range []error{errors.New("plain"), &service.NamespaceExistsError{Namespace: "docs"}} {
		if reason, md, ok := vectorRefusal(err); ok || reason != "" || md != nil {
			t.Fatalf("vectorRefusal(%v) = %q, %v, %v; want none", err, reason, md, ok)
		}
	}
}

func TestClassify_factorConditionAndContention(t *testing.T) {
	if got := Classify(&auth.FactorConditionFailedError{}); got != AlreadyExists {
		t.Fatalf("Classify(condition failed) = %v, want AlreadyExists", got)
	}
	if got := Classify(&service.FactorSetContendedError{UserID: 1, Attempts: 64}); got != Aborted {
		t.Fatalf("Classify(contended) = %v, want Aborted", got)
	}
}

// A follower's TimeToLive refusal is as unavailable as any not-leader refusal
// where no transport forwards it.
func TestClassify_leaseTTLOnAFollowerIsUnavailable(t *testing.T) {
	if got := Classify(&service.LeaseTTLNotLeaderError{}); got != Unavailable {
		t.Fatalf("Classify(lease ttl not leader) = %v, want Unavailable", got)
	}
}
