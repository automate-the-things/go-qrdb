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

package errclass

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/barrierkeywire"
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

// TestServerWriteRefusal_commandConflict: the server-write encoder gives a
// command conflict the reason and message a client rebuilds it from, without
// the encoder that precedes it in the list.
func TestServerWriteRefusal_commandConflict(t *testing.T) {
	want := &service.CommandConflictError{Message: "prefix moved"}
	reason, md, ok := serverWriteRefusal(&wrappedError{want})
	if !ok || reason != service.ReasonCommandConflict {
		t.Fatalf("serverWriteRefusal() = %q, %v; want %q, true", reason, ok, service.ReasonCommandConflict)
	}
	if got := service.CommandConflictFromMetadata(md); got == nil || got.Error() != want.Error() {
		t.Fatalf("rebuilt error = %v, want %v", got, want)
	}
}

// TestRefusal_barrierKeyOutcomes proves a key provider's refusal and outage
// cross the wire with the barrier alone: the client rebuilds the typed error,
// and the refusal's reason and the outage's cause stay on the server.
func TestRefusal_barrierKeyOutcomes(t *testing.T) {
	tests := []struct {
		name   string
		err    error
		class  Class
		reason string
	}{
		{"refused", &seal.BarrierKeyRefusedError{Barrier: "b1", Reason: "pcr 7 mismatch"}, PermissionDenied, barrierkeywire.ReasonRefused},
		{"unavailable", &seal.BarrierKeyUnavailableError{Barrier: "b1", Err: errors.New("dial hsm: connection refused")}, Unavailable, barrierkeywire.ReasonUnavailable},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := &wrappedError{tc.err}
			if got := Classify(err); got != tc.class {
				t.Fatalf("Classify() = %v, want %v", got, tc.class)
			}
			reason, md, ok := Refusal(err)
			if !ok || reason != tc.reason {
				t.Fatalf("Refusal() = %q, %v; want %q, true", reason, ok, tc.reason)
			}
			if want := barrierkeywire.Metadata("b1"); !reflect.DeepEqual(md, want) {
				t.Fatalf("metadata = %v, want %v (the barrier alone)", md, want)
			}
			rebuilt := transport.RefusalError(reason, md)
			if rebuilt == nil {
				t.Fatalf("RefusalError(%q) = nil", reason)
			}
			if reflect.TypeOf(rebuilt) != reflect.TypeOf(tc.err) {
				t.Fatalf("rebuilt %T, want %T", rebuilt, tc.err)
			}
			if msg := Message(err); msg != rebuilt.Error() {
				t.Fatalf("Message() = %q, want %q (the outcome and barrier alone)", msg, rebuilt.Error())
			}
			switch e := rebuilt.(type) {
			case *seal.BarrierKeyRefusedError:
				if e.Barrier != "b1" || e.Reason != "" {
					t.Fatalf("rebuilt refusal = %+v; want barrier b1 and no reason", e)
				}
			case *seal.BarrierKeyUnavailableError:
				if e.Barrier != "b1" || e.Err != nil {
					t.Fatalf("rebuilt outage = %+v; want barrier b1 and no cause", e)
				}
			}
		})
	}
}

// TestRefusal_barrierKeyOutcomeUnderAnotherClassCarriesNone proves a key
// provider outcome wrapped by an error of another class does not reach the
// client as the outcome.
func TestRefusal_barrierKeyOutcomeUnderAnotherClassCarriesNone(t *testing.T) {
	for _, cause := range []error{
		&seal.BarrierKeyRefusedError{Barrier: "b1", Reason: "pcr 7 mismatch"},
		&seal.BarrierKeyUnavailableError{Barrier: "b1"},
	} {
		err := &user.IndexCompensationError{Op: "update", Cause: cause}
		if got := Classify(err); got != DataLoss {
			t.Fatalf("Classify(%T) = %v, want DataLoss", cause, got)
		}
		if reason, md, ok := Refusal(err); ok || reason != "" || md != nil {
			t.Fatalf("Refusal(%T) = %q, %v, %v; want none", cause, reason, md, ok)
		}
		// The provider's reason stays on the node whatever class the outer
		// error answers (SPEC barrier-key-provider).
		if msg := Message(err); strings.Contains(msg, "pcr 7 mismatch") {
			t.Fatalf("Message(%T) = %q carries the provider's reason", cause, msg)
		}
	}
}

// TestRefusal_unsealFailureOverBarrierKeyOutcomeKeepsItsReason: an unseal
// failure whose strategy's error is a key provider outcome answers the
// unseal failure's class, and its own reason reaches the client --
// errors.Is(err, seal.ErrUnsealFailed) holds there -- while no field of the
// provider's outcome or of the cause behind it does.
func TestRefusal_unsealFailureOverBarrierKeyOutcomeKeepsItsReason(t *testing.T) {
	for name, cause := range map[string]error{
		"refused":     &seal.BarrierKeyRefusedError{Barrier: "tenant/acme", Reason: "pcr 7 mismatch"},
		"unavailable": &seal.BarrierKeyUnavailableError{Barrier: "tenant/acme", Err: errors.New("hsm slot 7 down")},
		"wrapped":     &wrappedError{&seal.BarrierKeyUnavailableError{Barrier: "tenant/acme", Err: errors.New("hsm slot 7 down")}},
	} {
		t.Run(name, func(t *testing.T) {
			err := &wrappedError{&seal.UnsealError{Strategy: "test-kms", Err: cause}}
			if got := Classify(err); got != Internal {
				t.Fatalf("Classify() = %v, want Internal", got)
			}
			reason, md, ok := Refusal(err)
			if !ok || reason != transport.ReasonBarrierUnsealFailed {
				t.Fatalf("Refusal() = %q, %v, %v; want %q", reason, md, ok, transport.ReasonBarrierUnsealFailed)
			}
			if len(md) != 0 {
				t.Fatalf("Refusal() metadata = %v, want none", md)
			}
			rebuilt := transport.RefusalError(reason, md)
			if !errors.Is(rebuilt, seal.ErrUnsealFailed) {
				t.Fatalf("the client's error %v is not seal.ErrUnsealFailed", rebuilt)
			}
			if errors.Is(rebuilt, seal.ErrBarrierKeyUnavailable) || errors.Is(rebuilt, seal.ErrBarrierKeyRefused) {
				t.Fatalf("the client's error %v carries the provider's outcome", rebuilt)
			}
			if msg := Message(err); strings.Contains(msg, "pcr 7") || strings.Contains(msg, "hsm slot 7") {
				t.Fatalf("Message() = %q carries the provider's cause", msg)
			}
			if d, ok := RetryAfter(err); ok {
				t.Fatalf("RetryAfter() = %v, want none", d)
			}
		})
	}
}

// TestPruneKeyErrors_cutsTheProviderOutcome: the pruned chain answers the
// outer error's own identity and never the provider's outcome or its cause.
func TestPruneKeyErrors_cutsTheProviderOutcome(t *testing.T) {
	cause := errors.New("hsm slot 7 down")
	key := &seal.BarrierKeyUnavailableError{Barrier: "tenant/acme", Err: cause}
	outer := &seal.UnsealError{Strategy: "test-kms", Err: key}
	sibling := errors.New("joined beside the outcome")
	pruned := pruneKeyErrors(&wrappedError{errors.Join(outer, sibling)})
	if !errors.Is(pruned, seal.ErrUnsealFailed) {
		t.Fatal("the pruned chain lost the unseal failure")
	}
	if got, ok := errors.AsType[*seal.UnsealError](pruned); !ok || got != outer {
		t.Fatalf("errors.As(*seal.UnsealError) = %v, %v; want the outer error", got, ok)
	}
	for _, target := range []error{cause, key, seal.ErrBarrierKeyUnavailable, sibling} {
		if errors.Is(pruned, target) {
			t.Fatalf("the pruned chain reaches %v", target)
		}
	}
	if _, ok := errors.AsType[*seal.BarrierKeyUnavailableError](pruned); ok {
		t.Fatal("the pruned chain reaches the provider's outcome")
	}
	if strings.Contains(pruned.Error(), "hsm slot 7") {
		t.Fatalf("the pruned chain prints the cause: %q", pruned.Error())
	}
	if pruneKeyErrors(key) != nil {
		t.Fatal("a key provider error prunes to nothing")
	}
	plain := errors.New("plain")
	if pruneKeyErrors(plain) != plain {
		t.Fatal("an error without a key provider error is itself")
	}
}

// TestPruneKeyErrors_unwrapsEachWrapperForm: the pruned chain reaches the
// outer error through each wrapper form its Unwrap reads -- a single %w, and
// a multi-%w whose Unwrap returns a slice -- and cuts what is joined beside
// it at every depth.
func TestPruneKeyErrors_unwrapsEachWrapperForm(t *testing.T) {
	cause := errors.New("hsm slot 7 down")
	key := &seal.BarrierKeyUnavailableError{Barrier: "tenant/acme", Err: cause}
	outer := &seal.UnsealError{Strategy: "test-kms", Err: key}
	sibling := errors.New("wrapped beside the outcome")
	for name, err := range map[string]error{
		"single":            fmt.Errorf("open: %w", outer),
		"multi":             fmt.Errorf("open: %w; %w", sibling, outer),
		"single over multi": fmt.Errorf("init: %w", fmt.Errorf("open: %w; %w", outer, sibling)),
	} {
		t.Run(name, func(t *testing.T) {
			pruned := pruneKeyErrors(err)
			if got, ok := errors.AsType[*seal.UnsealError](pruned); !ok || got != outer {
				t.Fatalf("errors.As(*seal.UnsealError) = %v, %v; want the outer error", got, ok)
			}
			for _, target := range []error{cause, key, seal.ErrBarrierKeyUnavailable, sibling} {
				if errors.Is(pruned, target) {
					t.Fatalf("the pruned chain reaches %v", target)
				}
			}
		})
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
