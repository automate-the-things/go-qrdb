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

package service

import (
	"context"
	"errors"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// memberWrappingsTimeout bounds each pass over the credential stores that a
// member's removal makes.
const memberWrappingsTimeout = 30 * time.Second

// SetCredentialKeys binds the credential stores RemoveMember removes a
// leaving member's data-key wrappings from. It is set late, once the
// credential service exists, and is safe to call concurrently with
// RemoveMember; nil unbinds them.
func (s *AdminService) SetCredentialKeys(creds *CredentialService) {
	s.credentialKeys.Store(creds)
}

// removeCredentialMember removes replicaID from the system shard with remove,
// and its wrapping of every credential store's data key with it.
//
// The wrappings go after the change is committed, when the member can no
// longer get the key delivered and write one again. A store whose only
// wrapping is the leaving member's is first given one of this node's, while
// the member can still deliver the key.
//
// A leader that removes itself cannot write afterwards, so its own wrappings
// go first; it is not removed while a store has no wrapping but its own. If
// the removal then fails, it gets the key from another member again.
//
// A wrapping that stays is an error although the member is gone. Repeating
// the call then removes what is left and succeeds.
func (s *AdminService) removeCredentialMember(ctx context.Context, creds *CredentialService, replicaID uint64, remove func() error) error {
	leader, known, err := s.host.LeaderID(shard.ShardKV)
	if err != nil {
		return s.translateMembershipError("remove", err)
	}
	if known && leader == replicaID {
		_, wrapErr := creds.removeKeyWrappings(ctx, replicaID)
		if errors.Is(wrapErr, credentials.ErrOnlyKeyWrapping) {
			return keyWrappingsError(wrapErr)
		}
		if err := remove(); err != nil {
			return err
		}
		return keyWrappingsError(wrapErr)
	}

	takeErr := creds.takeOverOnlyWrappings(ctx, replicaID)
	removeErr := remove()
	if removeErr != nil && !s.alreadyRemoved(ctx, replicaID, removeErr) {
		return removeErr
	}
	// The change is committed: a caller that has gone does not stop the rest.
	removed, err := creds.removeKeyWrappings(context.WithoutCancel(ctx), replicaID)
	if err != nil {
		return keyWrappingsError(errors.Join(err, takeErr))
	}
	if removed {
		return nil
	}
	return removeErr
}

// alreadyRemoved reports whether removeErr refuses the removal of a member an
// earlier call removed.
func (s *AdminService) alreadyRemoved(ctx context.Context, replicaID uint64, removeErr error) bool {
	var notLeader *NotLeaderError
	if errors.As(removeErr, &notLeader) {
		return false
	}
	m, err := s.host.SyncGetShardMembership(ctx, shard.ShardKV)
	if err != nil || m == nil {
		return false
	}
	_, gone := m.Removed[replicaID]
	return gone
}

// keyWrappingsError reports the credential stores that kept a wrapping.
func keyWrappingsError(err error) error {
	if err == nil {
		return nil
	}
	return &MembershipError{Op: "remove credential key wrappings", Err: err}
}

// takeOverOnlyWrappings gives this node a wrapping of each store's data key
// that replicaID alone holds one of.
func (s *CredentialService) takeOverOnlyWrappings(ctx context.Context, replicaID uint64) error {
	return s.eachMemberKeyring(ctx, "take over the credential data key",
		func(ctx context.Context, c *credentials.CredentialService) error {
			st, err := c.CredentialKeyStatus(ctx)
			if err != nil || len(st) != 1 || st[0].ReplicaID != replicaID {
				return err
			}
			return c.RewrapCredentialKey(ctx)
		})
}

// removeKeyWrappings removes replicaID's wrapping from every credential store
// and reports whether any held one. A store that fails is reported and the
// others are still done.
func (s *CredentialService) removeKeyWrappings(ctx context.Context, replicaID uint64) (removed bool, err error) {
	err = s.eachMemberKeyring(ctx, "remove a member's credential key wrappings",
		func(ctx context.Context, c *credentials.CredentialService) error {
			ok, err := c.RemoveKeyWrapping(ctx, replicaID)
			removed = removed || ok
			return err
		})
	return removed, err
}

// eachMemberKeyring is eachKeyring for a change of the cluster's membership,
// which concerns every store whoever asked for it. A node that keeps no data
// key has nothing to do.
func (s *CredentialService) eachMemberKeyring(ctx context.Context, op string, fn func(context.Context, *credentials.CredentialService) error) error {
	ctx, cancel := context.WithTimeout(tenant.WithTenantID(ctx, tenantid.System), memberWrappingsTimeout)
	defer cancel()
	return s.eachKeyring(ctx, op, func(ctx context.Context, c *credentials.CredentialService) error {
		if err := fn(ctx, c); !errors.Is(err, credentials.ErrStrategyNotSupported) {
			return err
		}
		return nil
	})
}
