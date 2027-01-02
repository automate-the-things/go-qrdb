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

package sqlitevfs

import (
	"errors"
	"fmt"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// wireError rebuilds the server's typed write refusal from err, so
// pkg/sqlitevfs reads the outcome with errors.As whatever the transport.
//
// The embedded transport hands the server's error through unchanged, so a
// typed error already present is returned as is. A network transport
// carries the refusal as a reason and its metadata on a
// *transport.RequestError (errclass.serverWriteRefusal); the typed error is
// rebuilt from them and joined with err, so the wire detail stays readable.
// A status without a reason is never read as a refusal: REST sends 409 for
// both a guard refusal and a command conflict.
func wireError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := errors.AsType[*service.WriteGuardRefusedError](err); ok {
		return err
	}
	if _, ok := errors.AsType[*service.CommandConflictError](err); ok {
		return err
	}
	if _, ok := errors.AsType[*quota.ExceededError](err); ok {
		return err
	}
	if _, ok := errors.AsType[*quota.EntitlementError](err); ok {
		return err
	}
	re, ok := errors.AsType[*transport.RequestError](err)
	if !ok {
		return err
	}
	var typed error
	switch re.Reason {
	case service.ReasonWriteGuardRefused:
		typed = service.WriteGuardRefusedFromMetadata(re.Metadata)
	case service.ReasonCommandConflict:
		typed = service.CommandConflictFromMetadata(re.Metadata)
	case quota.ReasonQuotaExceeded:
		typed = quota.ExceededFromMetadata(re.Metadata)
	case quota.ReasonEntitlementDenied:
		typed = quota.EntitlementFromMetadata(re.Metadata)
	default:
		return err
	}
	return fmt.Errorf("%w: %w", typed, err)
}

// readError maps the transport's not-found outcomes of a read at a revision
// to the server's, so ServiceBackend.GetAt reads an absent key as not found
// rather than a failure.
func readError(err error, key string, revision int64) error {
	if err == nil {
		return nil
	}
	if _, ok := errors.AsType[*transport.KeyNotFoundError](err); ok {
		return fmt.Errorf("%w: %w", &service.KeyNotFoundError{Key: key}, err)
	}
	if _, ok := errors.AsType[*transport.RevisionNotFoundError](err); ok {
		return fmt.Errorf("%w: %w", &service.RevisionNotFoundError{Revision: revision}, err)
	}
	return wireError(err)
}
