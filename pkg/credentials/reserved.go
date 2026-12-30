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

package credentials

import (
	"errors"
	"log/slog"
	"slices"
	"strings"
)

// withheldName stands for a reserved credential's name in an error.
const withheldName = "(reserved)"

// WithReservedPrefixes reserves every credential name that starts with one
// of prefixes for the program that hosts the node. The service itself still
// serves such a name; the layer that serves callers asks CheckNameReserved
// and refuses it. A tenant's service derived from this one (ForTenant)
// reserves none of them.
func WithReservedPrefixes(prefixes ...string) Option {
	return func(s *CredentialService) {
		s.reserved = append(slices.Clone(s.reserved), prefixes...)
	}
}

// CheckNameReserved returns *ReservedCredentialNameError when name lies
// under a reserved prefix, nil otherwise. ServicePrincipalNamePrefix is
// reserved in every store, a tenant's included; the prefixes of
// WithReservedPrefixes only in the store they were given to. It does not read
// the store.
func (s *CredentialService) CheckNameReserved(name string) error {
	if strings.HasPrefix(name, ServicePrincipalNamePrefix) {
		return &ReservedCredentialNameError{Name: name}
	}
	for _, prefix := range s.reserved {
		if strings.HasPrefix(name, prefix) {
			return &ReservedCredentialNameError{Name: name}
		}
	}
	return nil
}

// reservedFailureError reports a failure on a credential under a reserved
// prefix to a caller that acted on the whole store. The message withholds
// the credential's name; the node's log has it.
type reservedFailureError struct{ cause error }

func (e *reservedFailureError) Error() string {
	return "credentials: operation on a credential under a reserved prefix failed; the node log names it"
}

func (e *reservedFailureError) Unwrap() error { return e.cause }

// withholdReserved replaces err's message when err is about one of names
// and that name is reserved.
func (s *CredentialService) withholdReserved(err error, names ...string) error {
	if err == nil {
		return nil
	}
	for _, name := range names {
		if s.CheckNameReserved(name) != nil {
			s.logger.Warn("operation on a reserved credential failed",
				slog.String("name", name),
				slog.String("error", err.Error()))
			return &reservedFailureError{cause: err}
		}
	}
	return err
}

// withholdLayoutConflict is withholdReserved for the names a
// *LayoutConflictError in err's chain lists.
func (s *CredentialService) withholdLayoutConflict(err error) error {
	var conflict *LayoutConflictError
	if !errors.As(err, &conflict) {
		return err
	}
	return s.withholdReserved(err, slices.Concat(conflict.Names, conflict.Refused)...)
}
