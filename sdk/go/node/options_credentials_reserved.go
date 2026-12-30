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

package node

import (
	"slices"
	"strconv"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// reservedPrefixesField names the option in a *ConfigError.
const reservedPrefixesField = "WithReservedCredentialPrefixes"

// WithReservedCredentialPrefixes keeps every credential name that starts
// with one of prefixes for the program that hosts the node. In the system
// store each credential verb, on every transport and the embedded one,
// refuses such a name with *credentials.ReservedCredentialNameError, whatever
// permission the caller holds, and lists leave it out. The program reads and
// writes the names through Node.ReservedCredentials. Tenants' stores are not
// affected. The option adds to the prefixes of an earlier use; a cluster
// needs the same prefixes on every node, because each node refuses for the
// callers it serves.
//
// An empty prefix, and one that names go-qrdb's own records ("__sys:"),
// fails the node's constructor with a *ConfigError.
func WithReservedCredentialPrefixes(prefixes ...string) NodeOption {
	return func(o *nodeOptions) {
		o.reservedCredentials = append(o.reservedCredentials, prefixes...)
	}
}

// checkReservedCredentialPrefixes refuses a prefix that would reserve every
// name, or that covers or lies in go-qrdb's own record namespace.
func checkReservedCredentialPrefixes(prefixes []string) error {
	for _, prefix := range prefixes {
		if strings.TrimSpace(prefix) == "" {
			return &ConfigError{Field: reservedPrefixesField, Message: "must not hold an empty prefix"}
		}
		overlap := min(len(prefix), len(kvstore.ReservedPrefixSystem))
		if prefix[:overlap] == kvstore.ReservedPrefixSystem[:overlap] {
			return &ConfigError{
				Field:   reservedPrefixesField,
				Message: "prefix " + strconv.Quote(prefix) + " names go-qrdb's own records",
			}
		}
	}
	return nil
}

// ReservedCredentials returns the handle on the system store's credentials
// under prefix, which must be one of the prefixes the node was built with
// (WithReservedCredentialPrefixes); any other is refused with a
// *ConfigError. No transport serves the handle.
func (n *Node) ReservedCredentials(prefix string) (*ReservedCredentials, error) {
	if !slices.Contains(n.reservedPrefixes, prefix) {
		return nil, &ConfigError{
			Field:   reservedPrefixesField,
			Message: "does not reserve prefix " + strconv.Quote(prefix),
		}
	}
	return &ReservedCredentials{node: n, prefix: prefix}, nil
}
