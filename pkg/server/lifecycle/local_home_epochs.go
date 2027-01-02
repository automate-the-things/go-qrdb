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

package lifecycle

import (
	"slices"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// HomeEpochPlace tells pkg/server's tenant epoch scan where tenantID's home
// keeps ciphertext under the tenant's key. dir is the home's directory, empty
// when it has none. records are the encrypted records of a memory home closed
// in this process. remote reports a node that keeps homes in an object store,
// whose tables no local directory holds; that this node has no directory for the
// tenant does not say the bucket holds nothing, so it is reported then too. A
// home that is closing is an error, since its records are about to be replaced.
// The home is neither opened nor closed.
func (l *LocalTenantHomes) HomeEpochPlace(tenantID string) (dir string, records []byte, remote bool, err error) {
	if err := checkHomeTenantID(tenantID); err != nil {
		return "", nil, false, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closing[tenantID] != nil {
		return "", nil, false, &LocalTenantHomeError{TenantID: tenantID, Err: ErrLocalHomeClosing}
	}
	if l.backend == database.BackendMemory {
		return "", slices.Clone(l.mem[tenantID]), false, nil
	}
	if l.backend == database.BackendObjstore {
		return "", nil, true, nil
	}
	home := l.HomeDir(tenantID)
	exists, err := dirExists(home)
	if err != nil {
		return "", nil, false, &LocalTenantHomeError{TenantID: tenantID, Err: err}
	}
	_, open := l.homes[tenantID]
	if !exists && !open {
		return "", nil, false, nil
	}
	return home, nil, false, nil
}
