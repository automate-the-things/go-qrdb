// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

package lifecycle

import (
	"slices"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// HomeEpochPlace tells pkg/server's tenant epoch scan where tenantID's home
// keeps ciphertext under the tenant's key. dir is the home's directory, empty
// when it has none. records are the encrypted records of a memory home closed
// in this process. remote reports an object-store home, whose tables no local
// directory holds. A home that is closing is an error, since its records are
// about to be replaced. The home is neither opened nor closed.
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
	home := l.HomeDir(tenantID)
	exists, err := dirExists(home)
	if err != nil {
		return "", nil, false, &LocalTenantHomeError{TenantID: tenantID, Err: err}
	}
	_, open := l.homes[tenantID]
	if !exists && !open {
		return "", nil, false, nil
	}
	return home, nil, l.backend == database.BackendObjstore, nil
}
