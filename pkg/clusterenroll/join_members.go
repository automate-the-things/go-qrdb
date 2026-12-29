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

package clusterenroll

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/clustertls"
	"github.com/jeremyhahn/go-qrdb/pkg/util/securefile"
)

// joinMembersFile keeps, in the data directory, the member identities the
// signing member gave this node with its certificate: one id=identity a line.
const joinMembersFile = "join-members"

// recordJoinMembers keeps the identities a successful join reply named, before
// the certificate is persisted, so a node that has its certificate also has
// them on every later start. A reply that names none writes nothing.
func recordJoinMembers(dataDir string, members map[uint64]string) error {
	if len(members) == 0 {
		return nil
	}
	specs := make([]string, 0, len(members))
	for id, identity := range members {
		specs = append(specs, fmt.Sprintf("%d=%s", id, identity))
	}
	slices.Sort(specs)
	if _, err := cluster.ParseMemberIdentities(specs); err != nil {
		return err
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return &clustertls.WriteError{Path: dataDir, Err: err}
	}
	path := filepath.Join(dataDir, joinMembersFile)
	if err := securefile.WriteFileAtomic(path, []byte(strings.Join(specs, "\n")+"\n"), 0o600); err != nil {
		return &clustertls.WriteError{Path: path, Err: err}
	}
	return nil
}

// AddJoinedMemberIdentities adds to identities the members the join reply of
// this data directory named. What the caller already has stands: a number it
// names keeps its identity, and an identity it names is bound to no second
// number. A data directory that never joined adds nothing.
func AddJoinedMemberIdentities(dataDir string, identities map[uint64]string) error {
	data, err := readFileFn(filepath.Join(dataDir, joinMembersFile))
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	joined, err := cluster.ParseMemberIdentities(strings.Split(string(data), "\n"))
	if err != nil {
		return err
	}
	bound := make(map[string]struct{}, len(identities))
	for _, identity := range identities {
		bound[identity] = struct{}{}
	}
	for id, identity := range joined {
		if _, ok := identities[id]; ok {
			continue
		}
		if _, ok := bound[identity]; ok {
			continue
		}
		identities[id] = identity
	}
	return nil
}
