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

package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
)

// TestInitializeNode_RefusesALedgerFeatureBeforeAnyShardStarts: a data
// directory whose gate recorded a feature activated that this binary does
// not implement (a node rolled back to N after N+1 saw the activation) is
// refused before the Raft WAL is opened or a shard started, so no entry of
// that feature reaches this binary's state machine. The data directory of
// a node that saw only features this binary implements starts.
func TestInitializeNode_RefusesALedgerFeatureBeforeAnyShardStarts(t *testing.T) {
	const future feature.Feature = "feature-from-a-later-release"
	f := &startFlags{
		smType:          "memory",
		discoveryMethod: "static",
		peers:           []string{"1=127.0.0.1:63912", "2=127.0.0.2:63002"},
		dataDir:         t.TempDir(),
		listen:          "127.0.0.1:63912",
		raftAddress:     "127.0.0.1:63912",
		shardID:         1,
		replicaID:       1,
		deploymentID:    1,
		logFormat:       "text",
		logLevel:        "error",
		host:            testBindHost,
	}
	require.NoError(t, featuregate.RecordActivated(f.dataDir, featuregate.Supported()[0], future))

	_, err := initializeNode(context.Background(), f, nil, nil, audit.FailClosed)
	var refused *featuregate.UnsupportedFeatureError
	require.ErrorAs(t, err, &refused)
	require.Equal(t, future, refused.Feature)
	_, statErr := os.Stat(filepath.Join(f.dataDir, "wal"))
	require.ErrorIs(t, statErr, os.ErrNotExist, "the WAL was opened before the refusal")
}
