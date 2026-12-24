//go:build qrdb_ts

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
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
)

// TestRunStart_RecordsDataFeatureOnFirstWrite proves a daemon with no feature
// gate -- raft-free, and a single raft node, whose host has no transport --
// commits time-series-data to its data directory's activation ledger with the
// first time-series write, and not when it starts.
func TestRunStart_RecordsDataFeatureOnFirstWrite(t *testing.T) {
	for _, mode := range []string{capabilities.ModeStandalone, capabilities.ModeRaft} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			serving := servingHook(t)
			var base string
			done := startDaemon(t, func(p daemonPorts) daemonLaunch {
				f := fullStartFlags(dir, p)
				if mode == capabilities.ModeStandalone {
					f = standaloneStartFlags(dir, p, "")
				}
				base = "https://" + net.JoinHostPort(testBindHost, strconv.Itoa(p.admin))
				return runStartLaunch(t, f, hookFired(serving))
			})
			t.Cleanup(func() {
				assert.NoError(t, signalUntilReturn(t, done, syscall.SIGTERM))
				resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)
			})

			dataFeatures := func() []feature.Feature {
				recorded, err := featuregate.ReadLedger(dir)
				require.NoError(t, err)
				var data []feature.Feature
				for _, f := range recorded {
					if featuregate.IsDataFeature(f) {
						data = append(data, f)
					}
				}
				return data
			}
			require.Empty(t, dataFeatures(), "the start recorded a data feature before any write")

			client, err := daemonCAClient(dir)
			require.NoError(t, err)
			resp, err := client.Post(base+"/ts/write", "application/json",
				strings.NewReader(`{"metric":"m-first","value":1,"timestamp":1700000000000000000}`))
			require.NoError(t, err)
			body, err := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			require.NoError(t, err)
			require.Less(t, resp.StatusCode, http.StatusMultipleChoices, "POST /ts/write: %s", body)
			assert.Equal(t, []feature.Feature{featuregate.TimeSeriesData}, dataFeatures())
		})
	}
}
