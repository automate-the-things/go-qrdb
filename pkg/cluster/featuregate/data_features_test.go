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

package featuregate

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/feature"
)

// buildDataFeatures returns the data features the tags of this test build
// call for, as the tagged test files list them.
func buildDataFeatures() []feature.Feature {
	return slices.DeleteFunc(slices.Clone(testTaggedFeatures), func(f feature.Feature) bool { return !IsDataFeature(f) })
}

// leanBuild makes this binary one without any data tag until the test ends.
func leanBuild(t *testing.T) {
	t.Helper()
	have := supported
	t.Cleanup(func() { supported = have })
	supported = StartupFeatures()
}

// leanReleaseLedger holds every feature a standalone build without a data
// tag committed to its ledger at start before the data features existed. It
// is written out: a name moved under a tag must fail against it.
var leanReleaseLedger = []feature.Feature{
	"guarded-writes", "cluster-shard-ids", "prefix-compaction", "node-compaction", "cluster-seal",
	"import-staging", "range-delete", "prefix-move", "audit-append", "vector-engine",
	"timeseries-retention", "lease-checkpoint", "per-node-barrier-keys", "verifiable-log",
	"rolling-migration", "tenant-undo", "verifiable-log-keys", "vector-manhattan", "command-caps",
	"lock-create-revision-token", "transaction-reads", "verifiable-log-audit", "pending-user-ttl",
	"verifiable-log-drop", "verifiable-log-sealed", "ordered-unique-check", "index-rescope",
	"index-catalog", "verifiable-log-audit-once", "etcd-txn", "credential-sealed-values",
	"index-key-order", "index-key-order-record", "index-key-order-unique", "index-name-ranges",
	"etcd-txn-read-options", "index-unique-strict",
}

// TestSupported_DataFeaturesFollowBuildTags: a build supports and
// advertises the data feature of each data tag it carries and of no other.
func TestSupported_DataFeaturesFollowBuildTags(t *testing.T) {
	want := buildDataFeatures()
	for f, tag := range dataFeatureTags {
		built := slices.Contains(want, f)
		if got := slices.Contains(Supported(), f); got != built {
			t.Errorf("Supported lists %s = %v, want %v (built with %s: %v)", f, got, built, tag, built)
		}
		if got := slices.Contains(SupportedNames(), string(f)); got != built {
			t.Errorf("SupportedNames advertises %s = %v, want %v", f, got, built)
		}
	}
}

// TestSupported_ExistingNamesInEveryBuild: the features that name a command
// or a format stay in every build, whatever its data tags, and none of them
// is a data feature.
func TestSupported_ExistingNamesInEveryBuild(t *testing.T) {
	for _, f := range []feature.Feature{
		VectorEngine, VectorManhattan, TimeSeriesRetention, VerifiableLog, VerifiableLogKeys,
		VerifiableLogAudit, VerifiableLogAuditOnce, VerifiableLogDrop, VerifiableLogSealed,
		VerifiableLogCosignatures, IndexedWrites,
	} {
		if !slices.Contains(Supported(), f) {
			t.Errorf("this build does not support %s", f)
		}
		if IsDataFeature(f) {
			t.Errorf("%s is a data feature", f)
		}
	}
}

// TestStartupFeatures_LeavesOutDataFeatures: the start-up recording commits
// every supported feature but the data features.
func TestStartupFeatures_LeavesOutDataFeatures(t *testing.T) {
	got := StartupFeatures()
	for _, f := range Supported() {
		if slices.Contains(got, f) == IsDataFeature(f) {
			t.Errorf("StartupFeatures lists %s = %v, a data feature = %v", f, !IsDataFeature(f), IsDataFeature(f))
		}
	}
	if len(got)+len(buildDataFeatures()) != len(Supported()) {
		t.Errorf("StartupFeatures = %v of Supported %v", got, Supported())
	}
}

// TestCheckLedger_UpgradeFromLeanBuild: a directory a previous build without
// the data tags started, whose ledger names the vector, time-series and
// verifiable-log formats, starts on a build without the data tags.
func TestCheckLedger_UpgradeFromLeanBuild(t *testing.T) {
	leanBuild(t)
	dir := t.TempDir()
	if err := RecordCommitted(dir, leanReleaseLedger...); err != nil {
		t.Fatal(err)
	}
	if err := CheckLedger(dir); err != nil {
		t.Fatalf("CheckLedger on a directory of the previous lean build: %v", err)
	}
}

// TestCheckLedger_LeanBuildRefusesDataFeature: a directory that records a
// data feature is refused by a build without its tag, naming the feature and
// the tag, and passes on a build that has it.
func TestCheckLedger_LeanBuildRefusesDataFeature(t *testing.T) {
	for f, tag := range dataFeatureTags {
		t.Run(string(f), func(t *testing.T) {
			leanBuild(t)
			dir := t.TempDir()
			if err := RecordCommitted(dir, append(slices.Clone(leanReleaseLedger), f)...); err != nil {
				t.Fatal(err)
			}
			var refused *UnsupportedFeatureError
			if err := CheckLedger(dir); !errors.As(err, &refused) || refused.Feature != f {
				t.Fatalf("CheckLedger = %v, want *UnsupportedFeatureError naming %s", err, f)
			}
			for _, want := range []string{"activated feature " + string(f), tag} {
				if !strings.Contains(refused.Error(), want) {
					t.Errorf("refusal %q does not name %q", refused.Error(), want)
				}
			}
			supported = append(supported, f)
			if err := CheckLedger(dir); err != nil {
				t.Fatalf("CheckLedger on a build with %s: %v", tag, err)
			}
		})
	}
}

// TestUnsupportedFeatureError_Metadata: a client rebuilds the refusal, with
// its feature, from the metadata.
func TestUnsupportedFeatureError_Metadata(t *testing.T) {
	want := &UnsupportedFeatureError{Feature: TimeSeriesData}
	if got := UnsupportedFeatureFromMetadata(want.Metadata()); *got != *want {
		t.Fatalf("rebuilt %+v, want %+v", got, want)
	}
}
