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

package errclass_test

import (
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestClassify_TimeSeriesRefusedBeforeTheProposal: a delete or a retention run
// the service refuses before it proposes anything is the caller's fault on
// every interface, as it is when the state machine refuses it.
func TestClassify_TimeSeriesRefusedBeforeTheProposal(t *testing.T) {
	svc := service.NewTimeSeriesService(nil, 1) // no call reaches the host
	for name, err := range map[string]error{
		"delete of a reversed range": svc.DeleteSeries(t.Context(), &service.DeleteRequest{
			Metric: "m", StartTime: time.Unix(0, 9), EndTime: time.Unix(0, 5),
		}),
		"delete without a metric":    svc.DeleteSeries(t.Context(), &service.DeleteRequest{}),
		"retention without a metric": svc.ApplyRetention(t.Context(), "", time.Unix(0, 5)),
	} {
		if got := errclass.Classify(err); got != errclass.InvalidArgument {
			t.Errorf("%s: %v is classified %v, want %v", name, err, got, errclass.InvalidArgument)
		}
	}
}
