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

//go:build codec_json && raft && qrdb_ts && qrdb_vector && qrdb_mysql && qrdb_pgsql && qrdb_etcd

package grpc

import (
	"context"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
)

// suffixedTimestamps are Internet Extended Date/Time Format strings: an RFC 3339
// timestamp with the suffix RFC 9557 section 4.1 adds. No qrdb input takes the
// format, and a suffix that was dropped instead of refused would lose a tag the
// writer marked critical with "!", which section 3.3 forbids.
var suffixedTimestamps = []string{
	"2026-01-01T00:00:00Z[Europe/Paris]",
	"2026-01-01T00:00:00+01:00[+01:00]",
	"2026-01-01T00:00:00Z[u-ca=hebrew]",
	"2026-01-01T00:00:00Z[!u-ca=hebrew]",
	"2026-01-01T00:00:00Z[!Europe/Paris][_foo=bar]",
}

func TestAuditQuery_RefusesATimestampSuffix(t *testing.T) {
	srv := &auditServer{auditLogger: &mockAuditLogger{}}
	for field, request := range map[string]func(string) *pb.AuditQueryRequest{
		"from_rfc3339": func(v string) *pb.AuditQueryRequest { return &pb.AuditQueryRequest{FromRfc3339: v} },
		"to_rfc3339":   func(v string) *pb.AuditQueryRequest { return &pb.AuditQueryRequest{ToRfc3339: v} },
	} {
		for _, value := range suffixedTimestamps {
			if _, err := srv.Query(context.Background(), request(value)); status.Code(err) != codes.InvalidArgument {
				t.Errorf("%s %s: %v, want InvalidArgument", field, value, err)
			}
			plain, _, _ := strings.Cut(value, "[")
			if _, err := srv.Query(context.Background(), request(plain)); err != nil {
				t.Errorf("%s %s: %v, want it accepted", field, plain, err)
			}
		}
	}
}
