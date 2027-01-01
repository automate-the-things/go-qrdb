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

// Package indexsend is the check the Go SDK's transports run so that a vector
// index request an older server cannot read is refused instead of answered as
// if it had been carried out (docs/rolling-upgrades/engineering.md, clause
// (5)).
//
// A server that predates the ivf_pq index type has no name for its wire value
// and creates the namespace with HNSW, an index type that cannot be changed
// afterwards. The capability report lists every gated feature the server's
// cluster has activated (ActiveFeatures), so a transport that sends the index
// type as a number sends ivf_pq only to a server that lists vector-ivf-pq.
//
// The same server drops the index parameters of a rebuild. It also reports no
// index type in its answer, which is how the SDK tells.
package indexsend

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// feature is the name of the gated cluster feature a create of an ivf_pq
// namespace needs: featuregate.VectorIVFPQ on the server.
const feature = "vector-ivf-pq"

// Require decides, before a CreateNamespace leaves the client, whether its
// index type may be sent. Any type but ivf_pq passes and reads nothing. For
// ivf_pq, Require reads the server's capability report through caps:
//
//   - the report lists the feature: the create is sent;
//   - the report does not list it (an older server, or a cluster that has not
//     activated it), or the read is refused for the caller's permissions (a
//     *transport.RequestError whose StatusCode is deniedStatus, the
//     transport's permission-denied code): nothing is sent and the error is a
//     *transport.CapabilityUnsupportedError;
//   - any other failure of the read: nothing is sent and the error is returned
//     wrapped with what failed.
func Require(ctx context.Context, req *transport.CreateNamespaceRequest, caps func(context.Context) (*transport.CapabilitiesResponse, error), deniedStatus int) error {
	if transport.ParseVectorIndexType(req.IndexType) != transport.IndexIVFPQ {
		return nil
	}
	report, err := caps(ctx)
	if err != nil {
		var reqErr *transport.RequestError
		if errors.As(err, &reqErr) && reqErr.StatusCode == deniedStatus {
			// Both stay in the chain: errors.As finds the capability
			// refusal and the server's *transport.RequestError.
			return fmt.Errorf("%w: %w", &transport.CapabilityUnsupportedError{
				Message: "ivf_pq namespace create not sent: the server refused the capability report that " +
					"confirms cluster feature " + feature + "; a server without it creates an hnsw " +
					"namespace: grant the caller admin:capabilities",
			}, err)
		}
		return fmt.Errorf("CreateNamespace with index type ivf_pq: reading the server's capability report: %w", err)
	}
	if report == nil || !slices.Contains(report.ActiveFeatures, feature) {
		return &transport.CapabilityUnsupportedError{
			Message: "ivf_pq namespace create not sent: cluster feature " + feature +
				" is not active on the server (its capability report does not list it); a server without it " +
				"creates an hnsw namespace: wait for the activation or upgrade the server",
		}
	}
	return nil
}

// RequireRead decides, from the index type a rebuild's answer reports, whether
// the server read the request's index parameters. An answer without an index
// type comes from a server that drops them: the index was rebuilt with the
// parameters the namespace already had, and the error says so.
func RequireRead(req *transport.RebuildIndexRequest, answeredType string) error {
	if len(req.IndexConfig) == 0 || answeredType != "" {
		return nil
	}
	return &transport.CapabilityUnsupportedError{
		Message: "rebuild index parameters not applied: the server does not read them (its answer names no " +
			"index type) and rebuilt the index with the namespace's stored parameters: upgrade the server",
	}
}
