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

package nodeintro

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/clock"
	"github.com/jeremyhahn/go-qrdb/pkg/joinadvertise"
)

const (
	// renewInterval is how often a waiting node introduces itself again: two
	// introductions may fail before the advertisement lapses.
	renewInterval = joinadvertise.DefaultTTL / 3
	// retryFirst and retryMax bound the wait after a round in which no member
	// decided. The first is short: a node often starts beside the members it
	// asks.
	retryFirst = 2 * time.Second
	retryMax   = 30 * time.Second
	// refusedInterval is the wait after a refusal. Every refusal is an audit
	// record, and only an operator can change the ledger.
	refusedInterval = time.Minute
)

// Waiter keeps a node that is not a member yet known to the cluster.
type Waiter struct {
	// Client asks the members.
	Client *Client
	// Self is what the node says of itself.
	Self Introduction
	// Members are the base URLs of the nodes to ask, in order.
	Members []string
	// Added reports whether the node has been added.
	Added func() bool
	// Clock is the time source; nil is the real clock.
	Clock clock.Clock
	// Logger receives what the node waits for; nil is slog.Default.
	Logger *slog.Logger
}

// Run introduces the node, and again for as long as it waits. It returns when
// the node has been added or ctx ends.
func (w *Waiter) Run(ctx context.Context) {
	clk, logger := w.Clock, w.Logger
	if clk == nil {
		clk = clock.Real()
	}
	if logger == nil {
		logger = slog.Default()
	}
	if len(w.Members) == 0 {
		logger.Warn("this node waits to be added and knows no member to introduce itself to")
		return
	}
	retry := retryFirst
	announced := false
	for !w.Added() {
		wait := renewInterval
		member, err := w.introduce(ctx)
		var refused *StatusError
		switch {
		case ctx.Err() != nil:
			return
		case err == nil:
			retry = retryFirst
			if !announced {
				announced = true
				logger.Info("this node has introduced itself and waits until it is added",
					slog.String("member", member), slog.Uint64("replica_id", w.Self.ReplicaID))
			}
		case errors.As(err, &refused) && refused.Status == http.StatusForbidden:
			wait, announced = refusedInterval, false
			logger.Warn("the cluster refuses this node's introduction; it waits and asks again",
				slog.String("member", member), slog.Uint64("replica_id", w.Self.ReplicaID),
				slog.String("error", err.Error()))
		default:
			wait, announced = retry, false
			retry = min(2*retry, retryMax)
			logger.Warn("no member took this node's introduction; it waits and asks again",
				slog.String("member", member), slog.String("error", err.Error()))
		}
		timer := clk.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C():
		}
	}
}

// introduce asks the members in order until one decides, and returns the one
// it asked last. A refusal is a decision: every member reads the same ledger.
func (w *Waiter) introduce(ctx context.Context) (member string, err error) {
	for _, member = range w.Members {
		_, err = w.Client.Introduce(ctx, member, w.Self)
		var refused *StatusError
		if err == nil || (errors.As(err, &refused) && refused.Status == http.StatusForbidden) {
			return member, err
		}
	}
	return member, err
}
