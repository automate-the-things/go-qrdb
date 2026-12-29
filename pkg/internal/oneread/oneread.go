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

// Package oneread lets a caller that asks a service the same expensive
// question several times within one unit of work pay for one answer.
//
// The caller owns the answer's lifetime: it creates a Memo when the unit of
// work begins, hands it to each call on the context, and drops it when the
// work ends. A service that finds no Memo on its context reads as always, so
// nothing is ever remembered for a caller that did not ask for it.
package oneread

import (
	"context"
	"sync"
)

// Memo holds the answers read during one unit of work. Its zero value is
// ready to use, and it is safe for concurrent use.
//
// One Memo serves one service instance: its keys name a question to that
// service and say nothing about the tenant the service belongs to.
type Memo struct {
	mu      sync.Mutex
	answers map[string]any
}

// contextKey is the context key a Memo travels under.
type contextKey struct{}

// With returns a context whose reads through Do are answered from m.
func With(ctx context.Context, m *Memo) context.Context {
	return context.WithValue(ctx, contextKey{}, m)
}

// Do returns the answer to the question key, from the Memo on ctx when it
// holds one and from read otherwise. A failed read is not kept: the next call
// reads again and reports its own outcome. Without a Memo on ctx every call
// reads.
//
// The answer is shared by every caller that receives it and must not be
// changed.
func Do[T any](ctx context.Context, key string, read func() (T, error)) (T, error) {
	m, ok := ctx.Value(contextKey{}).(*Memo)
	if !ok || m == nil {
		return read()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if kept, ok := m.answers[key].(T); ok {
		return kept, nil
	}
	answer, err := read()
	if err != nil {
		return answer, err
	}
	if m.answers == nil {
		m.answers = make(map[string]any)
	}
	m.answers[key] = answer
	return answer, nil
}
