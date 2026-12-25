// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package conformance

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// activatePendingPermissions are the verbs the suite calls: creating and
// disabling the target, reading it back, and the activation itself, which is
// authorized as users:enable.
var activatePendingPermissions = []permission.Permission{
	permission.UsersCreate, permission.UsersRead, permission.UsersDisable,
	permission.UsersEnable,
}

// activatePendingRacers is how many callers race to activate one account.
const activatePendingRacers = 8

// TestActivatePending_Matrix drives UserClient.ActivatePending against a real
// node on every harness transport, standalone and raft (ruling 1350): of N
// concurrent activations of one pending account exactly one commits and every
// other caller is refused with a typed *transport.AccountNotPendingError; an
// account disabled first is refused and stays disabled.
func TestActivatePending_Matrix(t *testing.T) {
	for _, c := range coordinationCells() {
		// The objstore identity store cannot hold a user record at all (see
		// coordinationCells), so it has no account to activate.
		if c.backend == database.BackendObjstore {
			continue
		}
		t.Run(c.name(), func(t *testing.T) {
			c.parallel(t)
			client, ctx := c.bootClientGranting(t, activatePendingPermissions)
			users := client.Users()
			t.Run("concurrent-race", func(t *testing.T) { assertActivatePendingRace(t, ctx, users) })
			t.Run("disabled-refused", func(t *testing.T) { assertDisabledNotActivatedPending(t, ctx, users) })
		})
	}
}

// setupRetryInterval is the wait between two attempts of repeatUnavailable.
const setupRetryInterval = 100 * time.Millisecond

// answeredWith reports whether err is the node's own answer carrying
// httpStatus over REST, or code over gRPC and the Unix socket.
func answeredWith(err error, httpStatus int, code codes.Code) bool {
	var reqErr *transport.RequestError
	if errors.As(err, &reqErr) && reqErr.StatusCode == httpStatus {
		return true
	}
	st, ok := grpcStatusOf(err)
	return ok && st.Code() == code
}

// refusedUnavailable reports whether err is the node answering that it cannot
// serve the request now: REST's 503, or gRPC's Unavailable. A sealed node's
// 503 is a typed error of its own and is not one.
func refusedUnavailable(err error) bool {
	return answeredWith(err, http.StatusServiceUnavailable, codes.Unavailable)
}

// repeatUnavailable makes a test's setup write, and makes it again while the
// node refuses it as unavailable -- a stalled disk outlasts the node's own
// deadline on a loaded machine -- until ctx ends. Any other error is the
// result at once. It is for setup only, never for the call under test, and a
// refused write may have been applied, so write must bear being repeated.
func repeatUnavailable[T any](ctx context.Context, write func() (T, error)) (T, error) {
	tick := time.NewTicker(setupRetryInterval)
	defer tick.Stop()
	for {
		v, err := write()
		if err == nil || !refusedUnavailable(err) {
			return v, err
		}
		select {
		case <-ctx.Done():
			return v, fmt.Errorf("unavailable until the setup's time limit: %w", err)
		case <-tick.C:
		}
	}
}

func TestRepeatUnavailable(t *testing.T) {
	rest503 := &transport.RequestError{Method: "CreateUser", StatusCode: http.StatusServiceUnavailable, Err: errors.New("deadline passed")}
	grpcUnavailable := fmt.Errorf("transport: %w", status.Error(codes.Unavailable, "deadline passed"))
	other := &transport.RequestError{Method: "CreateUser", StatusCode: http.StatusConflict, Err: errors.New("exists")}
	sealed := &transport.BarrierSealedError{Message: "sealed"}

	for name, tc := range map[string]struct {
		answers []error
		want    error
	}{
		"REST 503, then served":           {[]error{rest503, rest503, nil}, nil},
		"gRPC Unavailable, then served":   {[]error{grpcUnavailable, nil}, nil},
		"another error is not repeated":   {[]error{other}, other},
		"another error ends the repeats":  {[]error{rest503, other}, other},
		"a sealed node is not waited out": {[]error{sealed}, sealed},
	} {
		t.Run(name, func(t *testing.T) {
			calls := 0
			got, err := repeatUnavailable(boundedCtx(t), func() (int, error) {
				calls++
				return calls, tc.answers[calls-1]
			})
			if !errors.Is(err, tc.want) || calls != len(tc.answers) || got != calls {
				t.Fatalf("repeatUnavailable = %d, %v after %d calls; want %v after %d", got, err, calls, tc.want, len(tc.answers))
			}
		})
	}

	t.Run("the time limit ends the repeats", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(boundedCtx(t), 2*setupRetryInterval)
		defer cancel()
		if _, err := repeatUnavailable(ctx, func() (int, error) { return 0, rest503 }); !errors.Is(err, rest503) {
			t.Fatalf("repeatUnavailable past its limit = %v; want the last refusal", err)
		}
	})
}

// createPendingUser creates a pending account, and creates it again while the
// node refuses it as unavailable. A create refused that way may have been
// applied, and the repeat is then refused because the account exists: the
// account is looked up, and an error of the lookup is the result. A first
// create refused because the account exists is an error like any other.
func createPendingUser(ctx context.Context, users transport.UserClient, name string) (*transport.User, error) {
	repeated := false
	return repeatUnavailable(ctx, func() (*transport.User, error) {
		u, err := users.CreateUser(ctx, &transport.CreateUserRequest{
			Username:             name,
			TenantID:             tenantid.System,
			WithoutEmailLoginKey: true,
			Pending:              true,
		})
		if repeated && answeredWith(err, http.StatusConflict, codes.AlreadyExists) {
			found, lookupErr := users.GetUserByUsername(ctx, tenantid.System, name)
			if lookupErr != nil {
				return nil, fmt.Errorf("look up the account a repeated create found existing (%v): %w", err, lookupErr)
			}
			return found, nil
		}
		repeated = true
		return u, err
	})
}

// createPendingAccount creates the account a subtest starts from, within a
// time limit of its own, so a node that is slow to take it leaves the subtest
// its whole budget.
func createPendingAccount(t *testing.T, cell context.Context, users transport.UserClient, name string) uint64 {
	t.Helper()
	u, err := createPendingUser(subtestCtx(t, cell), users, name)
	if err != nil {
		t.Fatalf("CreateUser(%s, pending): %v", name, err)
	}
	if u.Lifecycle != "pending" {
		t.Fatalf("CreateUser(%s) lifecycle = %q, want pending", name, u.Lifecycle)
	}
	return u.ID
}

// scriptedUsers answers each CreateUser and GetUserByUsername with the next
// error of its script, and with the account when that is nil.
type scriptedUsers struct {
	transport.UserClient
	creates, lookups         []error
	createCalls, lookupCalls int
}

func (s *scriptedUsers) CreateUser(_ context.Context, req *transport.CreateUserRequest) (*transport.User, error) {
	s.createCalls++
	if err := s.creates[s.createCalls-1]; err != nil {
		return nil, err
	}
	return &transport.User{ID: 7, Username: req.Username, Lifecycle: "pending"}, nil
}

func (s *scriptedUsers) GetUserByUsername(_ context.Context, _, name string) (*transport.User, error) {
	s.lookupCalls++
	if err := s.lookups[s.lookupCalls-1]; err != nil {
		return nil, err
	}
	return &transport.User{ID: 7, Username: name, Lifecycle: "pending"}, nil
}

// TestCreatePendingUser_AppliedThenRefused: a create the node applied and
// then answered as unavailable is refused as existing when it is repeated,
// and the account is the result. No other error is hidden.
func TestCreatePendingUser_AppliedThenRefused(t *testing.T) {
	rest := func(code int) error {
		return &transport.RequestError{Method: "CreateUser", StatusCode: code, Err: errors.New(http.StatusText(code))}
	}
	wire := func(code codes.Code) error { return fmt.Errorf("transport: %w", status.Error(code, code.String())) }
	unavailable, exists := rest(http.StatusServiceUnavailable), rest(http.StatusConflict)
	denied := rest(http.StatusForbidden)

	for name, tc := range map[string]struct {
		creates, lookups []error
		want             error
	}{
		"REST: applied, then refused":              {creates: []error{unavailable, exists}, lookups: []error{nil}},
		"gRPC: applied, then refused":              {creates: []error{wire(codes.Unavailable), wire(codes.AlreadyExists)}, lookups: []error{nil}},
		"not applied: the repeat creates it":       {creates: []error{unavailable, nil}},
		"the lookup is refused as unavailable too": {creates: []error{unavailable, exists, exists}, lookups: []error{unavailable, nil}},
		"the lookup's error is the result":         {creates: []error{unavailable, exists}, lookups: []error{denied}, want: denied},
		"another error of the repeat":              {creates: []error{unavailable, denied}, want: denied},
		"existing before the first create":         {creates: []error{exists}, want: exists},
	} {
		t.Run(name, func(t *testing.T) {
			users := &scriptedUsers{creates: tc.creates, lookups: tc.lookups}
			u, err := createPendingUser(boundedCtx(t), users, "p")
			if !errors.Is(err, tc.want) {
				t.Fatalf("createPendingUser = %+v, %v; want error %v", u, err, tc.want)
			}
			if tc.want == nil && (u == nil || u.ID != 7) {
				t.Fatalf("createPendingUser = %+v; want the account", u)
			}
			if users.createCalls != len(tc.creates) || users.lookupCalls != len(tc.lookups) {
				t.Fatalf("%d creates, %d lookups; want %d and %d", users.createCalls, users.lookupCalls, len(tc.creates), len(tc.lookups))
			}
		})
	}
}

func assertActivatePendingRace(t *testing.T, cell context.Context, users transport.UserClient) {
	id := createPendingAccount(t, cell, users, "activate-pending-race")
	ctx := subtestCtx(t, cell)

	var (
		start sync.WaitGroup
		done  sync.WaitGroup
	)
	start.Add(1)
	results := make([]error, activatePendingRacers)
	winners := make([]*transport.User, activatePendingRacers)
	for i := range activatePendingRacers {
		done.Add(1)
		go func() {
			defer done.Done()
			start.Wait()
			winners[i], results[i] = users.ActivatePending(ctx, id)
		}()
	}
	start.Done()
	done.Wait()

	won := -1
	for i, err := range results {
		if err == nil {
			if won >= 0 {
				t.Fatalf("racers %d and %d both activated account %d", won, i, id)
			}
			won = i
			continue
		}
		var notPending *transport.AccountNotPendingError
		if !errors.As(err, &notPending) {
			t.Fatalf("racer %d: err = %T %v, want *transport.AccountNotPendingError", i, err, err)
		}
		if notPending.ID != id || notPending.Lifecycle != "active" || notPending.HasCredential {
			t.Errorf("racer %d: AccountNotPendingError = %#v, want {ID:%d Lifecycle:active}", i, *notPending, id)
		}
	}
	if won < 0 {
		t.Fatalf("no racer activated account %d: %v", id, results)
	}
	if w := winners[won]; w == nil || w.Lifecycle != "active" {
		t.Fatalf("winner %d result = %+v, want active", won, w)
	}
	got, err := users.GetUser(ctx, id)
	if err != nil {
		t.Fatalf("GetUser(%d): %v", id, err)
	}
	if got.Lifecycle != "active" {
		t.Fatalf("GetUser(%d) lifecycle = %q, want active", id, got.Lifecycle)
	}
}

func assertDisabledNotActivatedPending(t *testing.T, cell context.Context, users transport.UserClient) {
	id := createPendingAccount(t, cell, users, "activate-pending-disabled")
	ctx := subtestCtx(t, cell)
	if err := users.DisableUser(ctx, id); err != nil {
		t.Fatalf("DisableUser(%d): %v", id, err)
	}

	u, err := users.ActivatePending(ctx, id)
	var notPending *transport.AccountNotPendingError
	if err == nil || !errors.As(err, &notPending) {
		t.Fatalf("ActivatePending(disabled) = %+v, %v; want *transport.AccountNotPendingError", u, err)
	}
	if notPending.ID != id || notPending.Lifecycle != "disabled" || notPending.HasCredential {
		t.Errorf("AccountNotPendingError = %#v, want {ID:%d Lifecycle:disabled}", notPending, id)
	}

	got, err := users.GetUser(ctx, id)
	if err != nil {
		t.Fatalf("GetUser(%d): %v", id, err)
	}
	if got.Lifecycle != "disabled" {
		t.Fatalf("GetUser(%d) lifecycle = %q, want disabled", id, got.Lifecycle)
	}
}
