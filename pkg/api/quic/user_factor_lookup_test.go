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

package quic

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// failingFactorService fails every List, standing in for an unreachable
// factor store; its other methods are never reached by a user projection.
type failingFactorService struct {
	service.UserAuthFactorServicer
}

func (failingFactorService) List(context.Context, uint64) ([]*auth.AuthFactor, error) {
	return nil, errors.New("factor store down")
}

// TestUserProjection_FactorLookupFailureIsUnavailable asserts a factor-store
// failure while projecting a user fails the frame with StatusUnavailable
// instead of reporting the account as having no second factor.
func TestUserProjection_FactorLookupFailureIsUnavailable(t *testing.T) {
	u := &user.User{ID: 1, Username: "alice"}
	s := &Server{
		userSvc: &mockUserService{
			getUserFn: func(context.Context, uint64) (*user.User, error) { return u, nil },
			listUsersFn: func(context.Context, *user.ListUsersRequest) (*user.ListUsersResponse, error) {
				return &user.ListUsersResponse{Users: []*user.User{u}}, nil
			},
		},
		userAuthFactorSvc: failingFactorService{},
	}

	tests := []struct {
		name string
		call func() error
	}{
		{name: "get", call: func() error {
			_, err := s.handleGetUser(context.Background(), []byte(`{"id":1}`))
			return err
		}},
		{name: "list", call: func() error {
			_, err := s.handleListUsers(context.Background(), []byte(`{}`))
			return err
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.call()
			var fl *user.FactorLookupError
			if !errors.As(err, &fl) {
				t.Fatalf("err = %v, want *user.FactorLookupError", err)
			}
			if code, _ := mapServiceError(err); code != wire.StatusUnavailable {
				t.Errorf("mapServiceError() = %v, want StatusUnavailable", code)
			}
		})
	}
}
