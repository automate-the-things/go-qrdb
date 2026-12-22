package server

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// updatingVectorServicer records the namespace UpdateNamespace receives
// and echoes it back, or fails with err.
type updatingVectorServicer struct {
	service.VectorServicer
	got []string
	err error
}

func (s *updatingVectorServicer) UpdateNamespace(_ context.Context, req *service.UpdateNamespaceRequest) (*service.UpdateNamespaceResponse, error) {
	s.got = append(s.got, req.Namespace)
	if s.err != nil {
		return nil, s.err
	}
	return &service.UpdateNamespaceResponse{Namespace: req.Namespace}, nil
}

func TestNamespacedVectorService_UpdateNamespacePrefixesAndStrips(t *testing.T) {
	inner := &updatingVectorServicer{}
	locker := &recordingVectorLocker{}
	view := &namespacedVectorService{inner: inner, prefix: "acme/orders/", locker: locker}

	resp, err := view.UpdateNamespace(context.Background(), &service.UpdateNamespaceRequest{Namespace: "default"})
	require.NoError(t, err)
	assert.Equal(t, "default", resp.Namespace, "the caller sees its own namespace name")
	assert.Equal(t, []string{"acme/orders/default"}, inner.got, "the inner service sees the prefixed name")
	assert.Equal(t, []string{"write-lock:acme/orders/", "write-unlock:acme/orders/"}, locker.events)
}

func TestNamespacedVectorService_UpdateNamespaceReturnsTheInnerError(t *testing.T) {
	boom := errors.New("update failed")
	inner := &updatingVectorServicer{err: boom}
	view := &namespacedVectorService{inner: inner, prefix: "acme/orders/"}

	resp, err := view.UpdateNamespace(context.Background(), &service.UpdateNamespaceRequest{Namespace: "default"})
	require.ErrorIs(t, err, boom)
	assert.Nil(t, resp)
}

func TestNamespacedVectorService_UpdateNamespaceRefusedWhileDropping(t *testing.T) {
	refusal := errors.New("dropping")
	inner := &updatingVectorServicer{}
	view := &namespacedVectorService{
		dropFence: dropFence{check: func() error { return refusal }},
		inner:     inner,
		prefix:    "acme/orders/",
	}

	resp, err := view.UpdateNamespace(context.Background(), &service.UpdateNamespaceRequest{Namespace: "default"})
	require.ErrorIs(t, err, refusal)
	assert.Nil(t, resp)
	assert.Empty(t, inner.got, "a refused update never reaches the inner service")
}
