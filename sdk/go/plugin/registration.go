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

package plugin

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"sync"

	"google.golang.org/grpc"

	"github.com/jeremyhahn/go-qrdb/sdk/go/plugin/manifest"
)

type hook = func(context.Context) error

// method is one method of a registered service: unary or stream is set.
type method struct {
	impl   any
	unary  *grpc.MethodDesc
	stream *grpc.StreamDesc
}

// registration is the Host a plugin registers with. Its fields below mu are
// written only until close, and read without the lock only after it.
type registration struct {
	client grpc.ClientConnInterface
	log    *slog.Logger
	// late is told of a use after close.
	late func(error)

	mu       sync.Mutex
	closed   bool
	problems []error
	declared map[string]bool // service name -> registered
	methods  map[string]method
	start    []hook
	stop     []hook
	health   []hook
}

func newRegistration(m *manifest.Manifest, client grpc.ClientConnInterface, log *slog.Logger, late func(error)) *registration {
	r := &registration{
		client:   client,
		log:      log,
		late:     late,
		declared: make(map[string]bool, len(m.Services)),
		methods:  make(map[string]method),
	}
	for _, s := range m.Services {
		r.declared[s.Name] = false
	}
	return r
}

func (r *registration) Client() grpc.ClientConnInterface { return r.client }
func (r *registration) Logger() *slog.Logger             { return r.log }

func (r *registration) OnStart(f func(context.Context) error) {
	r.update("OnStart", func() { r.start = append(r.start, f) })
}

func (r *registration) OnStop(f func(context.Context) error) {
	r.update("OnStop", func() { r.stop = append(r.stop, f) })
}

func (r *registration) OnHealth(f func(context.Context) error) {
	r.update("OnHealth", func() { r.health = append(r.health, f) })
}

// RegisterService implements grpc.ServiceRegistrar. That interface returns no
// error, so close reports what is wrong with a service.
func (r *registration) RegisterService(desc *grpc.ServiceDesc, impl any) {
	r.update("RegisterService "+desc.ServiceName, func() {
		if err := r.addService(desc, impl); err != nil {
			r.problems = append(r.problems, err)
		}
	})
}

func (r *registration) addService(desc *grpc.ServiceDesc, impl any) error {
	registered, ok := r.declared[desc.ServiceName]
	switch {
	case !ok:
		return fmt.Errorf("plugin: service %s is not in the manifest", desc.ServiceName)
	case registered:
		return fmt.Errorf("plugin: service %s is registered twice", desc.ServiceName)
	}
	if want := reflect.TypeOf(desc.HandlerType).Elem(); impl == nil || !reflect.TypeOf(impl).Implements(want) {
		return fmt.Errorf("plugin: service %s: %T does not implement %v", desc.ServiceName, impl, want)
	}
	r.declared[desc.ServiceName] = true
	for i := range desc.Methods {
		d := &desc.Methods[i]
		r.methods["/"+desc.ServiceName+"/"+d.MethodName] = method{impl: impl, unary: d}
	}
	for i := range desc.Streams {
		d := &desc.Streams[i]
		r.methods["/"+desc.ServiceName+"/"+d.StreamName] = method{impl: impl, stream: d}
	}
	return nil
}

func (r *registration) update(what string, f func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		r.late(&RefusedError{Reason: ErrRegistrationClosed, Detail: what + " was used after Register returned"})
		return
	}
	f()
}

// close ends registration and reports everything wrong with it.
func (r *registration) close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	var missing []string
	for name, registered := range r.declared {
		if !registered {
			missing = append(missing, name)
		}
	}
	slices.Sort(missing)
	for _, name := range missing {
		r.problems = append(r.problems, fmt.Errorf("plugin: service %s is in the manifest and is not registered", name))
	}
	return errors.Join(r.problems...)
}
