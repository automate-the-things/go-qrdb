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

//go:build plugin_reference

// Package python tests the reference plugin that uses no SDK of go-qrdb.
// make test-plugin-reference installs what the plugin needs and runs it.
package python

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/jeremyhahn/go-qrdb/sdk/go/plugin"
)

const service = "/com.example.greeter.v1.GreeterService/"

// start runs the plugin against a new test host and returns the host, the
// plugin's process and what it writes to standard error.
func start(t *testing.T, contract string) (*plugin.TestHost, *exec.Cmd, *bytes.Buffer) {
	t.Helper()
	manifest, err := os.ReadFile("plugin.yaml")
	require.NoError(t, err)
	host, err := plugin.NewTestHost(plugin.TestHostConfig{Manifest: manifest, ContractVersion: contract})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, host.Close()) })

	stderr := new(bytes.Buffer)
	cmd := exec.CommandContext(t.Context(), "python3", "plugin.py")
	cmd.Env = append(os.Environ(), plugin.SocketEnv+"="+host.Socket())
	cmd.Stderr = stderr
	require.NoError(t, cmd.Start())
	return host, cmd, stderr
}

func TestProtocol(t *testing.T) {
	host, cmd, stderr := start(t, plugin.ContractVersion)
	conn := host.Client(plugin.CallInfo{Principal: "alice", TenantID: "t1", RequestID: "r1"})

	err := plugin.ProtocolTest{StepTime: 30 * time.Second, Calls: func(ctx context.Context) error {
		return errors.Join(greet(ctx, conn), greetNobody(ctx, conn), greetEach(ctx, conn), abandon(ctx, conn))
	}}.Run(t.Context(), host)
	require.NoError(t, err)
	require.NoError(t, cmd.Wait())
	require.Empty(t, stderr.String())
}

func TestProtocol_Refused(t *testing.T) {
	host, cmd, stderr := start(t, "2.0.0")

	err := plugin.ProtocolTest{StepTime: 30 * time.Second}.Run(t.Context(), host)
	require.ErrorIs(t, err, plugin.ErrContractVersion)
	var exit *exec.ExitError
	require.ErrorAs(t, cmd.Wait(), &exit)
	require.Contains(t, stderr.String(), "refused: REFUSAL_CONTRACT_VERSION: ")
}

func greet(ctx context.Context, conn grpc.ClientConnInterface) error {
	out := new(wrapperspb.StringValue)
	if err := conn.Invoke(ctx, service+"Greet", wrapperspb.String("Bob"), out); err != nil {
		return err
	}
	return want("Greet", out.GetValue(), "Hello, Bob, from alice")
}

func greetNobody(ctx context.Context, conn grpc.ClientConnInterface) error {
	err := conn.Invoke(ctx, service+"Greet", wrapperspb.String(""), new(wrapperspb.StringValue))
	if status.Code(err) != codes.InvalidArgument {
		return errors.Join(errors.New("Greet with no name is not refused as an invalid argument"), err)
	}
	return want("Greet with no name", status.Convert(err).Message(), "the name is empty")
}

// greetEach sends a name only when the one before it is answered, so the
// plugin has to answer while the caller still sends.
func greetEach(ctx context.Context, conn grpc.ClientConnInterface) error {
	stream, err := openEach(ctx, conn)
	if err != nil {
		return err
	}
	for _, name := range []string{"Bob", "Carol"} {
		out := new(wrapperspb.StringValue)
		if err := errors.Join(stream.SendMsg(wrapperspb.String(name)), stream.RecvMsg(out)); err != nil {
			return err
		}
		if err := want("GreetEach", out.GetValue(), "Hello, "+name+", from alice"); err != nil {
			return err
		}
	}
	if err := stream.CloseSend(); err != nil {
		return err
	}
	if err := stream.RecvMsg(new(wrapperspb.StringValue)); !errors.Is(err, io.EOF) {
		return errors.Join(errors.New("GreetEach did not end with OK"), err)
	}
	return nil
}

// abandon leaves a call open and goes. The stop that follows waits for the
// plugin's calls, so it fails if the plugin holds on to this one.
func abandon(ctx context.Context, conn grpc.ClientConnInterface) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := openEach(ctx, conn)
	if err != nil {
		return err
	}
	return errors.Join(stream.SendMsg(wrapperspb.String("Bob")), stream.RecvMsg(new(wrapperspb.StringValue)))
}

func openEach(ctx context.Context, conn grpc.ClientConnInterface) (grpc.ClientStream, error) {
	return conn.NewStream(ctx, &grpc.StreamDesc{ClientStreams: true, ServerStreams: true}, service+"GreetEach")
}

func want(what, got, expected string) error {
	if got != expected {
		return errors.New(what + ": got " + got + ", want " + expected)
	}
	return nil
}
