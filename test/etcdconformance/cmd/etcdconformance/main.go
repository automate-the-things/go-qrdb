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

//go:build etcdconformance

// Command etcdconformance is the CI side of the etcd conformance run.
//
//	versions-check  fail unless versions.json pins the newest stable minors
//	matrix          print the run's legs as a GitHub Actions matrix
//	result          assemble result.json from the legs' reports
//	up              create the etcd-enabled database on the booted cluster
//	forward         serve the cluster's etcd listener in plaintext on loopback
//
// It exits 0 on success, 1 when the check or the run did not pass, and 2 on
// any error.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/jeremyhahn/go-qrdb/test/etcdconformance/cluster"
	"github.com/jeremyhahn/go-qrdb/test/etcdconformance/forward"
	"github.com/jeremyhahn/go-qrdb/test/etcdconformance/result"
	"github.com/jeremyhahn/go-qrdb/test/etcdconformance/versions"
)

// Exit codes.
const (
	exitOK        = 0
	exitNotPassed = 1
	exitError     = 2
)

const (
	usage        = "usage: etcdconformance versions-check|matrix|result|up|forward [flags]"
	proxyTimeout = time.Minute
	// maxListBytes bounds the proxy's version list.
	maxListBytes = 4 << 20
)

// errNotPassed marks a check that ran and did not pass.
var errNotPassed = errors.New("not passed")

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	commands := map[string]func([]string, io.Writer, io.Writer) error{
		"versions-check": versionsCheck,
		"matrix":         matrix,
		"result":         buildResult,
		"up":             up,
		"forward":        forwardPlaintext,
	}
	if len(args) == 0 || commands[args[0]] == nil {
		_, _ = fmt.Fprintln(stderr, usage)
		return exitError
	}
	err := commands[args[0]](args[1:], stdout, stderr)
	if err == nil {
		return exitOK
	}
	_, _ = fmt.Fprintf(stderr, "etcdconformance %s: %v\n", args[0], err)
	if errors.Is(err, errNotPassed) {
		return exitNotPassed
	}
	return exitError
}

// newFlags returns a command's flag set with the -versions flag they share.
func newFlags(name string, stderr io.Writer) (*flag.FlagSet, *string) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	return fs, fs.String("versions", "versions.json", "the versions file")
}

func parse(fs *flag.FlagSet, args []string) error {
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	return nil
}

func versionsCheck(args []string, stdout, stderr io.Writer) error {
	fs, path := newFlags("versions-check", stderr)
	proxy := fs.String("proxy", "https://proxy.golang.org", "the Go module proxy to ask")
	if err := parse(fs, args); err != nil {
		return err
	}
	f, err := versions.Load(*path)
	if err != nil {
		return err
	}
	published, err := apiserverVersions(*proxy)
	if err != nil {
		return err
	}
	if err := f.Check(published); err != nil {
		return fmt.Errorf("%w: %w", errNotPassed, err)
	}
	_, err = fmt.Fprintf(stdout, "%s pins the newest stable minors: %s\n", *path, strings.Join(f.Names(), ", "))
	return err
}

// apiserverVersions asks a Go module proxy for the versions of k8s.io/apiserver.
func apiserverVersions(proxy string) ([]string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), proxyTimeout)
	defer cancel()
	url := strings.TrimSuffix(proxy, "/") + "/k8s.io/apiserver/@v/list"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET %s: %s", url, resp.Status)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxListBytes+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxListBytes {
		return nil, fmt.Errorf("GET %s: the list is over %d bytes", url, maxListBytes)
	}
	return strings.Fields(string(body)), nil
}

func matrix(args []string, stdout, stderr io.Writer) error {
	fs, path := newFlags("matrix", stderr)
	list := fs.String("suites", "", "the suites to run, comma-separated")
	if err := parse(fs, args); err != nil {
		return err
	}
	suites, err := result.ParseSuites(*list)
	if err != nil {
		return err
	}
	f, err := versions.Load(*path)
	if err != nil {
		return err
	}
	return json.NewEncoder(stdout).Encode(map[string][]string{"minor": f.Names(), "suite": suites})
}

func buildResult(args []string, stdout, stderr io.Writer) error {
	fs, path := newFlags("result", stderr)
	list := fs.String("suites", "", "the suites the run expects, comma-separated")
	legsDir := fs.String("legs", "", "the directory of the legs' reports, one <name>.json each")
	commit := fs.String("commit", "", "the go-qrdb commit under test")
	digest := fs.String("image-digest", "", "the digest of the image under test")
	out := fs.String("out", "result.json", "the result file to write")
	if err := parse(fs, args); err != nil {
		return err
	}
	suites, err := result.ParseSuites(*list)
	if err != nil {
		return err
	}
	f, err := versions.Load(*path)
	if err != nil {
		return err
	}
	legs, err := readLegs(*legsDir)
	if err != nil {
		return err
	}
	r, err := result.Build(*commit, *digest, f, suites, legs)
	if err != nil {
		return err
	}
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(*out, append(data, '\n'), 0o600); err != nil {
		return err
	}
	if _, err := io.WriteString(stdout, r.Markdown()); err != nil {
		return err
	}
	if !r.Passed {
		return fmt.Errorf("%w: a leg failed or is missing", errNotPassed)
	}
	return nil
}

// readLegs reads every report in dir. A run whose legs all died leaves an
// empty directory, which is a result with every leg missing, not an error.
func readLegs(dir string) ([]result.Leg, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("the legs' reports: %w", err)
	}
	var legs []result.Leg
	for _, e := range entries {
		if filepath.Ext(e.Name()) != ".json" {
			continue
		}
		path := filepath.Join(dir, e.Name())
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		var leg result.Leg
		if err := json.Unmarshal(data, &leg); err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		legs = append(legs, leg)
	}
	return legs, nil
}

// up creates the run's etcd-enabled database on the cluster the cluster
// proof booted, waits for every node's listener and writes the environment
// the legs read (cluster.FromEnv) to -env.
func up(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("up", flag.ContinueOnError)
	fs.SetOutput(stderr)
	nodes := fs.String("nodes", "", "the nodes' addresses, comma-separated, in node order")
	opts := cluster.Options{}
	fs.IntVar(&opts.AdminPort, "admin-port", 63002, "the nodes' admin HTTP port")
	fs.IntVar(&opts.EtcdPort, "port", 2379, "the port the etcd listener is enabled on")
	fs.StringVar(&opts.Database, "database", "etcd-conformance", "the raft database to create")
	fs.StringVar(&opts.CAFile, "ca", "", "the CA the nodes' certificates chain to")
	fs.StringVar(&opts.CertFile, "cert", "", "the bootstrap admin certificate")
	fs.StringVar(&opts.KeyFile, "key", "", "the bootstrap admin certificate's key")
	fs.DurationVar(&opts.Timeout, "timeout", 5*time.Minute, "how long the create and the wait for every node may take")
	env := fs.String("env", "", "the file the legs' environment is written to")
	if err := parse(fs, args); err != nil {
		return err
	}
	if *nodes == "" || *env == "" || opts.CAFile == "" || opts.CertFile == "" || opts.KeyFile == "" {
		return errors.New("-nodes, -env, -ca, -cert and -key are all required")
	}
	opts.Nodes = strings.Split(*nodes, ",")
	c, err := cluster.Up(context.Background(), opts)
	if err != nil {
		return err
	}
	if err := os.WriteFile(*env, []byte(c.Env()), 0o600); err != nil {
		return err
	}
	_, err = fmt.Fprintf(stdout, "etcd listener of %s serving on %s\n", opts.Database, strings.Join(c.Endpoints, ", "))
	return err
}

// forwardPlaintext serves the cluster the environment names (cluster.FromEnv)
// in plaintext on a loopback address, prints that address as an etcd endpoint,
// and ends on an interrupt or a termination signal.
func forwardPlaintext(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("forward", flag.ContinueOnError)
	fs.SetOutput(stderr)
	listen := fs.String("listen", "127.0.0.1:0", "the loopback host:port to serve on; port 0 picks a free one")
	if err := parse(fs, args); err != nil {
		return err
	}
	c, err := cluster.FromEnv(os.Getenv)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	f, err := forward.Start(ctx, *listen, c, log.New(stderr, "etcdconformance forward: ", 0).Printf)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(stdout, "http://%s\n", f.Addr()); err != nil {
		return errors.Join(err, f.Close())
	}
	<-ctx.Done()
	return f.Close()
}
