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

// Package cluster is the go-qrdb every conformance leg runs against: three
// nodes of the cluster-proof container cluster, booted with --sm mvcc, and one
// raft database whose etcd listener is enabled on the wildcard address, so
// each node, in its own network namespace, serves it. Up creates that
// database; the legs read where it is from the environment (FromEnv), with
// the bootstrap admin certificate as their client certificate.
package cluster

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

// The environment a leg reads the cluster from.
const (
	EnvEndpoints = "ETCD_CONFORMANCE_ENDPOINTS"
	EnvCA        = "ETCD_CONFORMANCE_CA"
	EnvCert      = "ETCD_CONFORMANCE_CERT"
	EnvKey       = "ETCD_CONFORMANCE_KEY"
)

// Config is where the etcd listener is and the files a client presents.
type Config struct {
	// Endpoints are the etcd listener's URLs, one per node, in node order.
	Endpoints []string
	// CAFile is the CA the nodes' certificates chain to; CertFile and
	// KeyFile are the admin client certificate and its key.
	CAFile, CertFile, KeyFile string
}

// FromEnv reads the cluster from getenv (os.Getenv).
func FromEnv(getenv func(string) string) (Config, error) {
	c := Config{CAFile: getenv(EnvCA), CertFile: getenv(EnvCert), KeyFile: getenv(EnvKey)}
	if list := getenv(EnvEndpoints); list != "" {
		c.Endpoints = strings.Split(list, ",")
	}
	var missing []string
	for name, v := range map[string]string{EnvCA: c.CAFile, EnvCert: c.CertFile, EnvKey: c.KeyFile} {
		if v == "" {
			missing = append(missing, name)
		}
	}
	if len(c.Endpoints) == 0 {
		missing = append(missing, EnvEndpoints)
	}
	if len(missing) > 0 {
		return Config{}, fmt.Errorf("the cluster is not described: %s unset (make etcd-conformance-up writes them)", strings.Join(missing, ", "))
	}
	for _, e := range c.Endpoints {
		if u, err := url.Parse(e); err != nil || u.Scheme != "https" || u.Host == "" {
			return Config{}, fmt.Errorf("%s: endpoint %q is not an https URL", EnvEndpoints, e)
		}
	}
	return c, nil
}

// Env is c as the environment FromEnv reads, one NAME=value line each.
func (c Config) Env() string {
	return EnvEndpoints + "=" + strings.Join(c.Endpoints, ",") + "\n" +
		EnvCA + "=" + c.CAFile + "\n" + EnvCert + "=" + c.CertFile + "\n" + EnvKey + "=" + c.KeyFile + "\n"
}

// TLS is the client side of the listener's mutual TLS.
func (c Config) TLS() (*tls.Config, error) {
	ca, err := os.ReadFile(c.CAFile)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		return nil, fmt.Errorf("%s holds no PEM certificate", c.CAFile)
	}
	cert, err := tls.LoadX509KeyPair(c.CertFile, c.KeyFile)
	if err != nil {
		return nil, err
	}
	return &tls.Config{RootCAs: pool, Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}, nil
}

// Client is an upstream etcd client of the given endpoints.
func (c Config) Client(endpoints ...string) (*clientv3.Client, error) {
	tc, err := c.TLS()
	if err != nil {
		return nil, err
	}
	return clientv3.New(clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: 5 * time.Second,
		TLS:         tc,
		DialOptions: []grpc.DialOption{grpc.WithTransportCredentials(credentials.NewTLS(tc))},
	})
}

// Options says which cluster Up takes and what it creates on it.
type Options struct {
	// Nodes are the nodes' addresses (host names or IPs), in node order.
	Nodes []string
	// AdminPort is the nodes' admin HTTP port, EtcdPort the port the
	// listener is enabled on.
	AdminPort, EtcdPort int
	// Database is the raft database to create.
	Database string
	// CAFile, CertFile and KeyFile are the bootstrap admin's TLS files.
	CAFile, CertFile, KeyFile string
	// Timeout bounds the create, the enable and the wait for every node.
	Timeout time.Duration
	// serving reports whether endpoint serves etcd's Status and Txn; nil is
	// ready.
	serving func(ctx context.Context, c Config, endpoint string) error
}

// retryEvery is how often Up asks again while the cluster is not ready.
const retryEvery = 500 * time.Millisecond

// Up creates opts.Database as a raft database, enables its etcd listener on
// every address at opts.EtcdPort, and waits until every node answers etcd's
// Status and a Txn through it.
func Up(ctx context.Context, opts Options) (Config, error) {
	if len(opts.Nodes) == 0 || opts.Database == "" || opts.AdminPort <= 0 || opts.EtcdPort <= 0 {
		return Config{}, errors.New("nodes, database, admin port and etcd port are all required")
	}
	c := Config{CAFile: opts.CAFile, CertFile: opts.CertFile, KeyFile: opts.KeyFile}
	for _, n := range opts.Nodes {
		c.Endpoints = append(c.Endpoints, "https://"+net.JoinHostPort(n, strconv.Itoa(opts.EtcdPort)))
	}
	tc, err := c.TLS()
	if err != nil {
		return Config{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, opts.Timeout)
	defer cancel()
	hc := &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{TLSClientConfig: tc}}
	defer hc.CloseIdleConnections()

	// The first boot leaves the cluster healthy, but a raft database claims
	// a cluster-wide shard ID, which activates only once every member has
	// acknowledged the feature: until then the create is refused with 503
	// before any side effect. That, and a node not answering yet, is asked
	// again of the next node; any other answer is the verdict.
	create := map[string]any{"name": opts.Database, "backend": "raft"}
	node, err := retry(ctx, opts, hc, http.MethodPost, "/v1/databases", create, http.StatusCreated)
	if err != nil {
		return Config{}, fmt.Errorf("create database %s: %w", opts.Database, err)
	}
	enable := map[string]any{"enabled": true, "listenAddr": net.JoinHostPort("0.0.0.0", strconv.Itoa(opts.EtcdPort))}
	path := "/v1/databases/" + url.PathEscape(opts.Database) + "/etcd"
	if _, err := retry(ctx, Options{Nodes: []string{node}, AdminPort: opts.AdminPort}, hc, http.MethodPatch, path, enable, http.StatusOK); err != nil {
		return Config{}, fmt.Errorf("enable the etcd listener of %s: %w", opts.Database, err)
	}

	serving := opts.serving
	if serving == nil {
		serving = ready
	}
	for _, e := range c.Endpoints {
		var last error
		for last = serving(ctx, c, e); last != nil; last = serving(ctx, c, e) {
			select {
			case <-ctx.Done():
				return Config{}, fmt.Errorf("etcd listener %s never answered Status and a Txn: %w", e, last)
			case <-time.After(retryEvery):
			}
		}
	}
	return c, nil
}

// retry sends the request to each node in turn until one answers want, and
// returns that node. A transport error or a 5xx answer moves to the next
// node; any other answer ends the retry with its status and body.
func retry(ctx context.Context, opts Options, hc *http.Client, method, path string, body any, want int) (string, error) {
	b, err := json.Marshal(body)
	if err != nil {
		return "", err
	}
	var last error
	for i := 0; ; i++ {
		node := opts.Nodes[i%len(opts.Nodes)]
		u := "https://" + net.JoinHostPort(node, strconv.Itoa(opts.AdminPort)) + path
		req, err := http.NewRequestWithContext(ctx, method, u, bytes.NewReader(b))
		if err != nil {
			return "", err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := hc.Do(req)
		if err == nil {
			got, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
			switch {
			case resp.StatusCode == want:
				return node, nil
			case resp.StatusCode < 500:
				return "", fmt.Errorf("%s %s: status %d: %s", method, u, resp.StatusCode, got)
			}
			err = fmt.Errorf("%s %s: status %d: %s", method, u, resp.StatusCode, got)
		}
		last = err
		select {
		case <-ctx.Done():
			return "", fmt.Errorf("gave up: %w", last)
		case <-time.After(retryEvery):
		}
	}
}

// ready reports whether endpoint answers etcd's Status and carries out a Txn.
// A node answers Status before the cluster has activated the transaction
// format, and refuses every Txn that writes as Unavailable until then. The Txn
// asked here deletes a key that does not exist, so it changes no key and takes
// no revision.
func ready(ctx context.Context, c Config, endpoint string) error {
	if err := status(ctx, c, endpoint); err != nil {
		return err
	}
	cli, err := c.Client(endpoint)
	if err != nil {
		return err
	}
	defer cli.Close()
	tctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_, err = cli.Txn(tctx).Then(clientv3.OpDelete("/etcd-conformance/ready")).Commit()
	return err
}

// status asks endpoint for etcd's Status with the upstream client.
func status(ctx context.Context, c Config, endpoint string) error {
	cli, err := c.Client(endpoint)
	if err != nil {
		return err
	}
	defer cli.Close()
	sctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_, err = cli.Status(sctx, endpoint)
	return err
}
