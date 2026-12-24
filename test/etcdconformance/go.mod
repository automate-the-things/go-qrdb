// Module github.com/jeremyhahn/go-qrdb/test/etcdconformance is the harness of
// the etcd listener's Kubernetes conformance run
// (docs/etcd-kubernetes-conformance/). It is a module of its own so that what
// only that run needs never enters the module graph of the database. Every file
// is behind the etcdconformance build tag; `make test-etcdconformance` runs its
// unit tests.
module github.com/jeremyhahn/go-qrdb/test/etcdconformance

go 1.27.5

require (
	go.etcd.io/etcd/client/v3 v3.7.4
	golang.org/x/mod v0.43.0
	google.golang.org/grpc v1.85.0
)

require (
	github.com/coreos/go-semver v0.3.1 // indirect
	github.com/coreos/go-systemd/v22 v22.7.0 // indirect
	github.com/golang/protobuf v1.5.4 // indirect
	github.com/grpc-ecosystem/grpc-gateway/v2 v2.29.0 // indirect
	go.etcd.io/etcd/api/v3 v3.7.4 // indirect
	go.etcd.io/etcd/client/pkg/v3 v3.7.4 // indirect
	go.uber.org/multierr v1.11.0 // indirect
	go.uber.org/zap v1.27.1 // indirect
	golang.org/x/net v0.64.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/text v0.44.0 // indirect
	google.golang.org/genproto/googleapis/api v0.0.0-20261110000943-09e21b237f2c // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20261110000943-09e21b237f2c // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)
