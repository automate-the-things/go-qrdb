// Module github.com/jeremyhahn/go-qrdb/test/etcdconformance is the harness of
// the etcd listener's Kubernetes conformance run
// (docs/etcd-kubernetes-conformance/). It is a module of its own so that what
// only that run needs never enters the module graph of the database. Every file
// is behind the etcdconformance build tag; `make test-etcdconformance` runs its
// unit tests.
module github.com/jeremyhahn/go-qrdb/test/etcdconformance

go 1.27.5

require golang.org/x/mod v0.43.0
