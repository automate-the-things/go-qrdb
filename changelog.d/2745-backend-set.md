Added:

- **A named set of object backends, not yet reachable from the server or the SDK (#2745).**
  Each backend is a go-objstore provider with its settings and credential
  files, checked and then opened once. A backend that belongs to one tenant is
  refused to every other with a typed error, and the set reports which backends
  answer.
