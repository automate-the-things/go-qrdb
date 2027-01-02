Fixed:

- **An etcd listener follows a configuration object that is changed and
  submitted again (#3875).** The server keeps its own copy of the settings a
  listener was started with, the advertised client URLs included. An in-process
  caller that changes `ListenAddr` on the same object and submits it again finds
  the listener on the new address.
