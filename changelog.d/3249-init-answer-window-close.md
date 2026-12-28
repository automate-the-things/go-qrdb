Fixed:

- **A finished `qrdb init` always answers (#3249).** The init unseals the node,
  and the sealed-window listener that carries its answer then stops. Over
  native QUIC the listener closed the connection 2 s after it had written the
  answer, read or not, so a client slower than that lost the admin credential
  with "server shutting down" and no second init could return it; a stopping
  listener now waits its whole 5 s grace period for the client to acknowledge.
  Over HTTP/3 the REST listener cut off the requests it was still answering; it
  now finishes them within the same 5 s it gives HTTP/2. Both hold for every
  request a stopping node has accepted, not only an init.
