Fixed:

- **Stopping the REST or gRPC server right after it started no longer leaves its port bound for a moment (#2955).** A stop that came before the server's accept loop had begun returned while the listener was still open, so a start on the same address straight after could fail with "address already in use"
