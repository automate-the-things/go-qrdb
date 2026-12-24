Added:

- **A program that runs a node calls its modules in process (#2766).** `Node.ModuleConn()` of the Go SDK is a `grpc.ClientConnInterface` over the services the node's modules register, so a module's generated gRPC client works on it with no network connection and no extra module code. A call passes the same admission check as on a listener and is refused with the same gRPC status. A method that needs the Security Officer is refused in process when `auth.so_dual_factor` is on.
