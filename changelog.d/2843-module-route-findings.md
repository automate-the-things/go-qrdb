Fixed:

- **A wildcard body cannot override a path-bound field inside a wrapper (#2843).** On a module's derived REST route with `body: "*"`, a path variable that binds a field inside a message whose JSON is not an object of its fields (a wrapper such as `google.protobuf.StringValue`, a `Timestamp`, an `Any`) is refused with 400 when the body also gives that message, as a path-bound field named in the body already was; the path no longer silently replaces the body's value.
