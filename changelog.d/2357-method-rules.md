Added:

- feat(ratelimit): a rate-limit rule can name one module method (`Registry.RegisterMethod`, by its full gRPC method name), throttled in a bucket of its own per caller; a call must pass both the method's rule and its permission's. The node refuses to start on a rule naming a method no module serves (`UnknownMethodError`) or a built-in operation (`BuiltinMethodRuleError`, which names the permission to rule on instead).
