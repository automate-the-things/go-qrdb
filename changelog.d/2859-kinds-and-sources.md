Added:

- feat(holds): the registry of the hold mechanism (#2859). An embedder's kinds of target and sources are registered by name, each source with its own rule of who may act as it; an unregistered kind or source, a malformed or already registered name, and a caller the source's rule refuses are each refused with a typed error. Nothing places a hold yet.
