Added:

- **Go package `pkg/protection` reports how a volume pool is protected
  (#2720).** `Reporter.VolumePool` states whether the pool's volumes are
  encrypted, with which cipher, and what holds their key: the node barrier the
  key derives from, or an injected key provider. A volume provider names its
  cipher through the optional interface `volume.CipherReporter`; without it the
  cipher is reported as unknown. No API, SDK or CLI serves the report yet.
