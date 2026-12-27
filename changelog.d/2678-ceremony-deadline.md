Fixed:

- **A slow host can finish `qrdb init` over REST (#2678).** `POST /v1/ceremony/initialize` was cut off by the listener's 30 s write timeout: the stream was reset and the system barrier's initialization cancelled part-way. The server now gives it 75 s from the request's arrival, on the sealed-window listener too, and answers 503 when that runs out, after which the same request can be sent again. The client's own timeout still applies: raise `qrdb --timeout` on a host that needs longer than its 10 s default.
