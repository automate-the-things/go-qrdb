Fixed:

- **The embedded web UI never answers an API path with its page (#2329).** qrdbd built with `qrdbd_webui` reserves every root the console sends API requests to (`/tenants`, `/audit`, `/barrier`, `/ceremony`, `/authfactor`, `/databases`, `/seal`, `/collection`, `/cluster`, `/rebalance` and `/backup` among them): an unmatched request under one answers 404, never `index.html`. A daemon started with authentication on serves the web UI's page and assets without a client credential.
