Changed:

- **`make build` embeds the web UI in qrdbd (#1790).** The default build now runs `make build-server-webui`: it builds the frontend, stages it into `cmd/qrdbd/webui_dist` and builds qrdbd with the `qrdbd_webui` tag, so the binary serves the web UI. `make build-headless` builds a qrdbd without it; `make build-server`, `go build ./cmd/qrdbd`, `make test` and `make lint` stay headless and need no frontend.
- **The audit page's event sheet follows its event (#1824).** An open sheet names the event by its own fields instead of its place in the list, so a refetch (filter Apply or Clear, Refresh) never shows another event under it; an event that leaves the list closes the sheet.
