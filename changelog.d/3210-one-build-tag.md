Changed:

- **One build tag, `webui`, puts the web console into `qrdbd` (#3210).** It replaces the two tags that were needed together, and the make variable is now `WITH_WEBUI`. A `webui` build with no bundle staged in `cmd/qrdbd/webui_dist/` does not compile; before, it served a page that said the console was not built. The `desktop` tag alone now embeds the window's front end in `qrdb`, and a `desktop` build with nothing staged in `cmd/qrdb/frontend/dist/` does not compile. `make build` makes the headless build, as before.
