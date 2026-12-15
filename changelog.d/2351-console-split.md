Removed:

- **The console front end moved to [qrdb-console](https://github.com/automate-the-things/qrdb-console) (#2351).** `cmd/qrdb/frontend`, `docs/gui` and `docs/desktop-gui` and their CI jobs, Makefile targets and container stages leave this repository; `-tags desktop` and `-tags qrdbd_webui` builds without the console's assets name qrdb-console.
