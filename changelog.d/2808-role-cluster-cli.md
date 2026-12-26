Added:

- **`qrdb roles` sets and shows a role's attributes, display name, description and metadata (#2808).** `roles create` and `roles update` take `--display-name`, `--description`, `--attribute key=value` and `--metadata key=value`. On update a flag that is not given leaves its field alone, and one given as `""` clears it. During a rolling upgrade, set the fields only once every node runs this release: an older node drops them from any role it updates.
