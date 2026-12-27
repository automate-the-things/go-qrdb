Fixed:

- **The MCP tool `qrdb_database_update_etcd` takes the advertised client URLs
  (#3556).** It had no argument for them, so every update removed them. It now
  takes `etcd_advertise_urls`, the name `qrdb_database_create` uses. The update
  still replaces the whole etcd configuration, as over REST: leaving
  `etcd_advertise_urls` out removes the stored URLs, and the tool's description
  now says so.
