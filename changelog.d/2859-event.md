Added:

- **An in-process event for each placing and lifting of a hold (#2859).** Every member raises one event, with the hold's kind, target and source, when it applies the change, whichever member was asked; a request that changes nothing raises none. A slow listener delays neither the write nor another listener, and the changes a snapshot recovery carries are raised too. Nothing listens yet.
