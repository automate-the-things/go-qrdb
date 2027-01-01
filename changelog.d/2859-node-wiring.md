Added:

- **Every node has the hold service (#2859).** A node takes the registry of the kinds and sources its embedder registered, or has an empty one of its own, and offers one service that places and lifts holds, answers whether a target is held and by which sources, and hands out the events. It writes to the node's system store and records to the node's audit trail under the node's audit failure policy. While the node's watchers run, answers come from memory and each applied change raises its event; stopping the node ends both. Nothing in the server registers a name or places a hold yet.
