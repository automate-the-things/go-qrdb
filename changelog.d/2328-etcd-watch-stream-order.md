Fixed:

- An etcd watch stream keeps each watch's responses in order (#2328). A revision split into fragments is no longer interleaved with another watch's responses, nothing of a watch follows its `Canceled`, a reused watch ID's `Created` always follows the old watch's `Canceled`, and a watch whose send fails is closed instead of left registered. A failed replay no longer delivers the events it had staged, and a fragment sequence stops at its first dropped part.
- Watches over transports other than etcd again get one response per event; only etcd watches group a revision's events into one response (#2328).
- An etcd listener given the Watch service without the MVCC KV service now refuses to start instead of answering with revision 0 in every header (#2328).
