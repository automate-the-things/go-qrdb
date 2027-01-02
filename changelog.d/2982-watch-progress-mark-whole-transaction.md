Fixed:

- **A watch's progress mark never arrives inside a transaction (#2982).** A native watch (not the etcd endpoints) opened with a start revision and `progress_notify` could receive a progress mark for a transaction of which it had only some of the changes. A client that resumed after that mark lost the rest. The change shipper stores the mark as its position, so a replica whose stream ended at that point missed the change without an error. The mark now follows every matching change at or below its revision.
