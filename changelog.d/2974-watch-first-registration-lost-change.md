Fixed:

- **`watch.Hub`: a watch from a start revision no longer loses a change notified while it registers (#2974).** This concerns Go programs that attach a history to a hub (`SetHistory`) and notify it with `NotifyPut` or `NotifyDelete`. When the hub had no other watch, a change committed just after the new watch fixed the end of its replay was neither replayed nor delivered live, and the watch reported no error. The server's own store notifies through `Publish`, which was not affected.
