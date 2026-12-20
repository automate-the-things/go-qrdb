// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package powerloss is a test harness that gives a test the state a power
// loss would leave on disk, not the state a SIGKILL leaves.
//
// A process killed with SIGKILL keeps everything it wrote: the bytes are in
// the page cache, and the kernel writes them out later. So a crash test built
// on SIGKILL passes for code that never fsyncs at all. A power loss keeps only
// what was synced, and this package models exactly that, at the fsync
// boundary:
//
//   - A file's content is what it held at its last fsync, or empty when it was
//     never synced. Content is keyed by inode and birth time, so it follows
//     the file through a rename and a reused inode is a new file.
//   - A create, rename, unlink, mkdir or rmdir is durable only once the parent
//     directory is fsynced. A new directory also needs every directory above
//     it synced, because the image is rebuilt from the root down through
//     durable entries only.
//
// That is the DropUnsynced image, the one Restore builds. RestoreImage also
// builds DropUnsyncedKeepRemoves: the same image with every removal
// fsync.RemoveAll issued before the cut applied, synced or not, since a
// kernel may write a directory's metadata at any time. The first alone
// cannot fail code that removes before the record guarding the removal is
// durable; the second does. Each single removal fsync.RemoveAll makes is a
// boundary, so a test can cut between two of them.
//
// A Recorder watches every sync boundary under one root: fsync.Dir,
// fsync.Rename and fsync.File (through fsync.ObserveForTest), every file and
// directory synced through filesys.Default (through filesys.SetDefaultForTest),
// every Pebble store opened with no FS of its own (through
// pebble.SetDefaultVFSForTest), and whatever the test routes through
// Recorder.FS, Recorder.PebbleVFS or Recorder.WALFS. At each boundary it
// updates a durable image kept under imageDir, outside root. Restore replaces
// root with that image.
//
// A test cuts the power in one of two ways:
//
//   - In process: CutAfter(n, fn) freezes the image right after the n-th
//     boundary and calls fn. The code under test runs on (its later syncs no
//     longer count); the test stops and closes it, then calls Restore.
//   - In a child process: the parent runs the test binary with Env(imageDir,
//     n) added to its environment; the child calls FromEnv, which kills the
//     child with SIGKILL right after the n-th boundary. The parent then calls
//     Restore. ImageSyncs tells the parent how many boundaries a run without
//     a cut crossed, so it can cut at every one.
//
// A sync the harness does not see is not trusted: its bytes are dropped like
// any unsynced write. Recorder.Unobserved finds files whose page cache is
// clean although the harness never saw them synced (a raw (*os.File).Sync),
// and Restore logs the ones a child found at its cut, so a missing route is
// reported instead of silently turning into data loss. A raw sync of a
// directory cannot be detected this way: route directory syncs through
// fsync.Dir.
//
// The content of a file is read just after its sync returns, so a write that
// lands between the sync and the read is kept too. Write and Sync on one
// handle are sequential (filesys.File), so this matters only for two handles
// on one file.
//
// The package is for tests only, and Linux only: it reads a file's bytes
// through /proc/self/fd, its identity with statx(2) and its page-cache state
// with cachestat(2).
package powerloss
