// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package sparsefile

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestCloneInRoot_CopyOnWriteIsolation(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "memory-ranges")
	dst := filepath.Join(dir, "memory-ranges-fork")

	orig := make([]byte, 4<<20)
	copy(orig[:64], []byte("parent-guest-page-header"))
	copy(orig[len(orig)-64:], []byte("parent-guest-page-footer"))
	if err := os.WriteFile(src, orig, 0o600); err != nil {
		t.Fatalf("WriteFile src: %v", err)
	}

	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatalf("OpenRoot: %v", err)
	}
	defer root.Close()

	if _, err := CloneInRoot(root, "memory-ranges", root, "memory-ranges-fork"); err != nil {
		t.Fatalf("CloneInRoot: %v", err)
	}

	info, err := os.Lstat(dst)
	if err != nil {
		t.Fatalf("Lstat dst: %v", err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Errorf("dst mode = %#o, want 0o600", got)
	}

	f, err := os.OpenFile(dst, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("OpenFile dst: %v", err)
	}
	if _, err := f.WriteAt([]byte("child-mutated-page-data!"), 0); err != nil {
		_ = f.Close()
		t.Fatalf("WriteAt dst: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close dst: %v", err)
	}

	gotParent, err := os.ReadFile(src)
	if err != nil {
		t.Fatalf("ReadFile src: %v", err)
	}
	if !bytes.Equal(gotParent, orig) {
		t.Fatal("mutating forked child image corrupted parent snapshot bytes")
	}

	gotChild, err := os.ReadFile(dst)
	if err != nil {
		t.Fatalf("ReadFile dst: %v", err)
	}
	if !bytes.HasPrefix(gotChild, []byte("child-mutated-page-data!")) {
		t.Fatalf("child prefix = %q, want child mutation", gotChild[:32])
	}
}

func TestCloneInRoot_NestedSubdirectoryAndSymlinkRejection(t *testing.T) {
	srcDir := t.TempDir()
	dstDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(srcDir, "fs"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dstDir, "fs"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "fs", "multitar.img"), []byte("tar-bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(srcDir, "fs", "multitar.img"), filepath.Join(srcDir, "link")); err != nil {
		t.Fatal(err)
	}

	srcRoot, err := os.OpenRoot(srcDir)
	if err != nil {
		t.Fatal(err)
	}
	defer srcRoot.Close()
	dstRoot, err := os.OpenRoot(dstDir)
	if err != nil {
		t.Fatal(err)
	}
	defer dstRoot.Close()

	if _, err := CloneInRoot(srcRoot, "fs/multitar.img", dstRoot, "fs/multitar.img"); err != nil {
		t.Fatalf("CloneInRoot nested file: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(dstDir, "fs", "multitar.img"))
	if err != nil || string(got) != "tar-bytes" {
		t.Fatalf("cloned nested file = %q, %v; want tar-bytes", got, err)
	}

	if _, err := CloneInRoot(srcRoot, "link", dstRoot, "out"); err == nil {
		t.Fatal("CloneInRoot accepted a symlink, want error")
	}
	if _, err := CloneInRoot(srcRoot, "../escape", dstRoot, "out"); err == nil {
		t.Fatal("CloneInRoot accepted path escaping srcRoot, want error")
	}
}
