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
	"errors"
	"fmt"
	"os"
)

// errReflinkUnsupported means the OS or filesystem cannot create a copy-on-write
// reflink between src and dst, so CloneInRoot falls back to Copy.
var errReflinkUnsupported = errors.New("reflink clone unsupported")

// CloneInRoot clones src in srcRoot to dst in dstRoot via a copy-on-write
// filesystem reflink when supported, falling back to a hole-preserving Copy.
// Symlinks are rejected and file access stays confined to srcRoot and dstRoot.
// The boolean reports whether a reflink was used.
func CloneInRoot(srcRoot *os.Root, src string, dstRoot *os.Root, dst string) (bool, error) {
	info, err := srcRoot.Lstat(src)
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() {
		return false, fmt.Errorf("%s is not a regular file", src)
	}
	perm := info.Mode().Perm()

	in, err := srcRoot.Open(src)
	if err != nil {
		return false, err
	}
	defer in.Close()

	openedInfo, err := in.Stat()
	if err != nil {
		return false, err
	}
	if !openedInfo.Mode().IsRegular() || !os.SameFile(info, openedInfo) {
		return false, fmt.Errorf("%s changed while opening", src)
	}

	if err := dstRoot.Remove(dst); err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, err
	}

	if err := tryReflinkInRoot(srcRoot, src, in, dstRoot, dst, perm); err == nil {
		return true, nil
	} else if !errors.Is(err, errReflinkUnsupported) {
		return false, err
	}

	out, err := dstRoot.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
	if err != nil {
		return false, err
	}
	_, copyErr := Copy(in, out)
	if err := errors.Join(copyErr, out.Close()); err != nil {
		_ = dstRoot.Remove(dst)
		return false, err
	}
	return false, nil
}
