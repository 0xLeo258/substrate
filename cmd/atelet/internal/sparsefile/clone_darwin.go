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

//go:build darwin

package sparsefile

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/unix"
)

// cloneNoFollow matches Darwin's CLONE_NOFOLLOW in <sys/clonefile.h>.
const cloneNoFollow = 0x0001

func tryReflinkInRoot(srcRoot *os.Root, src string, _ *os.File, dstRoot *os.Root, dst string, _ os.FileMode) error {
	srcDir, err := srcRoot.Open(filepath.Dir(src))
	if err != nil {
		return err
	}
	defer srcDir.Close()

	dstDir, err := dstRoot.Open(filepath.Dir(dst))
	if err != nil {
		return err
	}
	defer dstDir.Close()

	if err := unix.Clonefileat(int(srcDir.Fd()), filepath.Base(src), int(dstDir.Fd()), filepath.Base(dst), cloneNoFollow); err != nil {
		if errors.Is(err, syscall.ENOTSUP) || errors.Is(err, syscall.EXDEV) || errors.Is(err, syscall.EINVAL) {
			return errReflinkUnsupported
		}
		return err
	}
	return nil
}
