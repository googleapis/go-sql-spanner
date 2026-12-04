// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build unix

package transport

import (
	"fmt"
	"math"
	"net"
	"os"
	"syscall"
)

// listenAndSecureUnixSocket binds a Unix domain socket and restricts its file mode to 0600
// so only the current OS user can connect, regardless of the process umask.
func listenAndSecureUnixSocket(socketPath string) (net.Listener, error) {
	lis, err := net.Listen("unix", socketPath)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(socketPath, 0o600); err != nil {
		_ = lis.Close()
		_ = os.Remove(socketPath)
		return nil, fmt.Errorf("failed to restrict socket permissions: %w", err)
	}
	return lis, nil
}

// validateExplicitUnixSocketDir ensures a caller-provided socket directory exists, is not a
// symlink, belongs to the current user, and is not accessible by group or other local users.
func validateExplicitUnixSocketDir(dir string) error {
	// Use Lstat so symlinks are detected instead of followed.
	info, err := os.Lstat(dir)
	if err != nil {
		return fmt.Errorf("invalid unix socket directory %q: %w", dir, err)
	}
	return validateUnixSocketDirInfo(dir, info, int64(os.Geteuid()))
}

// validateUnixSocketDirInfo checks directory type, ownership, and 0700-compatible permissions
// separately from Lstat so unit tests can exercise invalid UIDs and permission bits directly.
func validateUnixSocketDirInfo(dir string, info os.FileInfo, expectedUID int64) error {
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("unix socket directory %q must not be a symlink", dir)
	}
	if !info.IsDir() {
		return fmt.Errorf("unix socket parent path %q is not a directory", dir)
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || stat == nil {
		return fmt.Errorf("failed to inspect ownership of unix socket directory %q", dir)
	}
	if expectedUID < 0 || uint64(expectedUID) > math.MaxUint32 || stat.Uid != uint32(expectedUID) {
		return fmt.Errorf("unix socket directory %q is not owned by current user", dir)
	}
	if info.Mode().Perm()&0o077 != 0 {
		return fmt.Errorf("unix socket directory %q must not be accessible by group or others (mode %04o)", dir, info.Mode().Perm())
	}
	return nil
}
