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

//go:build !unix

package transport

import (
	"fmt"
	"net"
	"os"
)

// listenAndSecureUnixSocket binds a Unix domain socket on non-Unix platforms (such as Windows),
// where POSIX file mode bits do not apply and access relies on bearer authentication and OS ACLs.
func listenAndSecureUnixSocket(socketPath string) (net.Listener, error) {
	return net.Listen("unix", socketPath)
}

// validateExplicitUnixSocketDir checks on non-Unix platforms that a caller-provided socket
// directory exists and is a real directory rather than a symlink.
func validateExplicitUnixSocketDir(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		return fmt.Errorf("invalid unix socket directory %q: %w", dir, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("unix socket directory %q must not be a symlink", dir)
	}
	if !info.IsDir() {
		return fmt.Errorf("unix socket parent path %q is not a directory", dir)
	}
	return nil
}
