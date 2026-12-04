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

//go:build !linux && !darwin

package transport

import (
	"errors"
	"net"
)

// SupportsPeerCred reports whether the current OS supports checking the peer UID
// of incoming Unix domain socket connections.
func SupportsPeerCred() bool {
	return false
}

// getUnixPeerUID is only implemented on Linux and macOS; on other platforms
// connections rely on bearer token authentication (and OS directory/file ACLs).
func getUnixPeerUID(_ *net.UnixConn) (uint32, error) {
	return 0, errors.New("unix peer credential verification is not supported on this platform")
}
