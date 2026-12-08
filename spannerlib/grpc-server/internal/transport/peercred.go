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

package transport

// Unix domain socket peer-credential authentication for the spannerlib gRPC sidecar.
//
// Because the host application launches the sidecar as a child process, both processes
// normally run under the same OS user account. When listening on a Unix domain socket on
// Linux or macOS, NewUnixPeerCreds configures gRPC server transport credentials that ask the
// OS kernel for the connecting client's effective user ID (UID) during the handshake and
// reject any peer running under a different UID.
//
// This guarantees that only processes running as the same OS user as the sidecar can
// connect over the Unix socket, defending against other local users alongside directory/socket
// permissions and the per-session bearer token sent over stdin. Platforms without kernel
// peer-credential support (such as Windows) rely on the bearer token and OS ACLs instead.

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"os"

	"google.golang.org/grpc/credentials"
)

// peerCredAuthInfo implements credentials.AuthInfo to record the kernel-verified peer UID
// on accepted Unix domain socket connections.
type peerCredAuthInfo struct {
	credentials.CommonAuthInfo
	uid uint32
}

var _ credentials.AuthInfo = peerCredAuthInfo{}

// AuthType implements credentials.AuthInfo.
func (p peerCredAuthInfo) AuthType() string {
	return "unix_peercred"
}

// unixPeerCreds implements credentials.TransportCredentials on the gRPC server side to
// require connecting Unix socket peers to match expectedUID.
// Although this struct is unexported, its interface methods must be exported to satisfy
// google.golang.org/grpc/credentials.TransportCredentials.
type unixPeerCreds struct {
	expectedUID int
}

var _ credentials.TransportCredentials = (*unixPeerCreds)(nil)

// NewUnixPeerCreds returns server-side gRPC TransportCredentials that require
// connecting Unix domain socket clients to have the same effective OS user ID as
// the current process.
func NewUnixPeerCreds() credentials.TransportCredentials {
	return &unixPeerCreds{expectedUID: os.Geteuid()}
}

// ClientHandshake implements credentials.TransportCredentials.
// These credentials are only intended to be passed to grpc.Creds on the server,
// so any attempt to use them on a client dial fails explicitly.
func (c *unixPeerCreds) ClientHandshake(_ context.Context, _ string, _ net.Conn) (net.Conn, credentials.AuthInfo, error) {
	return nil, nil, errors.New("unix peer credential verification is only supported on the server")
}

// ServerHandshake implements credentials.TransportCredentials by reading the OS
// peer UID from each incoming Unix domain socket connection and rejecting peers
// running under a different UID.
func (c *unixPeerCreds) ServerHandshake(rawConn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	if c.expectedUID < 0 || c.expectedUID > math.MaxUint32 {
		return nil, nil, errors.New("peer credential verification is unavailable for out-of-range UID")
	}
	unixConn, ok := rawConn.(*net.UnixConn)
	if !ok || unixConn == nil {
		return nil, nil, errors.New("peer credential verification requires a Unix domain socket connection")
	}
	uid, err := getUnixPeerUID(unixConn)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to verify peer credentials: %w", err)
	}
	if uid != uint32(c.expectedUID) {
		return nil, nil, fmt.Errorf("unauthorized peer UID %d (expected %d)", uid, c.expectedUID)
	}
	return rawConn, peerCredAuthInfo{
		CommonAuthInfo: credentials.CommonAuthInfo{SecurityLevel: credentials.PrivacyAndIntegrity},
		uid:            uid,
	}, nil
}

// Info implements credentials.TransportCredentials.
func (c *unixPeerCreds) Info() credentials.ProtocolInfo {
	return credentials.ProtocolInfo{
		SecurityProtocol: "unix_peercred",
	}
}

// Clone implements credentials.TransportCredentials.
func (c *unixPeerCreds) Clone() credentials.TransportCredentials {
	return &unixPeerCreds{expectedUID: c.expectedUID}
}

// OverrideServerName implements credentials.TransportCredentials.
// It is a no-op because authentication uses the kernel peer UID rather than a TLS hostname.
func (c *unixPeerCreds) OverrideServerName(_ string) error {
	return nil
}
