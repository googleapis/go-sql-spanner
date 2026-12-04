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

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/status"
)

func TestValidateListenTarget(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		network string
		address string
		wantErr bool
	}{
		{name: "unix auto", network: "unix", address: "auto"},
		{name: "unix path", network: "unix", address: "/tmp/test.sock"},
		{name: "unix double dot in segment allowed", network: "unix", address: "/tmp/my..dir/s.sock"},
		{name: "unix abstract", network: "unix", address: "@spannerlib", wantErr: true},
		{name: "unix embedded nul", network: "unix", address: "/tmp/\x00test.sock", wantErr: true},
		{name: "unix parent traversal", network: "unix", address: "/tmp/sub/../s.sock", wantErr: true},
		{name: "unix backslash traversal", network: "unix", address: `foo\..\s.sock`, wantErr: true},
		{name: "tcp ipv4 loopback", network: "tcp", address: "127.0.0.1:0"},
		{name: "tcp max port 65535", network: "tcp", address: "127.0.0.1:65535"},
		{name: "tcp localhost allowed", network: "tcp", address: "localhost:0"},
		{name: "tcp uppercase localhost allowed", network: "tcp", address: "Localhost:0"},
		{name: "tcp trailing dot localhost rejected", network: "tcp", address: "localhost.:0", wantErr: true},
		{name: "tcp arbitrary hostname rejected", network: "tcp", address: "evil.example:0", wantErr: true},
		{name: "tcp shorthand ipv4 127.1 rejected", network: "tcp", address: "127.1:0", wantErr: true},
		{name: "tcp octal ipv4 rejected", network: "tcp", address: "0177.0.0.1:0", wantErr: true},
		{name: "tcp decimal ipv4 rejected", network: "tcp", address: "2130706433:0", wantErr: true},
		{name: "tcp ipv4-mapped leading zero rejected", network: "tcp", address: "[::ffff:0127.0.0.1]:0", wantErr: true},
		{name: "tcp ipv4-compatible rejected", network: "tcp", address: "[::127.0.0.1]:0", wantErr: true},
		{name: "tcp invalid port range", network: "tcp", address: "127.0.0.1:65536", wantErr: true},
		{name: "tcp double zero port", network: "tcp", address: "127.0.0.1:00", wantErr: true},
		{name: "tcp leading zero port", network: "tcp", address: "127.0.0.1:0080", wantErr: true},
		{name: "tcp plus sign port", network: "tcp", address: "127.0.0.1:+80", wantErr: true},
		{name: "tcp negative zero port", network: "tcp", address: "127.0.0.1:-0", wantErr: true},
		{name: "tcp non-numeric port", network: "tcp", address: "127.0.0.1:http", wantErr: true},
		{name: "tcp ipv6 zone rejected", network: "tcp6", address: "[::1%lo0]:0", wantErr: true},
		{name: "tcp4 ipv6 literal mismatch", network: "tcp4", address: "[::1]:0", wantErr: true},
		{name: "tcp6 ipv4 literal mismatch", network: "tcp6", address: "127.0.0.1:0", wantErr: true},
		{name: "tcp non-loopback literal", network: "tcp", address: "192.0.2.1:0", wantErr: true},
		{name: "tcp wildcard", network: "tcp", address: "0.0.0.0:0", wantErr: true},
		{name: "unsupported network", network: "udp", address: "127.0.0.1:0", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateListenTarget(tc.network, tc.address)
			if tc.wantErr && err == nil {
				t.Fatalf("ValidateListenTarget(%q, %q) unexpectedly succeeded", tc.network, tc.address)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("ValidateListenTarget(%q, %q) returned unexpected error: %v", tc.network, tc.address, err)
			}
		})
	}
}

func TestResolveLoopbackTCPAddresses(t *testing.T) {
	t.Parallel()

	localhostResponses := map[string][]net.IP{
		"v4+v6":       {net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
		"v6+v4":       {net.ParseIP("::1"), net.ParseIP("127.0.0.1")},
		"mixed":       {net.ParseIP("127.0.0.1"), net.ParseIP("192.168.1.10")},
		"empty":       {},
		"ipv6only":    {net.ParseIP("::1")},
		"ipv4only":    {net.ParseIP("127.0.0.1")},
		"nonloopback": {net.ParseIP("192.0.2.1")},
	}
	tests := []struct {
		name      string
		network   string
		address   string
		lookup    func(string) ([]net.IP, error)
		wantAddrs []string
		wantErr   bool
	}{
		{
			name:      "localhost tcp v4 then v6",
			network:   "tcp",
			address:   "localhost:0",
			lookup:    func(string) ([]net.IP, error) { return localhostResponses["v4+v6"], nil },
			wantAddrs: []string{"127.0.0.1:0", "[::1]:0"},
		},
		{
			name:      "localhost tcp v6 then v4",
			network:   "tcp",
			address:   "localhost:0",
			lookup:    func(string) ([]net.IP, error) { return localhostResponses["v6+v4"], nil },
			wantAddrs: []string{"[::1]:0", "127.0.0.1:0"},
		},
		{
			name:      "localhost tcp4",
			network:   "tcp4",
			address:   "localhost:8080",
			lookup:    func(string) ([]net.IP, error) { return localhostResponses["v4+v6"], nil },
			wantAddrs: []string{"127.0.0.1:8080"},
		},
		{
			name:      "localhost tcp6",
			network:   "tcp6",
			address:   "Localhost:8080",
			lookup:    func(string) ([]net.IP, error) { return localhostResponses["v4+v6"], nil },
			wantAddrs: []string{"[::1]:8080"},
		},
		{name: "ipv4 loopback ephemeral", network: "tcp", address: "127.0.0.1:0", wantAddrs: []string{"127.0.0.1:0"}},
		{name: "ipv4 alternative loopback", network: "tcp4", address: "127.0.0.2:0", wantAddrs: []string{"127.0.0.2:0"}},
		{name: "ipv4 loopback port", network: "tcp4", address: "127.0.0.1:8080", wantAddrs: []string{"127.0.0.1:8080"}},
		{name: "ipv6 loopback ephemeral", network: "tcp6", address: "[::1]:0", wantAddrs: []string{"[::1]:0"}},
		{name: "ipv4-mapped ipv6 tcp4", network: "tcp4", address: "[::ffff:127.0.0.1]:0", wantAddrs: []string{"127.0.0.1:0"}},
		{name: "ipv4-mapped non-loopback rejected", network: "tcp", address: "[::ffff:192.168.1.1]:0", wantErr: true},
		{name: "ipv4-mapped ipv6 tcp6 mismatch", network: "tcp6", address: "[::ffff:127.0.0.1]:0", wantErr: true},
		{name: "ipv6 zone rejected without resolution", network: "tcp6", address: "[::1%lo0]:0", wantErr: true},
		{name: "shorthand ipv4 127.1 rejected without resolution", network: "tcp", address: "127.1:0", wantErr: true},
		{name: "octal ipv4 rejected without resolution", network: "tcp", address: "0177.0.0.1:0", wantErr: true},
		{name: "decimal ipv4 rejected without resolution", network: "tcp", address: "2130706433:0", wantErr: true},
		{name: "arbitrary hostname rejected without resolution", network: "tcp", address: "evil.example:0", wantErr: true},
		{name: "ipv4 with tcp6 family mismatch", network: "tcp6", address: "127.0.0.1:0", wantErr: true},
		{name: "ipv6 with tcp4 family mismatch", network: "tcp4", address: "[::1]:0", wantErr: true},
		{
			name:    "localhost ipv4only with tcp6 mismatch",
			network: "tcp6",
			address: "localhost:0",
			lookup:  func(string) ([]net.IP, error) { return localhostResponses["ipv4only"], nil },
			wantErr: true,
		},
		{
			name:    "localhost ipv6only with tcp4 mismatch",
			network: "tcp4",
			address: "localhost:0",
			lookup:  func(string) ([]net.IP, error) { return localhostResponses["ipv6only"], nil },
			wantErr: true,
		},
		{
			name:    "localhost mixed loopback and non-loopback",
			network: "tcp",
			address: "localhost:0",
			lookup:  func(string) ([]net.IP, error) { return localhostResponses["mixed"], nil },
			wantErr: true,
		},
		{
			name:    "localhost tcp4 with non-loopback ipv6",
			network: "tcp4",
			address: "localhost:0",
			lookup: func(string) ([]net.IP, error) {
				return []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("2001:db8::1")}, nil
			},
			wantErr: true,
		},
		{
			name:    "localhost empty lookup result",
			network: "tcp",
			address: "localhost:0",
			lookup:  func(string) ([]net.IP, error) { return localhostResponses["empty"], nil },
			wantErr: true,
		},
		{
			name:    "localhost non-loopback lookup result",
			network: "tcp",
			address: "localhost:0",
			lookup:  func(string) ([]net.IP, error) { return localhostResponses["nonloopback"], nil },
			wantErr: true,
		},
		{
			name:    "localhost lookup error",
			network: "tcp",
			address: "localhost:0",
			lookup:  func(string) ([]net.IP, error) { return nil, errors.New("resolver failed") },
			wantErr: true,
		},
		{name: "wildcard ipv4", network: "tcp", address: "0.0.0.0:0", wantErr: true},
		{name: "wildcard ipv6", network: "tcp", address: "[::]:0", wantErr: true},
		{name: "empty host", network: "tcp", address: ":0", wantErr: true},
		{name: "empty host with port", network: "tcp", address: ":50051", wantErr: true},
		{name: "lan ip", network: "tcp", address: "192.168.1.1:8080", wantErr: true},
		{name: "non-loopback ipv6", network: "tcp", address: "[2001:db8::1]:8080", wantErr: true},
		{name: "missing port", network: "tcp", address: "127.0.0.1", wantErr: true},
		{name: "empty port", network: "tcp", address: "localhost:", wantErr: true},
		{name: "empty string", network: "tcp", address: "", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			lookup := tc.lookup
			if lookup == nil {
				lookup = func(host string) ([]net.IP, error) {
					t.Fatalf("unexpected lookupIP(%q) call for literal, zoned, or non-localhost host", host)
					return nil, nil
				}
			}
			got, err := resolveLoopbackTCPAddresses(tc.network, tc.address, lookup)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("resolveLoopbackTCPAddresses(%q, %q) unexpectedly succeeded with %v", tc.network, tc.address, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolveLoopbackTCPAddresses(%q, %q) returned unexpected error: %v", tc.network, tc.address, err)
			}
			if g, w := got, tc.wantAddrs; !reflect.DeepEqual(g, w) {
				t.Errorf("resolved TCP addresses mismatch\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func TestListen_TCPLoopbackOnly(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		network string
		address string
	}{
		{name: "tcp ipv4", network: "tcp", address: "127.0.0.1:0"},
		{name: "tcp4 ipv4", network: "tcp4", address: "127.0.0.1:0"},
		{name: "tcp localhost", network: "tcp", address: "localhost:0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lis, cleanup, err := Listen(tc.network, tc.address)
			if err != nil {
				t.Fatalf("Listen(%s, %s) failed: %v", tc.network, tc.address, err)
			}
			defer func() {
				_ = lis.Close()
				cleanup()
			}()
			tcpAddr, ok := lis.Addr().(*net.TCPAddr)
			if !ok {
				t.Fatalf("listener type mismatch\nGot:  %T\nWant: *net.TCPAddr", lis.Addr())
			}
			if !tcpAddr.IP.IsLoopback() {
				t.Errorf("listener IP is not loopback: %v", tcpAddr.IP)
			}
		})
	}

	occupied, occupiedCleanup, err := Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen(tcp4, 127.0.0.1:0) failed: %v", err)
	}
	defer func() {
		_ = occupied.Close()
		occupiedCleanup()
	}()
	if lis, cleanup, err := Listen("tcp4", occupied.Addr().String()); err == nil {
		_ = lis.Close()
		cleanup()
		t.Errorf("Listen(tcp4, %q) unexpectedly succeeded on already-bound port", occupied.Addr().String())
	}

	for _, invalid := range []string{"0.0.0.0:0", ":0", "[::]:0", "192.0.2.1:0", "127.0.0.1:65536", "127.0.0.1:0080", "127.1:0", "2130706433:0", "evil.example:0"} {
		t.Run("reject-"+invalid, func(t *testing.T) {
			if lis, cleanup, err := Listen("tcp", invalid); err == nil {
				_ = lis.Close()
				cleanup()
				t.Errorf("Listen(tcp, %q) unexpectedly succeeded", invalid)
			}
		})
	}
}

func TestListen_UnsupportedNetwork(t *testing.T) {
	t.Parallel()

	if _, _, err := Listen("udp", "127.0.0.1:0"); err == nil {
		t.Fatal("Listen(udp, ...) unexpectedly succeeded")
	}
}

func TestListen_UnixAutoPrivateDir(t *testing.T) {
	t.Parallel()

	for _, address := range []string{"auto", ""} {
		t.Run("address="+address, func(t *testing.T) {
			lis, cleanup, err := Listen("unix", address)
			if err != nil {
				t.Fatalf("Listen(unix, %q) failed: %v", address, err)
			}
			socketPath := lis.Addr().String()
			dir := filepath.Dir(socketPath)

			if runtime.GOOS != "windows" {
				dirInfo, err := os.Stat(dir)
				if err != nil {
					_ = lis.Close()
					cleanup()
					t.Fatalf("stat socket directory failed: %v", err)
				}
				if g, w := dirInfo.Mode().Perm(), os.FileMode(0o700); g != w {
					t.Errorf("socket directory permissions mismatch\nGot:  %04o\nWant: %04o", g, w)
				}
				sockInfo, err := os.Stat(socketPath)
				if err != nil {
					_ = lis.Close()
					cleanup()
					t.Fatalf("stat socket file failed: %v", err)
				}
				if g, w := sockInfo.Mode().Perm(), os.FileMode(0o600); g != w {
					t.Errorf("socket file permissions mismatch\nGot:  %04o\nWant: %04o", g, w)
				}
			}

			_ = lis.Close()
			cleanup()
			if _, err := os.Stat(dir); !os.IsNotExist(err) {
				t.Errorf("cleanup did not remove temporary socket directory %q (err=%v)", dir, err)
			}
		})
	}
}

func TestListen_UnixExplicitDirectoryValidation_CrossPlatform(t *testing.T) {
	t.Parallel()

	baseDir, err := os.MkdirTemp("", "sl-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(baseDir) })

	if _, _, err := Listen("unix", filepath.Join(baseDir, "does-not-exist", "s.sock")); err == nil {
		t.Error("Listen(unix, ...) unexpectedly succeeded with missing parent directory")
	}

	regularFile := filepath.Join(baseDir, "not-a-dir")
	if err := os.WriteFile(regularFile, []byte("x"), 0o600); err != nil {
		t.Fatalf("failed to write regular file: %v", err)
	}
	if _, _, err := Listen("unix", filepath.Join(regularFile, "s.sock")); err == nil {
		t.Error("Listen(unix, ...) unexpectedly accepted a regular file as parent directory")
	}
}

func TestListen_UnixExplicitDirectoryValidation_POSIX(t *testing.T) {
	t.Parallel()

	if runtime.GOOS == "windows" {
		t.Skip("POSIX directory permission checks do not apply on Windows")
	}

	baseDir, err := os.MkdirTemp("", "sl-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(baseDir) })

	for _, mode := range []os.FileMode{0o755, 0o750, 0o740, 0o720, 0o710, 0o704, 0o702, 0o701} {
		t.Run(fmt.Sprintf("mode_%04o", mode), func(t *testing.T) {
			dir := filepath.Join(baseDir, "m-"+mode.String())
			if err := os.Mkdir(dir, mode); err != nil {
				t.Fatalf("failed to create dir: %v", err)
			}
			if err := os.Chmod(dir, mode); err != nil {
				t.Fatalf("failed to chmod dir: %v", err)
			}
			lis, cleanup, err := Listen("unix", filepath.Join(dir, "s.sock"))
			if err == nil {
				_ = lis.Close()
				cleanup()
				t.Errorf("Listen(unix, ...) %04o parent directory unexpectedly succeeded", mode)
			} else if !strings.Contains(err.Error(), "group or others") {
				t.Errorf("Listen(unix, ...) %04o parent directory error mismatch\nGot:  %v\nWant substring: %q", mode, err, "group or others")
			}
		})
	}

	privateDir := filepath.Join(baseDir, "private")
	if err := os.Mkdir(privateDir, 0o700); err != nil {
		t.Fatalf("failed to create private dir: %v", err)
	}
	if err := os.Chmod(privateDir, 0o700); err != nil {
		t.Fatalf("failed to chmod private dir: %v", err)
	}
	symlinkDir := filepath.Join(baseDir, "link-to-private")
	if err := os.Symlink(privateDir, symlinkDir); err != nil {
		t.Fatalf("failed to create symlink dir: %v", err)
	}
	if _, _, err := Listen("unix", filepath.Join(symlinkDir, "s.sock")); err == nil || !strings.Contains(err.Error(), "must not be a symlink") {
		t.Errorf("Listen(unix, ...) symlink parent directory error mismatch\nGot:  %v\nWant substring: %q", err, "must not be a symlink")
	}

	existingSock := filepath.Join(privateDir, "occupied.sock")
	if err := os.WriteFile(existingSock, []byte("occupied"), 0o600); err != nil {
		t.Fatalf("failed to create occupied file: %v", err)
	}
	if _, _, err := Listen("unix", existingSock); err == nil {
		t.Error("Listen(unix, ...) unexpectedly overwrote an existing path")
	}
	if _, err := os.Stat(existingSock); err != nil {
		t.Errorf("Listen(unix, ...) deleted pre-existing file on bind failure: %v", err)
	}

	symlinkSock := filepath.Join(privateDir, "symlink.sock")
	if err := os.Symlink(existingSock, symlinkSock); err != nil {
		t.Fatalf("failed to create symlink socket target: %v", err)
	}
	if _, _, err := Listen("unix", symlinkSock); err == nil {
		t.Error("Listen(unix, ...) unexpectedly bound over an existing symlink path")
	}

	if os.Geteuid() != 0 {
		if _, _, err := Listen("unix", filepath.Join(string(filepath.Separator), "spannerlib-nonowner.sock")); err == nil {
			t.Error("Listen(unix, ...) unexpectedly accepted a directory not owned by the current user")
		}
	}

	explicitSocket := filepath.Join(privateDir, "s.sock")
	lis, cleanup, err := Listen("unix", explicitSocket)
	if err != nil {
		t.Fatalf("Listen(unix, ...) in 0700 dir failed: %v", err)
	}
	sockInfo, err := os.Stat(explicitSocket)
	if err != nil {
		_ = lis.Close()
		cleanup()
		t.Fatalf("stat explicit socket failed: %v", err)
	}
	if g, w := sockInfo.Mode().Perm(), os.FileMode(0o600); g != w {
		_ = lis.Close()
		cleanup()
		t.Fatalf("explicit socket permissions mismatch\nGot:  %04o\nWant: %04o", g, w)
	}
	_ = lis.Close()
	cleanup()
	if _, err := os.Stat(explicitSocket); !os.IsNotExist(err) {
		t.Errorf("cleanup did not remove explicit socket file %q (err=%v)", explicitSocket, err)
	}
	if _, err := os.Stat(privateDir); err != nil {
		t.Errorf("cleanup unexpectedly removed caller-owned parent dir %q: %v", privateDir, err)
	}
}

func TestListen_RejectsAbstractUnixSocket(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		addr string
	}{
		{name: "abstract socket", addr: "@spannerlib-abstract"},
		{name: "embedded nul byte", addr: "/tmp/\x00embedded"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if lis, cleanup, err := Listen("unix", tc.addr); err == nil {
				_ = lis.Close()
				cleanup()
				t.Errorf("Listen(unix, %q) unexpectedly accepted abstract/NUL unix socket", tc.addr)
			}
		})
	}
}

type noopTestService struct {
	grpc_testing.UnimplementedTestServiceServer
}

var _ grpc_testing.TestServiceServer = (*noopTestService)(nil)

func (s *noopTestService) EmptyCall(_ context.Context, _ *grpc_testing.Empty) (*grpc_testing.Empty, error) {
	return &grpc_testing.Empty{}, nil
}

func TestUnixPeerCreds_SameUID(t *testing.T) {
	t.Parallel()

	if !SupportsPeerCred() {
		t.Skip("Unix peer credential verification is not supported on this platform")
	}

	lis, cleanup, err := Listen("unix", "auto")
	if err != nil {
		t.Fatalf("Listen(unix, auto) failed: %v", err)
	}
	defer cleanup()

	srv := grpc.NewServer(grpc.Creds(NewUnixPeerCreds()))
	grpc_testing.RegisterTestServiceServer(srv, &noopTestService{})
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	conn, err := grpc.NewClient(
		"unix://"+lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient failed: %v", err)
	}
	defer func() { _ = conn.Close() }()

	client := grpc_testing.NewTestServiceClient(conn)
	if _, err := client.EmptyCall(context.Background(), &grpc_testing.Empty{}); err != nil {
		t.Fatalf("EmptyCall over unix peercred failed: %v", err)
	}
}

func TestUnixPeerCreds_RejectsMismatchedUID(t *testing.T) {
	t.Parallel()

	if !SupportsPeerCred() {
		t.Skip("Unix peer credential verification is not supported on this platform")
	}

	lis, cleanup, err := Listen("unix", "auto")
	if err != nil {
		t.Fatalf("Listen(unix, auto) failed: %v", err)
	}
	defer cleanup()

	srv := grpc.NewServer(grpc.Creds(&unixPeerCreds{expectedUID: os.Geteuid() + 1}))
	grpc_testing.RegisterTestServiceServer(srv, &noopTestService{})
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	conn, err := grpc.NewClient(
		"unix://"+lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient failed: %v", err)
	}
	defer func() { _ = conn.Close() }()

	client := grpc_testing.NewTestServiceClient(conn)
	_, err = client.EmptyCall(context.Background(), &grpc_testing.Empty{})
	if err == nil {
		t.Fatal("expected error when peer UID does not match expectedUID")
	}
	if g, w := status.Code(err), codes.Unavailable; g != w {
		t.Errorf("status code mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestUnixPeerCreds_RejectsTCPConn(t *testing.T) {
	t.Parallel()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen failed: %v", err)
	}
	defer func() { _ = lis.Close() }()

	srv := grpc.NewServer(grpc.Creds(NewUnixPeerCreds()))
	grpc_testing.RegisterTestServiceServer(srv, &noopTestService{})
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	conn, err := grpc.NewClient(
		lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient failed: %v", err)
	}
	defer func() { _ = conn.Close() }()

	client := grpc_testing.NewTestServiceClient(conn)
	_, err = client.EmptyCall(context.Background(), &grpc_testing.Empty{})
	if err == nil {
		t.Fatal("expected error when using UnixPeerCreds over TCP")
	}
	if g, w := status.Code(err), codes.Unavailable; g != w {
		t.Errorf("status code mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestUnixPeerCreds_MetadataAndHandshakeErrors(t *testing.T) {
	t.Parallel()

	rawCreds := NewUnixPeerCreds()
	creds, ok := rawCreds.(*unixPeerCreds)
	if !ok || creds == nil {
		t.Fatalf("NewUnixPeerCreds() returned unexpected type %T", rawCreds)
	}
	if g, w := creds.Info().SecurityProtocol, "unix_peercred"; g != w {
		t.Errorf("SecurityProtocol mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if err := creds.OverrideServerName("ignored"); err != nil {
		t.Errorf("OverrideServerName returned unexpected error: %v", err)
	}
	cloned, ok := creds.Clone().(*unixPeerCreds)
	if !ok || cloned == nil {
		t.Fatalf("Clone() returned unexpected value: %T", creds.Clone())
	}
	if g, w := cloned.expectedUID, creds.expectedUID; g != w {
		t.Errorf("cloned expectedUID mismatch\nGot:  %d\nWant: %d", g, w)
	}
	if _, _, err := creds.ClientHandshake(context.Background(), "localhost", nil); err == nil {
		t.Error("ClientHandshake unexpectedly succeeded")
	}
	if _, _, err := (&unixPeerCreds{expectedUID: -1}).ServerHandshake(nil); err == nil {
		t.Error("ServerHandshake unexpectedly succeeded for negative expectedUID")
	}
	overflowUID := uint64(math.MaxUint32) + 1
	if overflowUID <= uint64(math.MaxInt) {
		if _, _, err := (&unixPeerCreds{expectedUID: int(overflowUID)}).ServerHandshake(nil); err == nil {
			t.Error("ServerHandshake unexpectedly succeeded for UID > MaxUint32")
		}
	}
	if _, _, err := creds.ServerHandshake((*net.UnixConn)(nil)); err == nil {
		t.Error("ServerHandshake unexpectedly succeeded for typed nil *net.UnixConn")
	}
	if g, w := (peerCredAuthInfo{}).AuthType(), "unix_peercred"; g != w {
		t.Errorf("AuthType mismatch\nGot:  %v\nWant: %v", g, w)
	}
}
