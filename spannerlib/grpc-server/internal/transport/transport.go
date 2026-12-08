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

// Package transport manages local-only gRPC listeners and peer verification for the
// spannerlib gRPC sidecar.
//
// To keep the unencrypted sidecar inaccessible from remote hosts and other local users,
// listeners are restricted to either:
//   - Private Unix domain sockets (in an auto-created private temp directory or a validated
//     owner-only non-symlink directory, with 0600 socket permissions on Unix and kernel
//     peer-UID verification on Linux/macOS), or
//   - Loopback-only TCP addresses (127.0.0.1, ::1, or localhost verified via DNS to resolve
//     exclusively to loopback IPs).
package transport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const dnsLookupTimeout = 2 * time.Second

func hasParentDirReference(path string) bool {
	for _, segment := range strings.FieldsFunc(path, func(r rune) bool {
		return r == '/' || r == '\\'
	}) {
		if segment == ".." {
			return true
		}
	}
	return false
}

// ValidateListenTarget performs fast pre-flight checks on network and address before reading stdin
// or opening any listener or temporary directory.
func ValidateListenTarget(network, address string) error {
	switch network {
	case "unix":
		if strings.HasPrefix(address, "@") || strings.ContainsRune(address, '\x00') {
			return fmt.Errorf("abstract unix domain socket addresses are not supported: %q", address)
		}
		if hasParentDirReference(address) {
			return fmt.Errorf("unix domain socket path must not contain '..' segments: %q", address)
		}
		return nil
	case "tcp", "tcp4", "tcp6":
		_, _, _, err := prepareLoopbackTCP(network, address)
		return err
	default:
		return fmt.Errorf("unsupported network type: %s", network)
	}
}

func isLocalhostHostname(host string) bool {
	return strings.EqualFold(host, "localhost")
}

func prepareLoopbackTCP(network, address string) ([]string, string, string, error) {
	host, port, err := parseTCPHostPort(address)
	if err != nil {
		return nil, "", "", err
	}
	ip, hasIP, err := parseLiteralIP(host, address)
	if err != nil {
		return nil, "", "", err
	}
	if hasIP {
		candidates, err := selectLoopbackCandidates(network, host, port, []net.IP{ip})
		if err != nil {
			return nil, "", "", err
		}
		return candidates, host, port, nil
	}
	if !isLocalhostHostname(host) {
		return nil, "", "", fmt.Errorf("TCP listen host %q must be a loopback IP literal or localhost", host)
	}
	return nil, host, port, nil
}

func parseTCPHostPort(address string) (string, string, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return "", "", fmt.Errorf("invalid TCP address %q: %w", address, err)
	}
	// Reject leading-zero ports such as "080" so port parsing stays canonical.
	if port == "" || (len(port) > 1 && port[0] == '0') {
		return "", "", fmt.Errorf("TCP address %q must specify a canonical numeric port in 0..65535", address)
	}
	if _, err := strconv.ParseUint(port, 10, 16); err != nil {
		return "", "", fmt.Errorf("TCP address %q must specify a numeric port in 0..65535", address)
	}
	if host == "" {
		return "", "", errors.New("TCP listen address must specify a loopback host, not wildcard")
	}
	return host, port, nil
}

func parseLiteralIP(host, address string) (net.IP, bool, error) {
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return nil, false, nil
	}
	// Reject IPv6 zone IDs (e.g. %eth0) to avoid interface-scoped listener/URL ambiguity.
	if addr.Zone() != "" {
		return nil, false, fmt.Errorf("TCP listen address %q must not specify a zone ID", address)
	}
	// Unmap IPv4-mapped IPv6 addresses (e.g. ::ffff:127.0.0.1) so loopback checks and
	// tcp4/tcp6 family filtering evaluate the underlying IPv4 address consistently.
	if addr.Is4In6() {
		addr = addr.Unmap()
	}
	return net.IP(addr.AsSlice()), true, nil
}

func selectLoopbackCandidates(network, host, port string, ips []net.IP) ([]string, error) {
	var candidates []string
	// Validate every resolved IP before collecting family matches so a partial non-loopback
	// DNS/hosts entry (e.g. a rogue localhost mapping) cannot slip through.
	for _, ip := range ips {
		if !ip.IsLoopback() {
			return nil, fmt.Errorf("TCP listen host %q resolved to non-loopback address %s", host, ip.String())
		}
		if matchesTCPFamily(network, ip) {
			candidates = append(candidates, net.JoinHostPort(ip.String(), port))
		}
	}
	if len(candidates) == 0 {
		return nil, fmt.Errorf("TCP listen address %q has no loopback IP matching network %s", net.JoinHostPort(host, port), network)
	}
	return candidates, nil
}

// resolveLoopbackTCPAddresses resolves address once and returns literal loopback host:port
// candidates matching network ("tcp", "tcp4", or "tcp6"), rejecting if any non-literal host is
// not localhost or any resolved IP is non-loopback, wildcard, or contains a zone ID.
func resolveLoopbackTCPAddresses(network, address string, lookupIP func(string) ([]net.IP, error)) ([]string, error) {
	candidates, host, port, err := prepareLoopbackTCP(network, address)
	if err != nil {
		return nil, err
	}
	if len(candidates) > 0 {
		return candidates, nil
	}

	ips, err := lookupIP(host)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve TCP listen host %q: %w", host, err)
	}
	if len(ips) == 0 {
		return nil, fmt.Errorf("TCP listen host %q resolved to no addresses", host)
	}
	return selectLoopbackCandidates(network, host, port, ips)
}

func matchesTCPFamily(network string, ip net.IP) bool {
	switch network {
	case "tcp4":
		return ip.To4() != nil
	case "tcp6":
		return ip.To4() == nil && ip.To16() != nil
	default:
		return true
	}
}

func lookupIPWithTimeout(host string) ([]net.IP, error) {
	ctx, cancel := context.WithTimeout(context.Background(), dnsLookupTimeout)
	defer cancel()
	return net.DefaultResolver.LookupIP(ctx, "ip", host)
}

// Listen creates a local-only listener for the given network ("unix", "tcp", "tcp4", or "tcp6")
// and returns the listener along with a cleanup function.
func Listen(network, address string) (net.Listener, func(), error) {
	switch network {
	case "unix":
		return listenUnix(address)
	case "tcp", "tcp4", "tcp6":
		candidates, err := resolveLoopbackTCPAddresses(network, address, lookupIPWithTimeout)
		if err != nil {
			return nil, nil, err
		}
		var lastErr error
		// Try each literal loopback candidate (for example ::1 then 127.0.0.1 for "localhost")
		// in case one address family is unavailable on the host.
		for _, candidate := range candidates {
			lis, listenErr := net.Listen(network, candidate)
			if listenErr != nil {
				lastErr = listenErr
				continue
			}
			// Re-verify the bound socket address in case an OS or network hook redirected it.
			tcpAddr, ok := lis.Addr().(*net.TCPAddr)
			if !ok || tcpAddr == nil || !tcpAddr.IP.IsLoopback() {
				_ = lis.Close()
				lastErr = fmt.Errorf("TCP listener bound to non-loopback address: %v", lis.Addr())
				continue
			}
			return lis, func() {}, nil
		}
		return nil, nil, lastErr
	default:
		return nil, nil, fmt.Errorf("unsupported network type: %s", network)
	}
}

func listenUnix(address string) (net.Listener, func(), error) {
	if err := ValidateListenTarget("unix", address); err != nil {
		return nil, nil, err
	}
	if address == "" || address == "auto" {
		dir, err := os.MkdirTemp("", "spannerlib-*")
		if err != nil {
			return nil, nil, fmt.Errorf("failed to create private socket directory: %w", err)
		}
		socketPath := filepath.Join(dir, "s.sock")
		lis, err := listenAndSecureUnixSocket(socketPath)
		if err != nil {
			_ = os.RemoveAll(dir)
			return nil, nil, err
		}
		return lis, func() { _ = os.RemoveAll(dir) }, nil
	}

	if err := validateExplicitUnixSocketDir(filepath.Dir(address)); err != nil {
		return nil, nil, err
	}
	lis, err := listenAndSecureUnixSocket(address)
	if err != nil {
		return nil, nil, err
	}
	return lis, func() { _ = os.Remove(address) }, nil
}
