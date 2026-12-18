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

package spannerdriver

import (
	"net"
	"net/url"
	"os"
	"strings"

	"cloud.google.com/go/spanner"
	"google.golang.org/api/option"
	"google.golang.org/api/option/internaloption"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/status"
)

const defaultUniverseDomain = "googleapis.com"

// validateAuthenticatedEndpoint ensures that Google credentials (ambient Application
// Default Credentials or explicit credential properties) are only sent to endpoints
// whose TLS server identity belongs to the configured Google universe domain.
func validateAuthenticatedEndpoint(host, authority string) error {
	if host == "" && authority == "" {
		return nil
	}
	universeDomain := trustedUniverseDomain()
	if authority != "" {
		authorityHost, ok := parseHostPort(authority)
		if !ok || !isTrustedGoogleDomain(authorityHost, universeDomain) {
			return spanner.ToSpannerError(status.Errorf(
				codes.InvalidArgument,
				"cannot send credentials with untrusted authority %q; authority must match %q or a subdomain, or configure a custom endpoint programmatically via Configurator",
				authority,
				universeDomain,
			))
		}
		// When authority is a trusted Google domain (such as Private Service Connect),
		// TLS verifies the server certificate against authority before sending credentials.
		// Still ensure host, if set, parses as a plain host[:port] or allowed gRPC target.
		if host != "" {
			if _, ok := parseEndpointHost(host); !ok {
				return spanner.ToSpannerError(status.Errorf(
					codes.InvalidArgument,
					"invalid endpoint %q for authenticated connection",
					host,
				))
			}
		}
		return nil
	}
	endpointHost, ok := parseEndpointHost(host)
	if !ok || !isTrustedGoogleDomain(endpointHost, universeDomain) {
		return spanner.ToSpannerError(status.Errorf(
			codes.InvalidArgument,
			"cannot send credentials to custom endpoint %q; endpoint must match %q or a subdomain (set usePlainText=true or autoConfigEmulator=true for the emulator, type=OMNI for Spanner Omni, or configure a custom endpoint via Configurator)",
			host,
			universeDomain,
		))
	}
	return nil
}

func normalizeDomainName(raw string) (string, bool) {
	lower := strings.ToLower(strings.TrimSpace(raw))
	if lower == "" || strings.Contains(lower, "..") {
		return "", false
	}
	normalized := strings.TrimSuffix(lower, ".")
	if normalized == "" || strings.HasPrefix(normalized, ".") || net.ParseIP(normalized) != nil {
		return "", false
	}
	return normalized, true
}

func trustedUniverseDomain() string {
	domain, ok := normalizeDomainName(os.Getenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN"))
	if !ok || !strings.Contains(domain, ".") || strings.Contains(domain, ":") {
		return defaultUniverseDomain
	}
	if _, ok := parseHostPort(domain); !ok {
		return defaultUniverseDomain
	}
	return domain
}

func matchesEmulatorHost(host, emulatorHost string) bool {
	if host == "" || emulatorHost == "" {
		return false
	}
	normalizedHost := stripEmulatorScheme(host)
	normalizedEmulator := stripEmulatorScheme(emulatorHost)
	if normalizedHost == "" || normalizedEmulator == "" {
		return false
	}
	if strings.EqualFold(normalizedHost, normalizedEmulator) {
		return true
	}
	// Treat loopback aliases (localhost, 127.0.0.1, ::1) on the same port as matching
	// so setups like SPANNER_EMULATOR_HOST=127.0.0.1:9010 work with localhost:9010 DSNs.
	hostName, hostPort, hostErr := net.SplitHostPort(normalizedHost)
	emulatorName, emulatorPort, emulatorErr := net.SplitHostPort(normalizedEmulator)
	return hostErr == nil && emulatorErr == nil && hostPort == emulatorPort && isLoopbackHost(hostName) && isLoopbackHost(emulatorName)
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ipAddress := net.ParseIP(host)
	return ipAddress != nil && ipAddress.IsLoopback()
}

func stripEmulatorScheme(endpoint string) string {
	trimmed := strings.TrimSpace(endpoint)
	for _, prefix := range []string{"http://", "https://", "passthrough:///"} {
		if len(trimmed) >= len(prefix) && strings.EqualFold(trimmed[:len(prefix)], prefix) {
			return trimmed[len(prefix):]
		}
	}
	return trimmed
}

func emulatorClientOptions(host string) []option.ClientOption {
	return []option.ClientOption{
		option.WithEndpoint("passthrough:///" + stripEmulatorScheme(host)),
		option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
		option.WithoutAuthentication(),
		internaloption.SkipDialSettingsValidation(),
	}
}

func parseEndpointHost(endpoint string) (string, bool) {
	switch {
	case strings.HasPrefix(endpoint, "dns:///"):
		endpoint = strings.TrimPrefix(endpoint, "dns:///")
	case strings.HasPrefix(endpoint, "google-c2p:///"):
		endpoint = strings.TrimPrefix(endpoint, "google-c2p:///")
	case strings.Contains(endpoint, "://"):
		return "", false
	}
	return parseHostPort(endpoint)
}

func parseHostPort(hostPort string) (string, bool) {
	if hostPort == "" || strings.Contains(hostPort, "://") {
		return "", false
	}
	parsed, err := url.Parse("https://" + hostPort)
	if err != nil || parsed.Host != hostPort || parsed.User != nil || parsed.Path != "" || parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", false
	}
	host := parsed.Hostname()
	if host == "" {
		return "", false
	}
	// Reject opaque gRPC targets such as "unix:443" or "passthrough:443" that
	// url.Parse accepts as host:port but gRPC dispatches to a named resolver.
	if strings.Contains(hostPort, ":") && !strings.HasPrefix(hostPort, "[") && resolver.Get(strings.ToLower(host)) != nil {
		return "", false
	}
	return host, true
}

func isTrustedGoogleDomain(host, universeDomain string) bool {
	normalized, ok := normalizeDomainName(host)
	if !ok {
		return false
	}
	return normalized == universeDomain || strings.HasSuffix(normalized, "."+universeDomain)
}
