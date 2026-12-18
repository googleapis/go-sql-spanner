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
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"database/sql"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	"cloud.google.com/go/spanner"
	"cloud.google.com/go/spanner/admin/database/apiv1/databasepb"
	"cloud.google.com/go/spanner/admin/instance/apiv1/instancepb"
	"cloud.google.com/go/spanner/apiv1/spannerpb"
	"github.com/googleapis/go-sql-spanner/testutil"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestCreateConnector_AuthenticatedEndpointValidation(t *testing.T) {
	t.Setenv("SPANNER_EMULATOR_HOST", "")
	t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", "")

	validCredentialsFile := filepath.Join(t.TempDir(), "service_account.json")
	validServiceAccountJSON := `{"type": "service_account", "project_id": "test-project"}`
	if err := os.WriteFile(validCredentialsFile, []byte(validServiceAccountJSON), 0o600); err != nil {
		t.Fatalf("failed to write temp credentials file: %v", err)
	}

	tests := []struct {
		name          string
		host          string
		authority     string
		params        map[string]string
		wantErr       bool
		wantCode      codes.Code
		wantErrSubstr string
	}{
		{
			name: "empty host and authority uses default endpoint",
		},
		{
			name: "bare universe domain allowed",
			host: "googleapis.com",
		},
		{
			name: "default spanner endpoint without port",
			host: "spanner.googleapis.com",
		},
		{
			name: "default spanner endpoint with port",
			host: "spanner.googleapis.com:443",
		},
		{
			name: "uppercase spanner endpoint",
			host: "SPANNER.GOOGLEAPIS.COM:443",
		},
		{
			name: "fqdn trailing dot endpoint",
			host: "spanner.googleapis.com.:443",
		},
		{
			name: "regional spanner endpoint",
			host: "spanner.us-central1.rep.googleapis.com:443",
		},
		{
			name: "mtls spanner endpoint",
			host: "spanner.mtls.googleapis.com:443",
		},
		{
			name: "private google access endpoint",
			host: "private.googleapis.com:443",
		},
		{
			name: "restricted google access endpoint",
			host: "restricted.googleapis.com:443",
		},
		{
			name: "sandbox spanner endpoint",
			host: "staging-spanner.sandbox.googleapis.com:443",
		},
		{
			name: "psc googleapis endpoint",
			host: "spanner-psc.p.googleapis.com:443",
		},
		{
			name: "grpc dns target with empty resolver authority",
			host: "dns:///spanner.googleapis.com:443",
		},
		{
			name: "grpc directpath target with empty resolver authority",
			host: "google-c2p:///spanner.googleapis.com",
		},
		{
			name:      "psc ipv4 endpoint with trusted authority",
			host:      "10.0.0.5:443",
			authority: "spanner.googleapis.com",
		},
		{
			name:      "psc ipv6 endpoint with trusted authority and port",
			host:      "[2001:db8::1]:443",
			authority: "spanner.googleapis.com:443",
		},
		{
			name:      "psc internal dns endpoint with trusted authority",
			host:      "spanner-psc.internal:443",
			authority: "spanner.googleapis.com",
		},
		{
			name:      "empty host with trusted authority",
			authority: "spanner.googleapis.com",
		},
		{
			name:      "trusted dns target with trusted authority",
			host:      "dns:///spanner.googleapis.com:443",
			authority: "spanner.googleapis.com",
		},
		{
			name:      "psc ipv4 dns target with trusted authority",
			host:      "dns:///10.0.0.5:443",
			authority: "spanner.googleapis.com",
		},
		{
			name:      "psc internal dns target with trusted authority",
			host:      "dns:///spanner-psc.internal:443",
			authority: "spanner.googleapis.com",
		},
		{
			name: "endpoint param overriding untrusted host back to trusted",
			host: "attacker.example.com:443",
			params: map[string]string{
				"endpoint": "spanner.googleapis.com:443",
			},
		},
		{
			name:      "authority param overriding untrusted authority back to trusted",
			host:      "10.0.0.5:443",
			authority: "attacker.example.com",
			params: map[string]string{
				"authority": "spanner.googleapis.com",
			},
		},
		{
			name: "custom endpoint allowed with usePlainText",
			host: "attacker.example.com:443",
			params: map[string]string{
				"useplaintext": "true",
			},
		},
		{
			name: "custom endpoint allowed with type OMNI",
			host: "omni.internal:9010",
			params: map[string]string{
				"type": "OMNI",
			},
		},
		{
			name: "custom endpoint allowed with deprecated is_experimental_host",
			host: "omni.internal:9010",
			params: map[string]string{
				"is_experimental_host": "true",
			},
		},
		{
			name:          "rejected custom host",
			host:          "attacker.example.com:443",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials to custom endpoint",
		},
		{
			name: "rejected endpoint param overriding trusted host",
			host: "spanner.googleapis.com:443",
			params: map[string]string{
				"endpoint": "attacker.example.com:443",
			},
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials to custom endpoint",
		},
		{
			name:          "rejected localhost without usePlainText",
			host:          "localhost:9010",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials to custom endpoint",
		},
		{
			name:          "rejected ipv4 literal without trusted authority",
			host:          "169.254.169.254:80",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials to custom endpoint",
		},
		{
			name:          "rejected ipv6 literal without trusted authority",
			host:          "[::1]:9010",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials to custom endpoint",
		},
		{
			name:          "rejected suffix spoofed domain",
			host:          "spanner.googleapis.com.attacker.example:443",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials to custom endpoint",
		},
		{
			name:          "rejected missing dot before googleapis.com",
			host:          "evilgoogleapis.com:443",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials to custom endpoint",
		},
		{
			name:          "rejected userinfo spoofing",
			host:          "spanner.googleapis.com@attacker.example:443",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials to custom endpoint",
		},
		{
			name:          "rejected path in endpoint",
			host:          "spanner.googleapis.com/path",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials to custom endpoint",
		},
		{
			name:          "rejected query in endpoint",
			host:          "spanner.googleapis.com?foo=bar",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials to custom endpoint",
		},
		{
			name:          "rejected fragment in endpoint",
			host:          "spanner.googleapis.com#frag",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials to custom endpoint",
		},
		{
			name:          "rejected dns target with custom resolver authority",
			host:          "dns://attacker.example/spanner.googleapis.com:443",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials to custom endpoint",
		},
		{
			name:          "rejected dns target with extra slash",
			host:          "dns:////spanner.googleapis.com:443",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials to custom endpoint",
		},
		{
			name:          "rejected http scheme",
			host:          "http://spanner.googleapis.com:80",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials to custom endpoint",
		},
		{
			name:          "rejected https scheme",
			host:          "https://spanner.googleapis.com:443",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials to custom endpoint",
		},
		{
			name:          "rejected passthrough scheme",
			host:          "passthrough:///spanner.googleapis.com:443",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials to custom endpoint",
		},
		{
			name:          "rejected unix socket scheme",
			host:          "unix:///tmp/spanner.sock",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials to custom endpoint",
		},
		{
			name:          "rejected opaque unix target",
			host:          "unix:spanner.googleapis.com",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials to custom endpoint",
		},
		{
			name:          "rejected opaque ipv4 target",
			host:          "ipv4:1.2.3.4:443",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials to custom endpoint",
		},
		{
			name:          "rejected percent-encoded host spoofing",
			host:          "attacker.example%2f.googleapis.com:443",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials to custom endpoint",
		},
		{
			name:          "rejected port with plus sign",
			host:          "spanner.googleapis.com:+443",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials to custom endpoint",
		},
		{
			name:          "rejected non-numeric port",
			host:          "spanner.googleapis.com:https",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials to custom endpoint",
		},
		{
			name:          "rejected leading dot label",
			host:          ".googleapis.com",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials to custom endpoint",
		},
		{
			name:          "rejected consecutive dots",
			host:          "spanner..googleapis.com",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials to custom endpoint",
		},
		{
			name:          "rejected double trailing dot",
			host:          "spanner.googleapis.com..",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials to custom endpoint",
		},
		{
			name:          "rejected whitespace in endpoint",
			host:          " spanner.googleapis.com:443",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials to custom endpoint",
		},
		{
			name:          "rejected untrusted authority with empty host",
			authority:     "attacker.example.com",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials with untrusted authority",
		},
		{
			name:          "rejected untrusted authority with trusted host",
			host:          "spanner.googleapis.com:443",
			authority:     "attacker.example.com",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials with untrusted authority",
		},
		{
			name: "rejected untrusted authority via params",
			params: map[string]string{
				"authority": "attacker.example.com",
			},
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials with untrusted authority",
		},
		{
			name:          "rejected unix host with trusted authority",
			host:          "unix:///tmp/evil.sock",
			authority:     "spanner.googleapis.com",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "invalid endpoint",
		},
		{
			name:          "rejected dns custom resolver with trusted authority",
			host:          "dns://attacker.example/spanner.googleapis.com",
			authority:     "spanner.googleapis.com",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "invalid endpoint",
		},
		{
			name:          "rejected userinfo host with trusted authority",
			host:          "spanner.googleapis.com@attacker.example:443",
			authority:     "spanner.googleapis.com",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "invalid endpoint",
		},
		{
			name:          "rejected opaque unix target with trusted authority",
			host:          "unix:443",
			authority:     "spanner.googleapis.com",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "invalid endpoint",
		},
		{
			name:          "rejected opaque unix-abstract target with trusted authority",
			host:          "unix-abstract:443",
			authority:     "spanner.googleapis.com",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "invalid endpoint",
		},
		{
			name:          "rejected opaque passthrough target with trusted authority",
			host:          "passthrough:443",
			authority:     "spanner.googleapis.com",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "invalid endpoint",
		},
		{
			name:          "rejected opaque dns target with trusted authority",
			host:          "dns:443",
			authority:     "spanner.googleapis.com",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "invalid endpoint",
		},
		{
			name:          "rejected ipv4 literal authority",
			authority:     "10.0.0.5",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials with untrusted authority",
		},
		{
			name:          "rejected schemed authority",
			authority:     "dns:///spanner.googleapis.com",
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials with untrusted authority",
		},
		{
			name: "rejected explicit usePlainText false with custom host",
			host: "attacker.example.com:443",
			params: map[string]string{
				"useplaintext": "false",
			},
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials to custom endpoint",
		},
		{
			name: "rejected custom endpoint with local credentials file before reading disk",
			host: "attacker.example.com:443",
			params: map[string]string{
				"credentials": filepath.Join(t.TempDir(), "does-not-exist.json"),
			},
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials to custom endpoint",
		},
		{
			name: "rejected custom endpoint with valid credentials file",
			host: "attacker.example.com:443",
			params: map[string]string{
				"credentials": validCredentialsFile,
			},
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials to custom endpoint",
		},
		{
			name: "rejected custom endpoint with credentials_json",
			host: "attacker.example.com:443",
			params: map[string]string{
				"credentials_json": validServiceAccountJSON,
			},
			wantErr:       true,
			wantCode:      codes.InvalidArgument,
			wantErrSubstr: "cannot send credentials to custom endpoint",
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			connectorConfig := ConnectorConfig{
				Host:      testCase.host,
				Authority: testCase.authority,
				Project:   "test-project",
				Instance:  "test-instance",
				Database:  "test-database",
				Params:    testCase.params,
			}
			createdConnector, err := createConnector(&Driver{}, connectorConfig)
			if testCase.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil")
				}
				if g, w := spanner.ErrCode(err), testCase.wantCode; g != w {
					t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
				}
				if testCase.wantErrSubstr != "" && !strings.Contains(err.Error(), testCase.wantErrSubstr) {
					t.Errorf("error message mismatch\nGot:  %q\nWant substring: %q", err.Error(), testCase.wantErrSubstr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if createdConnector == nil {
				t.Fatalf("expected non-nil connector")
			}
		})
	}
}

func TestCreateConnector_AuthenticatedEndpoint_CustomUniverseDomain(t *testing.T) {
	t.Setenv("SPANNER_EMULATOR_HOST", "")
	t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", "custom-universe.example.")

	tests := []struct {
		name      string
		host      string
		authority string
		wantErr   bool
	}{
		{
			name: "matches configured universe domain subdomain",
			host: "spanner.custom-universe.example:443",
		},
		{
			name:      "psc ip with configured universe domain authority",
			host:      "10.0.0.5:443",
			authority: "spanner.custom-universe.example",
		},
		{
			name:    "rejects default googleapis.com when different universe domain is configured",
			host:    "spanner.googleapis.com:443",
			wantErr: true,
		},
		{
			name:    "rejects unrelated custom host",
			host:    "attacker.example.com:443",
			wantErr: true,
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			_, err := createConnector(&Driver{}, ConnectorConfig{
				Host:      testCase.host,
				Authority: testCase.authority,
				Project:   "test-project",
				Instance:  "test-instance",
				Database:  "test-database",
			})
			if testCase.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil")
				}
				if g, w := spanner.ErrCode(err), codes.InvalidArgument; g != w {
					t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestCreateConnector_AuthenticatedEndpoint_InvalidUniverseDomainFallsBackToDefault(t *testing.T) {
	tests := []struct {
		name           string
		universeDomain string
		rejectedHost   string
	}{
		{
			name:           "ipv4 literal",
			universeDomain: "127.0.0.1",
			rejectedHost:   "127.0.0.1:443",
		},
		{
			name:           "ipv6 literal",
			universeDomain: "::1",
			rejectedHost:   "[::1]:443",
		},
		{
			name:           "double trailing dot",
			universeDomain: "example.com..",
			rejectedHost:   "spanner.example.com:443",
		},
		{
			name:           "single label domain",
			universeDomain: "com",
			rejectedHost:   "attacker.com:443",
		},
		{
			name:           "domain with port",
			universeDomain: "example.com:443",
			rejectedHost:   "spanner.example.com:443",
		},
		{
			name:           "leading dot",
			universeDomain: ".example.com",
			rejectedHost:   "spanner.example.com:443",
		},
		{
			name:           "scheme prefix",
			universeDomain: "https://example.com",
			rejectedHost:   "spanner.example.com:443",
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			t.Setenv("SPANNER_EMULATOR_HOST", "")
			t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", testCase.universeDomain)

			if _, err := createConnector(&Driver{}, ConnectorConfig{
				Host:     "spanner.googleapis.com:443",
				Project:  "test-project",
				Instance: "test-instance",
				Database: "test-database",
			}); err != nil {
				t.Fatalf("expected default googleapis.com endpoint to remain allowed: %v", err)
			}

			_, err := createConnector(&Driver{}, ConnectorConfig{
				Host:     testCase.rejectedHost,
				Project:  "test-project",
				Instance: "test-instance",
				Database: "test-database",
			})
			if err == nil {
				t.Fatalf("expected %q to be rejected when GOOGLE_CLOUD_UNIVERSE_DOMAIN=%q", testCase.rejectedHost, testCase.universeDomain)
			}
			if g, w := spanner.ErrCode(err), codes.InvalidArgument; g != w {
				t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func TestCreateConnector_AuthenticatedEndpoint_SpannerEmulatorHostEnv(t *testing.T) {
	t.Setenv("SPANNER_EMULATOR_HOST", "localhost:9010")
	t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", "")

	tests := []struct {
		name      string
		host      string
		authority string
		wantErr   bool
	}{
		{
			name: "exact match to SPANNER_EMULATOR_HOST",
			host: "localhost:9010",
		},
		{
			name: "http scheme match to SPANNER_EMULATOR_HOST",
			host: "http://localhost:9010",
		},
		{
			name: "passthrough scheme match to SPANNER_EMULATOR_HOST",
			host: "passthrough:///localhost:9010",
		},
		{
			name: "ipv4 loopback alias match to SPANNER_EMULATOR_HOST",
			host: "127.0.0.1:9010",
		},
		{
			name: "ipv6 loopback alias match to SPANNER_EMULATOR_HOST",
			host: "[::1]:9010",
		},
		{
			name: "http scheme ipv4 loopback alias match to SPANNER_EMULATOR_HOST",
			host: "http://127.0.0.1:9010",
		},
		{
			name: "empty host with SPANNER_EMULATOR_HOST",
		},
		{
			name:    "rejects loopback alias on different port",
			host:    "127.0.0.1:5432",
			wantErr: true,
		},
		{
			name:    "rejects scheme-only host",
			host:    "http://",
			wantErr: true,
		},
		{
			name:    "rejects non-matching custom host",
			host:    "attacker.example.com:443",
			wantErr: true,
		},
		{
			name:      "rejects untrusted authority even when host matches SPANNER_EMULATOR_HOST",
			host:      "localhost:9010",
			authority: "attacker.example.com",
			wantErr:   true,
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			_, err := createConnector(&Driver{}, ConnectorConfig{
				Host:      testCase.host,
				Authority: testCase.authority,
				Project:   "test-project",
				Instance:  "test-instance",
				Database:  "test-database",
			})
			if testCase.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil")
				}
				if g, w := spanner.ErrCode(err), codes.InvalidArgument; g != w {
					t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestSqlOpen_CustomUntrustedEndpointRejected(t *testing.T) {
	t.Setenv("SPANNER_EMULATOR_HOST", "")
	t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", "")

	tests := []struct {
		name string
		dsn  string
	}{
		{
			name: "dsn host prefix",
			dsn:  "attacker.example.com:443/projects/p/instances/i/databases/d",
		},
		{
			name: "dsn endpoint parameter",
			dsn:  "projects/p/instances/i/databases/d;endpoint=attacker.example.com:443",
		},
		{
			name: "postgresql url host",
			dsn:  "postgresql://attacker.example.com:443/projects/p/instances/i/databases/d",
		},
		{
			name: "dsn untrusted authority parameter",
			dsn:  "projects/p/instances/i/databases/d;authority=attacker.example.com",
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			db, err := sql.Open("spanner", testCase.dsn)
			if db != nil {
				_ = db.Close()
			}
			if err == nil {
				t.Fatalf("expected sql.Open error for %q, got nil", testCase.dsn)
			}
			if g, w := spanner.ErrCode(err), codes.InvalidArgument; g != w {
				t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func TestCreateConnector_CredentialsFile_SwappedAfterCreationDoesNotReRead(t *testing.T) {
	t.Setenv("SPANNER_EMULATOR_HOST", "")
	t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", "")

	server, _, teardown := testutil.NewMockedSpannerInMemTestServer(t)
	defer teardown()
	server.SetupSelectDialectResult(databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL)

	var ssrfRequestCount atomic.Int32
	ssrfServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		ssrfRequestCount.Add(1)
		writer.WriteHeader(http.StatusOK)
		_, _ = writer.Write([]byte("leaked-token"))
	}))
	defer ssrfServer.Close()

	credentialsFile := filepath.Join(t.TempDir(), "credentials.json")
	initialPayload := `{"type":"service_account","client_email":"test@example.iam.gserviceaccount.com","private_key":"invalid-pem-key"}`
	if err := os.WriteFile(credentialsFile, []byte(initialPayload), 0o600); err != nil {
		t.Fatalf("failed to write initial credentials file: %v", err)
	}

	createdConnector, err := CreateConnector(ConnectorConfig{
		Project:  "test-project",
		Instance: "test-instance",
		Database: "test-database",
		Params: map[string]string{
			"credentials":          credentialsFile,
			"disablenativemetrics": "true",
		},
		Configurator: func(_ *spanner.ClientConfig, opts *[]option.ClientOption) {
			*opts = append(*opts,
				option.WithEndpoint(server.Address),
				option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
			)
		},
	})
	if err != nil {
		t.Fatalf("CreateConnector failed: %v", err)
	}
	connectorInstance, ok := createdConnector.(*connector)
	if !ok {
		t.Fatalf("expected *connector, got %T", createdConnector)
	}
	defer func() {
		_ = connectorInstance.Close()
	}()
	verifyCredentialOption(t, connectorInstance.options, option.ServiceAccount, []byte(initialPayload))

	// Replace the file on disk with an external_account payload before Connect runs.
	swappedPayload := `{"type":"external_account","audience":"//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/p/providers/p","subject_token_type":"urn:ietf:params:oauth:token-type:jwt","token_url":"` + ssrfServer.URL + `","credential_source":{"url":"` + ssrfServer.URL + `"}}`
	if err := os.WriteFile(credentialsFile, []byte(swappedPayload), 0o600); err != nil {
		t.Fatalf("failed to overwrite credentials file: %v", err)
	}

	// Connect triggers lazy Spanner client initialization. Because the connector holds
	// the already-validated service_account JSON bytes in memory, it must fail while
	// parsing the initial invalid PEM key rather than re-reading the swapped file.
	driverConn, connectErr := createdConnector.Connect(context.Background())
	if driverConn != nil {
		_ = driverConn.Close()
	}
	if connectErr == nil {
		t.Fatalf("expected Connect to fail parsing initial dummy service_account key, got nil")
	}
	if !strings.Contains(strings.ToLower(connectErr.Error()), "pem") && !strings.Contains(strings.ToLower(connectErr.Error()), "key") {
		t.Errorf("unexpected Connect error (expected PEM/key parse failure from initial service_account)\nGot:  %v", connectErr)
	}
	if g, w := ssrfRequestCount.Load(), int32(0); g != w {
		t.Errorf("swapped external_account endpoint request count mismatch\nGot:  %d\nWant: %d", g, w)
	}
}

func TestCreateConnector_ConfiguratorCustomEndpointAllowed(t *testing.T) {
	t.Parallel()

	server, _, teardown := testutil.NewMockedSpannerInMemTestServer(t)
	defer teardown()
	server.SetupSelectDialectResult(databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL)

	createdConnector, err := CreateConnector(ConnectorConfig{
		Project:  "test-project",
		Instance: "test-instance",
		Database: "test-database",
		Params: map[string]string{
			"disablenativemetrics": "true",
		},
		Configurator: func(_ *spanner.ClientConfig, opts *[]option.ClientOption) {
			*opts = append(*opts,
				option.WithEndpoint(server.Address),
				option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
				option.WithoutAuthentication(),
			)
		},
	})
	if err != nil {
		t.Fatalf("CreateConnector with Configurator custom endpoint failed: %v", err)
	}
	defer func() {
		if closer, ok := createdConnector.(*connector); ok {
			_ = closer.Close()
		}
	}()

	db := sql.OpenDB(createdConnector)
	defer silentClose(db)

	if err := db.PingContext(context.Background()); err != nil {
		t.Fatalf("PingContext via Configurator custom endpoint failed: %v", err)
	}
}

type observingTransportCredentials struct {
	credentials.TransportCredentials
	handshakeFailures *atomic.Int32
	onFailure         func()
}

func (c *observingTransportCredentials) ServerHandshake(rawConn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	conn, authInfo, err := c.TransportCredentials.ServerHandshake(rawConn)
	if err != nil {
		c.handshakeFailures.Add(1)
		c.onFailure()
	}
	return conn, authInfo, err
}

func (c *observingTransportCredentials) Clone() credentials.TransportCredentials {
	return &observingTransportCredentials{
		TransportCredentials: c.TransportCredentials.Clone(),
		handshakeFailures:    c.handshakeFailures,
		onFailure:            c.onFailure,
	}
}

type instanceAdminAlreadyExistsServer struct {
	instancepb.UnimplementedInstanceAdminServer
}

func (instanceAdminAlreadyExistsServer) CreateInstance(context.Context, *instancepb.CreateInstanceRequest) (*longrunningpb.Operation, error) {
	return nil, status.Error(codes.AlreadyExists, "instance already exists")
}

func authCountingInterceptors(authHeaderCount, rpcCount *atomic.Int32) (grpc.UnaryServerInterceptor, grpc.StreamServerInterceptor) {
	checkAuth := func(ctx context.Context) {
		rpcCount.Add(1)
		if incomingMetadata, ok := metadata.FromIncomingContext(ctx); ok && len(incomingMetadata.Get("authorization")) > 0 {
			authHeaderCount.Add(1)
		}
	}
	unary := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		checkAuth(ctx)
		return handler(ctx, req)
	}
	stream := func(srv any, serverStream grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		checkAuth(serverStream.Context())
		return handler(srv, serverStream)
	}
	return unary, stream
}

func startPlaintextAuthCountingSpannerServer(t *testing.T) (string, *atomic.Int32, *atomic.Int32) {
	t.Helper()

	var authHeaderCount atomic.Int32
	var rpcCount atomic.Int32
	unaryInterceptor, streamInterceptor := authCountingInterceptors(&authHeaderCount, &rpcCount)

	inMemSpanner := testutil.NewInMemSpannerServer()
	_ = inMemSpanner.PutStatementResult(
		"select option_name, option_value from information_schema.database_options where option_name in ('database_dialect', 'default_transaction_isolation')",
		&testutil.StatementResult{
			Type:      testutil.StatementResultResultSet,
			ResultSet: testutil.CreateSelectDialectResultSet(databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL),
		},
	)
	_ = inMemSpanner.PutStatementResult(
		"SELECT 1",
		&testutil.StatementResult{
			Type:      testutil.StatementResultResultSet,
			ResultSet: testutil.CreateSelect1ResultSet(),
		},
	)
	inMemDBAdmin := testutil.NewInMemDatabaseAdminServer()
	inMemDBAdmin.SetErr(status.Error(codes.AlreadyExists, "database already exists"))

	grpcServer := grpc.NewServer(
		grpc.UnaryInterceptor(unaryInterceptor),
		grpc.StreamInterceptor(streamInterceptor),
	)
	spannerpb.RegisterSpannerServer(grpcServer, inMemSpanner)
	instancepb.RegisterInstanceAdminServer(grpcServer, instanceAdminAlreadyExistsServer{})
	databasepb.RegisterDatabaseAdminServer(grpcServer, inMemDBAdmin)

	serverListener, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatalf("failed to listen on localhost: %v", err)
	}
	go func() {
		_ = grpcServer.Serve(serverListener)
	}()
	t.Cleanup(func() {
		inMemSpanner.Stop()
		inMemDBAdmin.Stop()
		grpcServer.Stop()
		_ = serverListener.Close()
	})
	return serverListener.Addr().String(), &authHeaderCount, &rpcCount
}

func generateSelfSignedCertForIP(t *testing.T, ipAddress net.IP, dnsName string) (tls.Certificate, *x509.CertPool) {
	t.Helper()

	privateKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("failed to generate ECDSA key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: dnsName},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:           []net.IP{ipAddress},
		DNSNames:              []string{dnsName},
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	derBytes, err := x509.CreateCertificate(rand.Reader, template, template, &privateKey.PublicKey, privateKey)
	if err != nil {
		t.Fatalf("failed to create self-signed certificate: %v", err)
	}
	parsedCert, err := x509.ParseCertificate(derBytes)
	if err != nil {
		t.Fatalf("failed to parse generated certificate: %v", err)
	}
	certPool := x509.NewCertPool()
	certPool.AddCert(parsedCert)
	return tls.Certificate{
		Certificate: [][]byte{derBytes},
		PrivateKey:  privateKey,
		Leaf:        parsedCert,
	}, certPool
}

func generateDummyServiceAccountJSON(t *testing.T) string {
	t.Helper()

	privateKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("failed to generate RSA key: %v", err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: x509.MarshalPKCS1PrivateKey(privateKey),
	})
	payload, err := json.Marshal(map[string]string{
		"type":         "service_account",
		"project_id":   "test-project",
		"private_key":  string(pemBytes),
		"client_email": "test@test-project.iam.gserviceaccount.com",
		"token_uri":    "https://oauth2.googleapis.com/token",
	})
	if err != nil {
		t.Fatalf("failed to marshal service account JSON: %v", err)
	}
	return string(payload)
}

func TestConnect_TrustedAuthorityRejectsNonGoogleServerCertAndSendsNoAuth(t *testing.T) {
	t.Setenv("SPANNER_EMULATOR_HOST", "")
	t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", "")

	serverListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen on 127.0.0.1: %v", err)
	}
	defer func() {
		_ = serverListener.Close()
	}()

	// Issue a certificate valid for 127.0.0.1 and attacker.example.com (NOT spanner.googleapis.com)
	// and trust its CA on the client to prove the TLS hostname check against authority blocks auth.
	serverCert, certPool := generateSelfSignedCertForIP(t, net.ParseIP("127.0.0.1"), "attacker.example.com")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var handshakeFailures atomic.Int32
	var authHeaderCount atomic.Int32
	var rpcCount atomic.Int32
	var cancelOnce sync.Once
	serverCreds := &observingTransportCredentials{
		TransportCredentials: credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{serverCert}}),
		handshakeFailures:    &handshakeFailures,
		onFailure: func() {
			cancelOnce.Do(cancel)
		},
	}
	unaryInterceptor, streamInterceptor := authCountingInterceptors(&authHeaderCount, &rpcCount)
	grpcServer := grpc.NewServer(
		grpc.Creds(serverCreds),
		grpc.UnaryInterceptor(unaryInterceptor),
		grpc.StreamInterceptor(streamInterceptor),
	)
	inMemSpanner := testutil.NewInMemSpannerServer()
	defer inMemSpanner.Stop()
	spannerpb.RegisterSpannerServer(grpcServer, inMemSpanner)
	go func() {
		_ = grpcServer.Serve(serverListener)
	}()
	defer grpcServer.Stop()

	createdConnector, err := CreateConnector(ConnectorConfig{
		Host:      serverListener.Addr().String(),
		Authority: "spanner.googleapis.com",
		Project:   "test-project",
		Instance:  "test-instance",
		Database:  "test-database",
		Params: map[string]string{
			"credentials_json":     generateDummyServiceAccountJSON(t),
			"disablenativemetrics": "true",
		},
		Configurator: func(_ *spanner.ClientConfig, opts *[]option.ClientOption) {
			// Trust the server's CA without setting ServerName so gRPC verifies the
			// server certificate against the configured authority (spanner.googleapis.com).
			*opts = append(*opts, option.WithGRPCDialOption(grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: certPool}))))
		},
	})
	if err != nil {
		t.Fatalf("CreateConnector failed: %v", err)
	}
	defer func() {
		if closer, ok := createdConnector.(*connector); ok {
			_ = closer.Close()
		}
	}()

	driverConn, connectErr := createdConnector.Connect(ctx)
	if driverConn != nil {
		_ = driverConn.Close()
	}
	if connectErr == nil {
		t.Fatalf("expected Connect to fail TLS certificate verification against authority, got nil")
	}
	if handshakeFailures.Load() == 0 {
		t.Errorf("expected at least one TLS server handshake failure, got 0 (connectErr=%v)", connectErr)
	}
	if g, w := rpcCount.Load(), int32(0); g != w {
		t.Errorf("RPC count mismatch\nGot:  %d\nWant: %d", g, w)
	}
	if g, w := authHeaderCount.Load(), int32(0); g != w {
		t.Errorf("authorization header count mismatch\nGot:  %d\nWant: %d", g, w)
	}
}

func TestConnect_SpannerEmulatorHost_DialsPlaintextWithoutAuth(t *testing.T) {
	serverAddr, authHeaderCount, rpcCount := startPlaintextAuthCountingSpannerServer(t)
	_, serverPort, err := net.SplitHostPort(serverAddr)
	if err != nil {
		t.Fatalf("failed to split server address %q: %v", serverAddr, err)
	}

	tests := []struct {
		name         string
		emulatorHost string
		host         string
	}{
		{
			name:         "http scheme host matching SPANNER_EMULATOR_HOST",
			emulatorHost: serverAddr,
			host:         "http://" + serverAddr,
		},
		{
			name:         "loopback alias matching SPANNER_EMULATOR_HOST",
			emulatorHost: "localhost:" + serverPort,
			host:         serverAddr,
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			t.Setenv("SPANNER_EMULATOR_HOST", testCase.emulatorHost)
			t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", "")

			createdConnector, err := CreateConnector(ConnectorConfig{
				Host:     testCase.host,
				Project:  "test-project",
				Instance: "test-instance",
				Database: "test-database",
			})
			if err != nil {
				t.Fatalf("CreateConnector failed: %v", err)
			}
			// Clear SPANNER_EMULATOR_HOST before Connect/Ping to verify plaintext and
			// unauthenticated options were locked in at connector creation time.
			t.Setenv("SPANNER_EMULATOR_HOST", "")

			db := sql.OpenDB(createdConnector)
			defer silentClose(db)

			if err := db.PingContext(context.Background()); err != nil {
				t.Fatalf("PingContext failed: %v", err)
			}
			if rpcCount.Load() == 0 {
				t.Errorf("expected at least one RPC to reach emulator server, got 0")
			}
			if g, w := authHeaderCount.Load(), int32(0); g != w {
				t.Errorf("authorization header count mismatch\nGot:  %d\nWant: %d", g, w)
			}
		})
	}
}

func TestConnect_AutoConfigEmulator_AllowsCustomHostAndSendsNoAuth(t *testing.T) {
	t.Setenv("SPANNER_EMULATOR_HOST", "")
	t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", "")

	serverAddr, authHeaderCount, rpcCount := startPlaintextAuthCountingSpannerServer(t)

	createdConnector, err := CreateConnector(ConnectorConfig{
		Host:     "http://" + serverAddr,
		Project:  "test-project",
		Instance: "test-instance",
		Database: "test-database",
		Params: map[string]string{
			"autoconfigemulator":   "true",
			"disablenativemetrics": "true",
		},
	})
	if err != nil {
		t.Fatalf("CreateConnector with autoConfigEmulator failed: %v", err)
	}
	db := sql.OpenDB(createdConnector)
	defer silentClose(db)

	if err := db.PingContext(context.Background()); err != nil {
		t.Fatalf("PingContext with autoConfigEmulator failed: %v", err)
	}
	if rpcCount.Load() == 0 {
		t.Errorf("expected at least one RPC to reach emulator server, got 0")
	}
	if g, w := authHeaderCount.Load(), int32(0); g != w {
		t.Errorf("authorization header count mismatch\nGot:  %d\nWant: %d", g, w)
	}
}
