// Copyright 2021 Google LLC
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
	"database/sql"
	"database/sql/driver"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	"cloud.google.com/go/spanner"
	"cloud.google.com/go/spanner/admin/database/apiv1/databasepb"
	"cloud.google.com/go/spanner/admin/instance/apiv1/instancepb"
	"cloud.google.com/go/spanner/apiv1/spannerpb"
	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/googleapis/go-sql-spanner/connectionstate"
	"github.com/googleapis/go-sql-spanner/parser"
	"google.golang.org/api/option"
	pbstatus "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"
)

func silentClose(c io.Closer) {
	_ = c.Close()
}

func TestExtractDnsParts(t *testing.T) {
	credsPath := filepath.Join(t.TempDir(), "test-creds.json")
	if err := os.WriteFile(credsPath, []byte(`{"type":"service_account"}`), 0600); err != nil {
		t.Fatalf("failed to write temp creds file: %v", err)
	}

	//goland:noinspection GoDeprecation
	tests := []struct {
		input               string
		wantConnectorConfig ConnectorConfig
		wantSpannerConfig   spanner.ClientConfig
		wantErr             bool
	}{
		{
			input: "projects/p/instances/i/databases/d",
			wantConnectorConfig: ConnectorConfig{
				Project:  "p",
				Instance: "i",
				Database: "d",
				Params:   map[string]string{},
			},
			wantSpannerConfig: spanner.ClientConfig{
				//lint:ignore SA1019 Removing would need a breaking change
				SessionPoolConfig: spanner.DefaultSessionPoolConfig,
				UserAgent:         userAgent,
			},
		},
		{
			input: "projects/DEFAULT_PROJECT_ID/instances/test-instance/databases/test-database",
			wantConnectorConfig: ConnectorConfig{
				Project:  "DEFAULT_PROJECT_ID",
				Instance: "test-instance",
				Database: "test-database",
				Params:   map[string]string{},
			},
			wantSpannerConfig: spanner.ClientConfig{
				//lint:ignore SA1019 Needs a change that is backwards compatible
				SessionPoolConfig: spanner.DefaultSessionPoolConfig,
				UserAgent:         userAgent,
			},
		},
		{
			input: "localhost:9010/projects/p/instances/i/databases/d",
			wantConnectorConfig: ConnectorConfig{
				Host:     "localhost:9010",
				Project:  "p",
				Instance: "i",
				Database: "d",
				Params:   map[string]string{},
			},
			wantSpannerConfig: spanner.ClientConfig{
				//lint:ignore SA1019 Needs a change that is backwards compatible
				SessionPoolConfig: spanner.DefaultSessionPoolConfig,
				UserAgent:         userAgent,
			},
		},
		{
			input: "spanner.googleapis.com/projects/p/instances/i/databases/d",
			wantConnectorConfig: ConnectorConfig{
				Host:     "spanner.googleapis.com",
				Project:  "p",
				Instance: "i",
				Database: "d",
				Params:   map[string]string{},
			},
			wantSpannerConfig: spanner.ClientConfig{
				//lint:ignore SA1019 Needs a change that is backwards compatible
				SessionPoolConfig: spanner.DefaultSessionPoolConfig,
				UserAgent:         userAgent,
			},
		},
		{
			input: "spanner.googleapis.com/projects/p/instances/i/databases/d?usePlainText=true",
			wantConnectorConfig: ConnectorConfig{
				Host:     "spanner.googleapis.com",
				Project:  "p",
				Instance: "i",
				Database: "d",
				Params: map[string]string{
					"useplaintext": "true",
				},
			},
			wantSpannerConfig: spanner.ClientConfig{
				//lint:ignore SA1019 Needs a change that is backwards compatible
				SessionPoolConfig:    spanner.DefaultSessionPoolConfig,
				UserAgent:            userAgent,
				DisableNativeMetrics: true,
			},
		},
		{
			input: fmt.Sprintf("spanner.googleapis.com/projects/p/instances/i/databases/d;credentials=%s", credsPath),
			wantConnectorConfig: ConnectorConfig{
				Host:     "spanner.googleapis.com",
				Project:  "p",
				Instance: "i",
				Database: "d",
				Params: map[string]string{
					"credentials": credsPath,
				},
			},
			wantSpannerConfig: spanner.ClientConfig{
				//lint:ignore SA1019 Needs a change that is backwards compatible
				SessionPoolConfig: spanner.DefaultSessionPoolConfig,
				UserAgent:         userAgent,
			},
		},
		{
			input: fmt.Sprintf("spanner.googleapis.com/projects/p/instances/i/databases/d?credentials=%s;readonly=true", credsPath),
			wantConnectorConfig: ConnectorConfig{
				Host:     "spanner.googleapis.com",
				Project:  "p",
				Instance: "i",
				Database: "d",
				Params: map[string]string{
					"credentials": credsPath,
					"readonly":    "true",
				},
			},
			wantSpannerConfig: spanner.ClientConfig{
				//lint:ignore SA1019 Needs a change that is backwards compatible
				SessionPoolConfig: spanner.DefaultSessionPoolConfig,
				UserAgent:         userAgent,
			},
		},
		{
			input: "spanner.googleapis.com/projects/p/instances/i/databases/d?usePlainText=true;",
			wantConnectorConfig: ConnectorConfig{
				Host:     "spanner.googleapis.com",
				Project:  "p",
				Instance: "i",
				Database: "d",
				Params: map[string]string{
					"useplaintext": "true",
				},
			},
			wantSpannerConfig: spanner.ClientConfig{
				//lint:ignore SA1019 Needs a change that is backwards compatible
				SessionPoolConfig:    spanner.DefaultSessionPoolConfig,
				UserAgent:            userAgent,
				DisableNativeMetrics: true,
			},
		},
		{
			input: "projects/p/instances/i/databases/d?isolationLevel=repeatable_read;",
			wantConnectorConfig: ConnectorConfig{
				Project:  "p",
				Instance: "i",
				Database: "d",
				Params: map[string]string{
					"isolationlevel": "repeatable_read",
				},
				IsolationLevel: sql.LevelRepeatableRead,
			},
			wantSpannerConfig: spanner.ClientConfig{
				//lint:ignore SA1019 Needs a change that is backwards compatible
				SessionPoolConfig: spanner.DefaultSessionPoolConfig,
				UserAgent:         userAgent,
			},
		},
		{
			input: "projects/p/instances/i/databases/d?beginTransactionOption=ExplicitBeginTransaction",
			wantConnectorConfig: ConnectorConfig{
				Project:  "p",
				Instance: "i",
				Database: "d",
				Params: map[string]string{
					"begintransactionoption": "ExplicitBeginTransaction",
				},
				BeginTransactionOption: spanner.ExplicitBeginTransaction,
			},
			wantSpannerConfig: spanner.ClientConfig{
				//lint:ignore SA1019 Needs a change that is backwards compatible
				SessionPoolConfig: spanner.DefaultSessionPoolConfig,
				UserAgent:         userAgent,
			},
		},
		{
			input: "projects/p/instances/i/databases/d?StatementCacheSize=100;",
			wantConnectorConfig: ConnectorConfig{
				Project:  "p",
				Instance: "i",
				Database: "d",
				Params: map[string]string{
					"statementcachesize": "100",
				},
				StatementCacheSize: 100,
			},
			wantSpannerConfig: spanner.ClientConfig{
				//lint:ignore SA1019 Needs a change that is backwards compatible
				SessionPoolConfig: spanner.DefaultSessionPoolConfig,
				UserAgent:         userAgent,
			},
		},
		{
			input: "spanner.googleapis.com/projects/p/instances/i/databases/d?minSessions=200;maxSessions=1000;numChannels=10;disableRouteToLeader=true;enableEndToEndTracing=true;disableNativeMetrics=true;rpcPriority=Medium;optimizerVersion=1;optimizerStatisticsPackage=latest;databaseRole=child",
			wantConnectorConfig: ConnectorConfig{
				Host:     "spanner.googleapis.com",
				Project:  "p",
				Instance: "i",
				Database: "d",
				Params: map[string]string{
					"minsessions":                "200",
					"maxsessions":                "1000",
					"numchannels":                "10",
					"disableroutetoleader":       "true",
					"enableendtoendtracing":      "true",
					"disablenativemetrics":       "true",
					"rpcpriority":                "Medium",
					"optimizerversion":           "1",
					"optimizerstatisticspackage": "latest",
					"databaserole":               "child",
				},
			},
			wantSpannerConfig: spanner.ClientConfig{
				//lint:ignore SA1019 Removing would need a breaking change
				SessionPoolConfig: spanner.SessionPoolConfig{
					MinOpened:                         200,                                                                //lint:ignore SA1019 Needed to verify correctness in test
					MaxOpened:                         1000,                                                               //lint:ignore SA1019 Needed to verify correctness in test
					WriteSessions:                     spanner.DefaultSessionPoolConfig.WriteSessions,                     //lint:ignore SA1019 Needed to verify correctness in test
					HealthCheckInterval:               spanner.DefaultSessionPoolConfig.HealthCheckInterval,               //lint:ignore SA1019 Needed to verify correctness in test
					HealthCheckWorkers:                spanner.DefaultSessionPoolConfig.HealthCheckWorkers,                //lint:ignore SA1019 Needed to verify correctness in test
					MaxBurst:                          spanner.DefaultSessionPoolConfig.MaxBurst,                          //lint:ignore SA1019 Needed to verify correctness in test
					MaxIdle:                           spanner.DefaultSessionPoolConfig.MaxIdle,                           //lint:ignore SA1019 Needed to verify correctness in test
					TrackSessionHandles:               spanner.DefaultSessionPoolConfig.TrackSessionHandles,               //lint:ignore SA1019 Needed to verify correctness in test
					InactiveTransactionRemovalOptions: spanner.DefaultSessionPoolConfig.InactiveTransactionRemovalOptions, //lint:ignore SA1019 Needed to verify correctness in test
					MultiplexSessionCheckInterval:     spanner.DefaultSessionPoolConfig.MultiplexSessionCheckInterval,     //lint:ignore SA1019 Needed to verify correctness in test
				},
				UserAgent:             userAgent,
				DisableRouteToLeader:  true,
				EnableEndToEndTracing: true,
				DisableNativeMetrics:  true,
				QueryOptions:          spanner.QueryOptions{Priority: spannerpb.RequestOptions_PRIORITY_MEDIUM, Options: &spannerpb.ExecuteSqlRequest_QueryOptions{OptimizerVersion: "1", OptimizerStatisticsPackage: "latest"}},
				ReadOptions:           spanner.ReadOptions{Priority: spannerpb.RequestOptions_PRIORITY_MEDIUM},
				TransactionOptions:    spanner.TransactionOptions{CommitPriority: spannerpb.RequestOptions_PRIORITY_MEDIUM},
				DatabaseRole:          "child",
			},
		},
		{
			// intentional error case
			input:   "project/p/instances/i/databases/d",
			wantErr: true,
		},
		{
			input: "projects/p/instances/i/databases/d?connection_state_type=TRANSACTIONAL",
			wantConnectorConfig: ConnectorConfig{
				Project:  "p",
				Instance: "i",
				Database: "d",
				Params: map[string]string{
					"connection_state_type": "TRANSACTIONAL",
				},
				ConnectionStateType: connectionstate.TypeTransactional,
			},
			wantSpannerConfig: spanner.ClientConfig{
				//lint:ignore SA1019 Needs a change that is backwards compatible
				SessionPoolConfig: spanner.DefaultSessionPoolConfig,
				UserAgent:         userAgent,
			},
		},
		{
			input: "postgresql://localhost:5432/projects/p/instances/i/databases/d",
			wantConnectorConfig: ConnectorConfig{
				Host:     "localhost:5432",
				Project:  "p",
				Instance: "i",
				Database: "d",
				Params:   map[string]string{},
			},
			wantSpannerConfig: spanner.ClientConfig{
				//lint:ignore SA1019 Needs a change that is backwards compatible
				SessionPoolConfig: spanner.DefaultSessionPoolConfig,
				UserAgent:         userAgent,
			},
		},
		{
			input: "postgresql://localhost:9010/projects/p/instances/i/databases/d?usePlainText=true",
			wantConnectorConfig: ConnectorConfig{
				Host:     "localhost:9010",
				Project:  "p",
				Instance: "i",
				Database: "d",
				Params: map[string]string{
					"useplaintext": "true",
				},
			},
			wantSpannerConfig: spanner.ClientConfig{
				//lint:ignore SA1019 Needs a change that is backwards compatible
				SessionPoolConfig:    spanner.DefaultSessionPoolConfig,
				UserAgent:            userAgent,
				DisableNativeMetrics: true,
			},
		},
		{
			input: "postgresql://localhost:5432/projects/p/instances/i/databases/d?sslmode=disable",
			wantConnectorConfig: ConnectorConfig{
				Host:     "localhost:5432",
				Project:  "p",
				Instance: "i",
				Database: "d",
				Params: map[string]string{
					"sslmode":      "disable",
					"useplaintext": "true",
				},
			},
			wantSpannerConfig: spanner.ClientConfig{
				//lint:ignore SA1019 Needs a change that is backwards compatible
				SessionPoolConfig:    spanner.DefaultSessionPoolConfig,
				UserAgent:            userAgent,
				DisableNativeMetrics: true,
			},
		},
		{
			input: "postgres://localhost:5432/projects/p/instances/i/databases/d",
			wantConnectorConfig: ConnectorConfig{
				Host:     "localhost:5432",
				Project:  "p",
				Instance: "i",
				Database: "d",
				Params:   map[string]string{},
			},
			wantSpannerConfig: spanner.ClientConfig{
				//lint:ignore SA1019 Needs a change that is backwards compatible
				SessionPoolConfig: spanner.DefaultSessionPoolConfig,
				UserAgent:         userAgent,
			},
		},
		{
			input: "postgresql://user:password@localhost:5432/projects/p/instances/i/databases/d",
			wantConnectorConfig: ConnectorConfig{
				Host:     "localhost:5432",
				Project:  "p",
				Instance: "i",
				Database: "d",
				Params:   map[string]string{},
			},
			wantSpannerConfig: spanner.ClientConfig{
				//lint:ignore SA1019 Needs a change that is backwards compatible
				SessionPoolConfig: spanner.DefaultSessionPoolConfig,
				UserAgent:         userAgent,
			},
		},
		{
			input: "postgresql:///projects/p/instances/i/databases/d",
			wantConnectorConfig: ConnectorConfig{
				Project:  "p",
				Instance: "i",
				Database: "d",
				Params:   map[string]string{},
			},
			wantSpannerConfig: spanner.ClientConfig{
				//lint:ignore SA1019 Needs a change that is backwards compatible
				SessionPoolConfig: spanner.DefaultSessionPoolConfig,
				UserAgent:         userAgent,
			},
		},
		{
			input: "postgresql://localhost:5432/projects/p/instances/i/databases/d?sslmode=disable&foo=bar",
			wantConnectorConfig: ConnectorConfig{
				Host:     "localhost:5432",
				Project:  "p",
				Instance: "i",
				Database: "d",
				Params: map[string]string{
					"sslmode":      "disable",
					"useplaintext": "true",
					"foo":          "bar",
				},
			},
			wantSpannerConfig: spanner.ClientConfig{
				//lint:ignore SA1019 Needs a change that is backwards compatible
				SessionPoolConfig:    spanner.DefaultSessionPoolConfig,
				UserAgent:            userAgent,
				DisableNativeMetrics: true,
			},
		},
		{
			input: "postgresql://localhost:5432/projects/p/instances/i/databases/d?sslmode=disable&useplaintext=false",
			wantConnectorConfig: ConnectorConfig{
				Host:     "localhost:5432",
				Project:  "p",
				Instance: "i",
				Database: "d",
				Params: map[string]string{
					"sslmode":      "disable",
					"useplaintext": "false",
				},
			},
			wantSpannerConfig: spanner.ClientConfig{
				//lint:ignore SA1019 Needs a change that is backwards compatible
				SessionPoolConfig: spanner.DefaultSessionPoolConfig,
				UserAgent:         userAgent,
			},
		},
		{
			input: "postgresql://user:password@remote-host:5432/projects/p/instances/i/databases/d",
			wantConnectorConfig: ConnectorConfig{
				Host:     "remote-host:5432",
				Project:  "p",
				Instance: "i",
				Database: "d",
				Params:   map[string]string{},
			},
			wantSpannerConfig: spanner.ClientConfig{
				//lint:ignore SA1019 Needs a change that is backwards compatible
				SessionPoolConfig: spanner.DefaultSessionPoolConfig,
				UserAgent:         userAgent,
			},
		},
		{
			input: "postgresql://[::1]/projects/p/instances/i/databases/d",
			wantConnectorConfig: ConnectorConfig{
				Host:     "[::1]",
				Project:  "p",
				Instance: "i",
				Database: "d",
				Params:   map[string]string{},
			},
			wantSpannerConfig: spanner.ClientConfig{
				//lint:ignore SA1019 Needs a change that is backwards compatible
				SessionPoolConfig: spanner.DefaultSessionPoolConfig,
				UserAgent:         userAgent,
			},
		},
		{
			input:   "postgresql://invalid-url/mydb",
			wantErr: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.input, func(t *testing.T) {
			config, err := ExtractConnectorConfig(tc.input)
			if err != nil {
				if tc.wantErr {
					return
				}
				t.Errorf("extract failed for %q: %v", tc.input, err)
			} else {
				if tc.wantErr {
					t.Error("did not encounter expected error")
				}
				if diff := cmp.Diff(config.Params, tc.wantConnectorConfig.Params); diff != "" {
					t.Errorf("connector config mismatch for %q\n%v", tc.input, diff)
				}
				conn, err := newOrCachedConnector(&Driver{connectors: make(map[string]*connector)}, tc.input)
				if err != nil {
					t.Fatalf("failed to get connector for %q: %v", tc.input, err)
				}
				//lint:ignore SA1019 Needs a change that is backwards compatible
				if diff := cmp.Diff(conn.spannerClientConfig, tc.wantSpannerConfig, cmpopts.IgnoreUnexported(spanner.ClientConfig{}, spanner.SessionPoolConfig{}, spanner.InactiveTransactionRemovalOptions{}, spannerpb.ExecuteSqlRequest_QueryOptions{}, spanner.TransactionOptions{})); diff != "" {
					t.Errorf("connector Spanner client config mismatch for %q\n%v", tc.input, diff)
				}
				actualConfig := conn.connectorConfig
				if diff := cmp.Diff(actualConfig, tc.wantConnectorConfig, cmp.AllowUnexported(ConnectorConfig{})); diff != "" {
					t.Errorf("actual connector config mismatch for %q\n%v", tc.input, diff)
				}
			}
		})
	}
}

func TestExperimentalHostDsn(t *testing.T) {
	//goland:noinspection GoDeprecation
	tests := []struct {
		name                string
		dsn                 string
		wantConnectorConfig ConnectorConfig
		wantErr             bool
	}{
		{
			name: "no-project",
			dsn:  "localhost:9010/instances/test-instance/databases/test-db?is_experimental_host=true",
			wantConnectorConfig: ConnectorConfig{
				Host:     "localhost:9010",
				Project:  "default",
				Instance: "test-instance",
				Database: "test-db",
				Params: map[string]string{
					"is_experimental_host": "true",
				},
			},
		},
		{
			name: "invalid-project",
			dsn:  "localhost:9010/projects/test-project/instances/test-instance/databases/test-db?is_experimental_host=true",
			wantConnectorConfig: ConnectorConfig{
				Host:     "localhost:9010",
				Project:  "default",
				Instance: "test-instance",
				Database: "test-db",
				Params: map[string]string{
					"is_experimental_host": "true",
				},
			},
		},
		{
			name: "only-database",
			dsn:  "localhost:9010/databases/test-db?is_experimental_host=true",
			wantConnectorConfig: ConnectorConfig{
				Host:     "localhost:9010",
				Project:  "default",
				Instance: "default",
				Database: "test-db",
				Params: map[string]string{
					"is_experimental_host": "true",
				},
			},
		},
		{
			name: "only-database",
			dsn:  "localhost:9010/databases/test-db?is_experimental_host=true",
			wantConnectorConfig: ConnectorConfig{
				Host:     "localhost:9010",
				Project:  "default",
				Instance: "default",
				Database: "test-db",
				Params: map[string]string{
					"is_experimental_host": "true",
				},
			},
		},
		{
			name:    "absent-host",
			dsn:     "databases/test-db?is_experimental_host=true",
			wantErr: true,
		},
		{
			name:    "project-mandatory-cloud-spanner",
			dsn:     "localhost:9010/instances/test-instance/databases/test-db",
			wantErr: true,
		},
		{
			name:    "instance-mandatory-cloud-spanner",
			dsn:     "localhost:9010/projects/test-project/databases/test-db",
			wantErr: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.dsn, func(t *testing.T) {
			config, err := ExtractConnectorConfig(tc.dsn)
			if err != nil {
				if tc.wantErr {
					return
				}
				t.Errorf("%q: extract failed for %q: %v", tc.name, tc.dsn, err)
			} else {
				if tc.wantErr {
					t.Errorf("%q: did not encounter expected error", tc.name)
				}
				if diff := cmp.Diff(config.Params, tc.wantConnectorConfig.Params); diff != "" {
					t.Errorf("%q: connector config mismatch for %q\n%v", tc.name, tc.dsn, diff)
				}
			}
		})
	}
}

func TestParseInstanceType(t *testing.T) {
	tests := []struct {
		input   string
		want    spanner.InstanceType
		wantErr bool
	}{
		{
			input: "CLOUD",
			want:  spanner.CLOUD,
		},
		{
			input: "cloud",
			want:  spanner.CLOUD,
		},
		{
			input: "OMNI",
			want:  spanner.OMNI,
		},
		{
			input: "omni",
			want:  spanner.OMNI,
		},
		{
			input:   "invalid",
			wantErr: true,
		},
	}
	for _, test := range tests {
		t.Run(test.input, func(t *testing.T) {
			got, err := parseInstanceType(test.input)
			if err != nil {
				if test.wantErr {
					return
				}
				t.Fatalf("parseInstanceType(%q) returned unexpected error: %v", test.input, err)
			}
			if test.wantErr {
				t.Fatalf("parseInstanceType(%q) expected error, got nil", test.input)
			}
			if g, w := got, test.want; g != w {
				t.Errorf("parseInstanceType mismatch\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func TestOmniDsn(t *testing.T) {
	tests := []struct {
		name                string
		dsn                 string
		wantConnectorConfig ConnectorConfig
		wantErr             bool
	}{
		{
			name: "omni-type",
			dsn:  "localhost:9010/databases/test-db?type=OMNI",
			wantConnectorConfig: ConnectorConfig{
				Host:     "localhost:9010",
				Project:  "default",
				Instance: "default",
				Database: "test-db",
				Params: map[string]string{
					"type": "OMNI",
				},
			},
		},
		{
			name: "omni-custom-instance",
			dsn:  "localhost:9010/instances/test-instance/databases/test-db?type=omni",
			wantConnectorConfig: ConnectorConfig{
				Host:     "localhost:9010",
				Project:  "default",
				Instance: "test-instance",
				Database: "test-db",
				Params: map[string]string{
					"type": "omni",
				},
			},
		},
		{
			name: "omni-plain-text",
			dsn:  "localhost:9010/databases/test-db?type=OMNI;use_plain_text=true",
			wantConnectorConfig: ConnectorConfig{
				Host:     "localhost:9010",
				Project:  "default",
				Instance: "default",
				Database: "test-db",
				Params: map[string]string{
					"type":           "OMNI",
					"use_plain_text": "true",
				},
			},
		},
		{
			name: "omni-with-tls-certs",
			dsn:  "localhost:9010/databases/test-db?type=OMNI;ca_cert_file=/path/to/ca.crt;client_cert_file=/path/to/client.crt;client_cert_key=/path/to/client.key",
			wantConnectorConfig: ConnectorConfig{
				Host:     "localhost:9010",
				Project:  "default",
				Instance: "default",
				Database: "test-db",
				Params: map[string]string{
					"type":             "OMNI",
					"ca_cert_file":     "/path/to/ca.crt",
					"client_cert_file": "/path/to/client.crt",
					"client_cert_key":  "/path/to/client.key",
				},
			},
		},
		{
			name: "legacy-experimental-host-camel-case",
			dsn:  "localhost:9010/databases/test-db?isExperimentalHost=true",
			wantConnectorConfig: ConnectorConfig{
				Host:     "localhost:9010",
				Project:  "default",
				Instance: "default",
				Database: "test-db",
				Params: map[string]string{
					"isexperimentalhost": "true",
				},
			},
		},
		{
			name:    "absent-host",
			dsn:     "databases/test-db?type=OMNI",
			wantErr: true,
		},
		{
			name:    "invalid-type",
			dsn:     "localhost:9010/databases/test-db?type=INVALID",
			wantErr: true,
		},
		{
			name:    "invalid-is-experimental-host",
			dsn:     "localhost:9010/databases/test-db?is_experimental_host=invalid",
			wantErr: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			config, err := ExtractConnectorConfig(tc.dsn)
			if err != nil {
				if tc.wantErr {
					return
				}
				t.Fatalf("%q: extract failed for %q: %v", tc.name, tc.dsn, err)
			}
			if tc.wantErr {
				t.Fatalf("%q: did not encounter expected error", tc.name)
			}
			if diff := cmp.Diff(config.Params, tc.wantConnectorConfig.Params); diff != "" {
				t.Errorf("%q: connector config mismatch for %q\n%v", tc.name, tc.dsn, diff)
			}
			if g, w := config.Host, tc.wantConnectorConfig.Host; g != w {
				t.Errorf("%q: host mismatch\nGot:  %v\nWant: %v", tc.name, g, w)
			}
			if g, w := config.Project, tc.wantConnectorConfig.Project; g != w {
				t.Errorf("%q: project mismatch\nGot:  %v\nWant: %v", tc.name, g, w)
			}
			if g, w := config.Instance, tc.wantConnectorConfig.Instance; g != w {
				t.Errorf("%q: instance mismatch\nGot:  %v\nWant: %v", tc.name, g, w)
			}
			if g, w := config.Database, tc.wantConnectorConfig.Database; g != w {
				t.Errorf("%q: database mismatch\nGot:  %v\nWant: %v", tc.name, g, w)
			}
		})
	}
}

func TestOmniConnectorConfig(t *testing.T) {
	tests := []struct {
		name                string
		input               string
		wantConnectorConfig ConnectorConfig
		wantSpannerConfig   spanner.ClientConfig
		wantErr             bool
	}{
		{
			name:  "omni-plain-text",
			input: "localhost:9010/databases/test-db?type=OMNI;use_plain_text=true",
			wantConnectorConfig: ConnectorConfig{
				Host:     "localhost:9010",
				Project:  "default",
				Instance: "default",
				Database: "test-db",
				Params: map[string]string{
					"type":           "OMNI",
					"use_plain_text": "true",
				},
			},
			wantSpannerConfig: spanner.ClientConfig{
				//lint:ignore SA1019 Needs a change that is backwards compatible
				SessionPoolConfig:    spanner.DefaultSessionPoolConfig,
				UserAgent:            userAgent,
				Type:                 spanner.OMNI,
				UsePlainText:         true,
				DisableNativeMetrics: true,
			},
		},
		{
			name:  "omni-tls",
			input: "localhost:9010/databases/test-db?type=OMNI;ca_cert_file=/path/to/ca.crt",
			wantConnectorConfig: ConnectorConfig{
				Host:     "localhost:9010",
				Project:  "default",
				Instance: "default",
				Database: "test-db",
				Params: map[string]string{
					"type":         "OMNI",
					"ca_cert_file": "/path/to/ca.crt",
				},
			},
			wantSpannerConfig: spanner.ClientConfig{
				//lint:ignore SA1019 Needs a change that is backwards compatible
				SessionPoolConfig:    spanner.DefaultSessionPoolConfig,
				UserAgent:            userAgent,
				Type:                 spanner.OMNI,
				CaCertificateFile:    "/path/to/ca.crt",
				DisableNativeMetrics: true,
			},
		},
		{
			name:  "omni-mtls",
			input: "localhost:9010/databases/test-db?type=OMNI;ca_cert_file=/path/to/ca.crt;client_cert_file=/path/to/client.crt;client_cert_key=/path/to/client.key",
			wantConnectorConfig: ConnectorConfig{
				Host:     "localhost:9010",
				Project:  "default",
				Instance: "default",
				Database: "test-db",
				Params: map[string]string{
					"type":             "OMNI",
					"ca_cert_file":     "/path/to/ca.crt",
					"client_cert_file": "/path/to/client.crt",
					"client_cert_key":  "/path/to/client.key",
				},
			},
			wantSpannerConfig: spanner.ClientConfig{
				//lint:ignore SA1019 Needs a change that is backwards compatible
				SessionPoolConfig:     spanner.DefaultSessionPoolConfig,
				UserAgent:             userAgent,
				Type:                  spanner.OMNI,
				CaCertificateFile:     "/path/to/ca.crt",
				ClientCertificateFile: "/path/to/client.crt",
				ClientKeyFile:         "/path/to/client.key",
				DisableNativeMetrics:  true,
			},
		},
		{
			name:  "omni-legacy-experimental-host-properties",
			input: "localhost:9010/databases/test-db?is_experimental_host=true;ca_cert_file=/path/to/ca.crt;client_cert_file=/path/to/client.crt;client_cert_key=/path/to/client.key",
			wantConnectorConfig: ConnectorConfig{
				Host:     "localhost:9010",
				Project:  "default",
				Instance: "default",
				Database: "test-db",
				Params: map[string]string{
					"is_experimental_host": "true",
					"ca_cert_file":         "/path/to/ca.crt",
					"client_cert_file":     "/path/to/client.crt",
					"client_cert_key":      "/path/to/client.key",
				},
			},
			wantSpannerConfig: spanner.ClientConfig{
				//lint:ignore SA1019 Needs a change that is backwards compatible
				SessionPoolConfig:     spanner.DefaultSessionPoolConfig,
				UserAgent:             userAgent,
				Type:                  spanner.OMNI,
				CaCertificateFile:     "/path/to/ca.crt",
				ClientCertificateFile: "/path/to/client.crt",
				ClientKeyFile:         "/path/to/client.key",
				DisableNativeMetrics:  true,
			},
		},
		{
			name:  "omni-postgres-dsn",
			input: "postgresql://localhost:5432/databases/test-db?type=omni&sslmode=disable",
			wantConnectorConfig: ConnectorConfig{
				Host:     "localhost:5432",
				Project:  "default",
				Instance: "default",
				Database: "test-db",
				Params: map[string]string{
					"type":         "omni",
					"sslmode":      "disable",
					"useplaintext": "true",
				},
			},
			wantSpannerConfig: spanner.ClientConfig{
				//lint:ignore SA1019 Needs a change that is backwards compatible
				SessionPoolConfig:    spanner.DefaultSessionPoolConfig,
				UserAgent:            userAgent,
				Type:                 spanner.OMNI,
				UsePlainText:         true,
				DisableNativeMetrics: true,
			},
		},
		{
			name:  "cloud-type-noop",
			input: "projects/test-project/instances/test-instance/databases/test-db?type=CLOUD",
			wantConnectorConfig: ConnectorConfig{
				Project:  "test-project",
				Instance: "test-instance",
				Database: "test-db",
				Params: map[string]string{
					"type": "CLOUD",
				},
			},
			wantSpannerConfig: spanner.ClientConfig{
				//lint:ignore SA1019 Needs a change that is backwards compatible
				SessionPoolConfig: spanner.DefaultSessionPoolConfig,
				UserAgent:         userAgent,
				Type:              spanner.CLOUD,
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			config, err := ExtractConnectorConfig(tc.input)
			if err != nil {
				if tc.wantErr {
					return
				}
				t.Fatalf("extract failed for %q: %v", tc.input, err)
			}
			if tc.wantErr {
				t.Fatalf("did not encounter expected error for %q", tc.input)
			}
			if diff := cmp.Diff(config.Params, tc.wantConnectorConfig.Params); diff != "" {
				t.Errorf("connector config params mismatch for %q\n%v", tc.input, diff)
			}
			conn, err := newOrCachedConnector(&Driver{connectors: make(map[string]*connector)}, tc.input)
			if err != nil {
				t.Fatalf("failed to get connector for %q: %v", tc.input, err)
			}
			//lint:ignore SA1019 Needs a change that is backwards compatible
			if diff := cmp.Diff(conn.spannerClientConfig, tc.wantSpannerConfig, cmpopts.IgnoreUnexported(spanner.ClientConfig{}, spanner.SessionPoolConfig{}, spanner.InactiveTransactionRemovalOptions{}, spannerpb.ExecuteSqlRequest_QueryOptions{}, spanner.TransactionOptions{})); diff != "" {
				t.Errorf("connector Spanner client config mismatch for %q\n%v", tc.input, diff)
			}
			actualConfig := conn.connectorConfig
			if diff := cmp.Diff(actualConfig, tc.wantConnectorConfig, cmp.AllowUnexported(ConnectorConfig{})); diff != "" {
				t.Errorf("actual connector config mismatch for %q\n%v", tc.input, diff)
			}
		})
	}
}

func TestOmniConfigurator(t *testing.T) {
	t.Run("configurator mutating Type fails fast", func(t *testing.T) {
		cfg := ConnectorConfig{
			Host:     "localhost:9010",
			Database: "test-db",
			Configurator: func(config *spanner.ClientConfig, opts *[]option.ClientOption) {
				config.Type = spanner.OMNI
			},
		}
		_, err := createConnector(&Driver{}, cfg)
		if g, w := spanner.ErrCode(err), codes.InvalidArgument; g != w {
			t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
		}
	})

	t.Run("configurator overrides DSN type=OMNI defaults", func(t *testing.T) {
		cfg, err := ExtractConnectorConfig("localhost:9010/databases/test-db?type=OMNI;use_plain_text=true")
		if err != nil {
			t.Fatalf("ExtractConnectorConfig failed: %v", err)
		}
		cfg.Configurator = func(config *spanner.ClientConfig, opts *[]option.ClientOption) {
			config.UsePlainText = false
			config.CaCertificateFile = "/custom/ca.crt"
			config.DisableNativeMetrics = false
		}
		c, err := createConnector(&Driver{}, cfg)
		if err != nil {
			t.Fatalf("createConnector failed: %v", err)
		}
		if g, w := c.spannerClientConfig.Type, spanner.OMNI; g != w {
			t.Errorf("Type mismatch\nGot:  %v\nWant: %v", g, w)
		}
		if g, w := c.spannerClientConfig.UsePlainText, false; g != w {
			t.Errorf("UsePlainText mismatch\nGot:  %v\nWant: %v", g, w)
		}
		if g, w := c.spannerClientConfig.CaCertificateFile, "/custom/ca.crt"; g != w {
			t.Errorf("CaCertificateFile mismatch\nGot:  %v\nWant: %v", g, w)
		}
		if g, w := c.spannerClientConfig.DisableNativeMetrics, false; g != w {
			t.Errorf("DisableNativeMetrics mismatch\nGot:  %v\nWant: %v", g, w)
		}
		if g, w := c.connectorConfig.Project, omniDefaultProject; g != w {
			t.Errorf("Project mismatch\nGot:  %v\nWant: %v", g, w)
		}
		if g, w := c.connectorConfig.Instance, omniDefaultInstance; g != w {
			t.Errorf("Instance mismatch\nGot:  %v\nWant: %v", g, w)
		}
	})
}

func TestParseBeginTransactionOption(t *testing.T) {
	tests := []struct {
		input   string
		want    spanner.BeginTransactionOption
		wantErr bool
	}{
		{
			input: "DefaultBeginTransaction",
			want:  spanner.DefaultBeginTransaction,
		},
		{
			input: "InlinedBeginTransaction",
			want:  spanner.InlinedBeginTransaction,
		},
		{
			input: "ExplicitBeginTransaction",
			want:  spanner.ExplicitBeginTransaction,
		},
		{
			input:   "invalid",
			wantErr: true,
		},
	}
	for i, test := range tests {
		t.Run(test.input, func(t *testing.T) {
			val, err := parseBeginTransactionOption(test.input)
			if (err != nil) != test.wantErr {
				t.Errorf("%d: parseBeginTransactionOption(%q) error = %v, wantErr %v", i, test.input, err, test.wantErr)
			}
			if g, w := val, test.want; g != w {
				t.Errorf("%d: parseBeginTransactionOption(%q) mismatch\nGot:  %v\nWant: %v", i, test.input, g, w)
			}
		})
	}
}

func TestToProtoIsolationLevel(t *testing.T) {
	tests := []struct {
		input   sql.IsolationLevel
		want    spannerpb.TransactionOptions_IsolationLevel
		wantErr bool
	}{
		{
			input: sql.LevelSerializable,
			want:  spannerpb.TransactionOptions_SERIALIZABLE,
		},
		{
			input: sql.LevelRepeatableRead,
			want:  spannerpb.TransactionOptions_REPEATABLE_READ,
		},
		{
			input: sql.LevelSnapshot,
			want:  spannerpb.TransactionOptions_REPEATABLE_READ,
		},
		{
			input: sql.LevelDefault,
			want:  spannerpb.TransactionOptions_ISOLATION_LEVEL_UNSPECIFIED,
		},
		{
			input:   sql.LevelReadUncommitted,
			wantErr: true,
		},
		{
			input:   sql.LevelReadCommitted,
			wantErr: true,
		},
		{
			input:   sql.LevelWriteCommitted,
			wantErr: true,
		},
		{
			input:   sql.LevelLinearizable,
			wantErr: true,
		},
		{
			input:   sql.IsolationLevel(1000),
			wantErr: true,
		},
	}
	for i, test := range tests {
		g, err := toProtoIsolationLevel(test.input)
		if test.wantErr && err == nil {
			t.Errorf("test %d: expected error for input %v, got none", i, test.input)
		} else if !test.wantErr && err != nil {
			t.Errorf("test %d: unexpected error for input %v: %v", i, test.input, err)
		} else if g != test.want {
			t.Errorf("test %d:\n Got: %v\nWant: %v", i, g, test.want)
		}
	}
}

func TestParseIsolationLevel(t *testing.T) {
	tests := []struct {
		input   string
		want    sql.IsolationLevel
		wantErr bool
	}{
		{
			input: "default",
			want:  sql.LevelDefault,
		},
		{
			input: " DEFAULT   ",
			want:  sql.LevelDefault,
		},
		{
			input: "read uncommitted",
			want:  sql.LevelReadUncommitted,
		},
		{
			input: "readuncommitted",
			want:  sql.LevelReadUncommitted,
		},
		{
			input: "read_uncommitted",
			want:  sql.LevelReadUncommitted,
		},
		{
			input: "  read_uncommitted\n",
			want:  sql.LevelReadUncommitted,
		},
		{
			input: "read committed",
			want:  sql.LevelReadCommitted,
		},
		{
			input: "readcommitted",
			want:  sql.LevelReadCommitted,
		},
		{
			input: "read_committed",
			want:  sql.LevelReadCommitted,
		},
		{
			input: "write committed",
			want:  sql.LevelWriteCommitted,
		},
		{
			input: "writecommitted",
			want:  sql.LevelWriteCommitted,
		},
		{
			input: "write_committed",
			want:  sql.LevelWriteCommitted,
		},
		{
			input: "repeatable read",
			want:  sql.LevelRepeatableRead,
		},
		{
			input: "repeatableread",
			want:  sql.LevelRepeatableRead,
		},
		{
			input: "repeatable_read",
			want:  sql.LevelRepeatableRead,
		},
		{
			input: "  \n repeatable read \t",
			want:  sql.LevelRepeatableRead,
		},
		{
			input: "  repeatableread    ",
			want:  sql.LevelRepeatableRead,
		},
		{
			input: "   repeatable_read  ",
			want:  sql.LevelRepeatableRead,
		},
		{
			input: "snapshot",
			want:  sql.LevelSnapshot,
		},
		{
			input: "serializable",
			want:  sql.LevelSerializable,
		},
		{
			input: "linearizable",
			want:  sql.LevelLinearizable,
		},
		{
			input:   "read serializable",
			wantErr: true,
		},
		{
			input:   "",
			wantErr: true,
		},
		{
			input:   "read-committed",
			wantErr: true,
		},
	}
	for _, tc := range tests {
		level, err := parseIsolationLevel(tc.input)
		if tc.wantErr && err == nil {
			t.Errorf("parseIsolationLevel(%q): expected error", tc.input)
		} else if !tc.wantErr && err != nil {
			t.Errorf("parseIsolationLevel(%q): unexpected error: %v", tc.input, err)
		} else if level != tc.want {
			t.Errorf("parseIsolationLevel(%q): got %v, want %v", tc.input, level, tc.want)
		}
	}
}

func ExampleCreateConnector() {
	connectorConfig := ConnectorConfig{
		Project:  "my-project",
		Instance: "my-instance",
		Database: "my-database",

		Configurator: func(config *spanner.ClientConfig, opts *[]option.ClientOption) {
			config.DisableRouteToLeader = true
		},
	}
	c, err := CreateConnector(connectorConfig)
	if err != nil {
		fmt.Println(err)
		return
	}
	db := sql.OpenDB(c)
	// Use the database ...

	defer silentClose(db)
}

func TestConnection_Reset(t *testing.T) {
	txClosed := false
	c := conn{
		logger: noopLogger,
		connector: &connector{
			connectorConfig: ConnectorConfig{},
		},
		state: createInitialConnectionState(connectionstate.TypeTransactional, map[string]connectionstate.ConnectionPropertyValue{
			propertyCommitResponse.Key(): propertyCommitResponse.CreateTypedInitialValue(nil),
		}),
		batch: &batch{tp: parser.BatchTypeDml},
		tx: &delegatingTransaction{contextTransaction: &readOnlyTransaction{
			logger: noopLogger,
			close: func(_ txResult) {
				txClosed = true
			},
		}},
	}

	c.setCommitResponse(&spanner.CommitResponse{})
	if err := c.SetReadOnlyStaleness(spanner.ExactStaleness(time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := c.ResetSession(context.Background()); err != nil {
		t.Fatalf("failed to reset session: %v", err)
	}
	if !cmp.Equal(c.ReadOnlyStaleness(), spanner.TimestampBound{}, cmp.AllowUnexported(spanner.TimestampBound{})) {
		t.Error("failed to reset read-only staleness")
	}
	if c.inBatch() {
		t.Error("failed to clear batch")
	}
	if _, err := c.CommitResponse(); err == nil {
		t.Errorf("failed to clear commit response")
	}
	if !txClosed {
		t.Error("failed to close transaction")
	}
}

func TestConnection_NoNestedTransactions(t *testing.T) {
	c := conn{
		logger: noopLogger,
		state:  createInitialConnectionState(connectionstate.TypeTransactional, map[string]connectionstate.ConnectionPropertyValue{}),
		tx:     &delegatingTransaction{},
	}
	_, err := c.BeginTx(context.Background(), driver.TxOptions{})
	if err == nil {
		t.Errorf("unexpected nil error for BeginTx call")
	}
}

func TestConn_AbortBatch(t *testing.T) {
	c := &conn{logger: noopLogger, state: createInitialConnectionState(connectionstate.TypeTransactional, map[string]connectionstate.ConnectionPropertyValue{})}
	if err := c.StartBatchDDL(); err != nil {
		t.Fatalf("failed to start DDL batch: %v", err)
	}
	if !c.InDDLBatch() {
		t.Fatal("connection did not start DDL batch")
	}
	if err := c.AbortBatch(); err != nil {
		t.Fatalf("failed to abort DDL batch: %v", err)
	}
	if c.InDDLBatch() {
		t.Fatal("connection did not abort DDL batch")
	}

	if err := c.StartBatchDML(); err != nil {
		t.Fatalf("failed to start DML batch: %v", err)
	}
	if !c.InDMLBatch() {
		t.Fatal("connection did not start DML batch")
	}
	if err := c.AbortBatch(); err != nil {
		t.Fatalf("failed to abort DML batch: %v", err)
	}
	if c.InDMLBatch() {
		t.Fatal("connection did not abort DML batch")
	}
}

func TestConn_StartBatchDdl(t *testing.T) {
	for _, test := range []struct {
		name    string
		c       *conn
		wantErr bool
	}{
		{"Default", &conn{logger: noopLogger, state: createInitialConnectionState(connectionstate.TypeTransactional, map[string]connectionstate.ConnectionPropertyValue{})}, false},
		{"In DDL batch", &conn{logger: noopLogger, batch: &batch{tp: parser.BatchTypeDdl}, state: createInitialConnectionState(connectionstate.TypeTransactional, map[string]connectionstate.ConnectionPropertyValue{})}, true},
		{"In DML batch", &conn{logger: noopLogger, batch: &batch{tp: parser.BatchTypeDml}, state: createInitialConnectionState(connectionstate.TypeTransactional, map[string]connectionstate.ConnectionPropertyValue{})}, true},
		{"In read/write transaction", &conn{logger: noopLogger, tx: &delegatingTransaction{contextTransaction: &readWriteTransaction{}}, state: createInitialConnectionState(connectionstate.TypeTransactional, map[string]connectionstate.ConnectionPropertyValue{})}, true},
		{"In read-only transaction", &conn{logger: noopLogger, tx: &delegatingTransaction{contextTransaction: &readOnlyTransaction{}}, state: createInitialConnectionState(connectionstate.TypeTransactional, map[string]connectionstate.ConnectionPropertyValue{})}, true},
		{"In read/write transaction with a DML batch", &conn{logger: noopLogger, tx: &delegatingTransaction{contextTransaction: &readWriteTransaction{batch: &batch{tp: parser.BatchTypeDml}}}, state: createInitialConnectionState(connectionstate.TypeTransactional, map[string]connectionstate.ConnectionPropertyValue{})}, true},
	} {
		err := test.c.StartBatchDDL()
		if test.wantErr {
			if err == nil {
				t.Fatalf("%s: no error returned for StartDdlBatch: %v", test.name, err)
			}
		} else {
			if err != nil {
				t.Fatalf("%s: failed to start DDL batch: %v", test.name, err)
			}
			if !test.c.InDDLBatch() {
				t.Fatalf("%s: connection did not start DDL batch", test.name)
			}
		}
	}
}

func TestConn_StartBatchDml(t *testing.T) {
	for _, test := range []struct {
		name    string
		c       *conn
		wantErr bool
	}{
		{"Default", &conn{logger: noopLogger, state: createInitialConnectionState(connectionstate.TypeTransactional, map[string]connectionstate.ConnectionPropertyValue{})}, false},
		{"In DDL batch", &conn{logger: noopLogger, state: createInitialConnectionState(connectionstate.TypeTransactional, map[string]connectionstate.ConnectionPropertyValue{}), batch: &batch{tp: parser.BatchTypeDdl}}, true},
		{"In DML batch", &conn{logger: noopLogger, state: createInitialConnectionState(connectionstate.TypeTransactional, map[string]connectionstate.ConnectionPropertyValue{}), batch: &batch{tp: parser.BatchTypeDml}}, true},
		{"In read/write transaction", &conn{logger: noopLogger, state: createInitialConnectionState(connectionstate.TypeTransactional, map[string]connectionstate.ConnectionPropertyValue{}), tx: &delegatingTransaction{contextTransaction: &readWriteTransaction{logger: noopLogger}}}, false},
		{"In read-only transaction", &conn{logger: noopLogger, state: createInitialConnectionState(connectionstate.TypeTransactional, map[string]connectionstate.ConnectionPropertyValue{}), tx: &delegatingTransaction{contextTransaction: &readOnlyTransaction{logger: noopLogger}}}, true},
		{"In read/write transaction with a DML batch", &conn{logger: noopLogger, state: createInitialConnectionState(connectionstate.TypeTransactional, map[string]connectionstate.ConnectionPropertyValue{}), tx: &delegatingTransaction{contextTransaction: &readWriteTransaction{logger: noopLogger, batch: &batch{tp: parser.BatchTypeDml}}}}, true},
	} {
		err := test.c.StartBatchDML()
		if test.wantErr {
			if err == nil {
				t.Fatalf("%s: no error returned for StartDmlBatch: %v", test.name, err)
			}
		} else {
			if err != nil {
				t.Fatalf("%s: failed to start DML batch: %v", test.name, err)
			}
			if !test.c.InDMLBatch() {
				t.Fatalf("%s: connection did not start DML batch", test.name)
			}
		}
	}
}

func TestConn_NonDdlStatementsInDdlBatch(t *testing.T) {
	p, err := parser.NewStatementParser(databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL, 1000)
	if err != nil {
		t.Fatal(err)
	}
	c := &conn{
		parser: p,
		logger: noopLogger,
		state:  createInitialConnectionState(connectionstate.TypeNonTransactional, map[string]connectionstate.ConnectionPropertyValue{}),
		batch:  &batch{tp: parser.BatchTypeDdl},
		execSingleQuery: func(ctx context.Context, c *spanner.Client, statement spanner.Statement, statementInfo *parser.StatementInfo, tb spanner.TimestampBound, options *ExecOptions) *spanner.RowIterator {
			return &spanner.RowIterator{}
		},
		execSingleDMLTransactional: func(ctx context.Context, c *spanner.Client, statement spanner.Statement, statementInfo *parser.StatementInfo, options *ExecOptions) (*result, *spanner.CommitResponse, error) {
			return &result{}, &spanner.CommitResponse{}, nil
		},
		execSingleDMLPartitioned: func(ctx context.Context, c *spanner.Client, statement spanner.Statement, options *ExecOptions) (int64, error) {
			return 0, nil
		},
	}
	ctx := context.Background()

	// Starting a transaction while in a DDL batch is not allowed.
	if _, err := c.BeginTx(ctx, driver.TxOptions{}); err == nil {
		t.Fatal("missing error for BeginTx")
	}
	// Starting a DML batch while in a DDL batch is not allowed.
	if err := c.StartBatchDML(); err == nil {
		t.Fatalf("missing error for StartBatchDML")
	}

	// Executing a single DML or query during a DDL batch is allowed.
	if _, err := c.ExecContext(ctx, "INSERT INTO Foo (Id, Value) VALUES (1, 'One')", []driver.NamedValue{}); err != nil {
		t.Fatalf("executing DML statement failed: %v", err)
	}
	if _, err := c.QueryContext(ctx, "SELECT * FROM Foo", []driver.NamedValue{}); err != nil {
		t.Fatalf("executing query failed: %v", err)
	}
}

func TestConn_NonDmlStatementsInDmlBatch(t *testing.T) {
	p, err := parser.NewStatementParser(databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL, 1000)
	if err != nil {
		t.Fatal(err)
	}
	c := &conn{
		parser: p,
		logger: noopLogger,
		state:  createInitialConnectionState(connectionstate.TypeNonTransactional, map[string]connectionstate.ConnectionPropertyValue{}),
		batch:  &batch{tp: parser.BatchTypeDml},
		execSingleQuery: func(ctx context.Context, c *spanner.Client, statement spanner.Statement, statementInfo *parser.StatementInfo, tb spanner.TimestampBound, options *ExecOptions) *spanner.RowIterator {
			return &spanner.RowIterator{}
		},
		execSingleDMLTransactional: func(ctx context.Context, c *spanner.Client, statement spanner.Statement, statementInfo *parser.StatementInfo, options *ExecOptions) (*result, *spanner.CommitResponse, error) {
			return &result{}, &spanner.CommitResponse{}, nil
		},
		execSingleDMLPartitioned: func(ctx context.Context, c *spanner.Client, statement spanner.Statement, options *ExecOptions) (int64, error) {
			return 0, nil
		},
	}
	ctx := context.Background()

	// Starting a transaction while in a DML batch is not allowed.
	if _, err := c.BeginTx(ctx, driver.TxOptions{}); err == nil {
		t.Fatal("missing error for BeginTx")
	}
	// Starting a DDL batch while in a DML batch is not allowed.
	if err := c.StartBatchDDL(); err == nil {
		t.Fatal("missing error for StartBatchDDL")
	}
	// Executing a single DDL statement during a DML batch is not allowed.
	if _, err := c.ExecContext(ctx, "CREATE TABLE Foo", []driver.NamedValue{}); err == nil {
		t.Fatal("missing error for DDL statement")
	}

	// Executing a single query during a DML batch is allowed.
	if _, err := c.QueryContext(ctx, "SELECT * FROM Foo", []driver.NamedValue{}); err != nil {
		t.Fatalf("executing query failed: %v", err)
	}
}

func TestConn_GetBatchedStatements(t *testing.T) {
	t.Parallel()

	p, err := parser.NewStatementParser(databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL, 1000)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	c := &conn{logger: noopLogger, parser: p, state: createInitialConnectionState(connectionstate.TypeNonTransactional, map[string]connectionstate.ConnectionPropertyValue{})}
	if !reflect.DeepEqual(c.GetBatchedStatements(), []spanner.Statement{}) {
		t.Fatal("conn should return an empty slice when no batch is active")
	}
	if err := c.StartBatchDDL(); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(c.GetBatchedStatements(), []spanner.Statement{}) {
		t.Fatal("conn should return an empty slice when a batch contains no statements")
	}
	if _, err := c.ExecContext(ctx, "create table table1", []driver.NamedValue{}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ExecContext(ctx, "create table table2", []driver.NamedValue{}); err != nil {
		t.Fatal(err)
	}
	batchedStatements := c.GetBatchedStatements()
	if !reflect.DeepEqual([]spanner.Statement{
		{SQL: "create table table1", Params: map[string]interface{}{}},
		{SQL: "create table table2", Params: map[string]interface{}{}},
	}, batchedStatements) {
		t.Errorf("unexpected batched statements: %v", batchedStatements)
	}

	// Changing the returned slice does not change the batched statements.
	batchedStatements[0] = spanner.Statement{SQL: "drop table table1"}
	batchedStatements2 := c.GetBatchedStatements()
	if !reflect.DeepEqual([]spanner.Statement{
		{SQL: "create table table1", Params: map[string]interface{}{}},
		{SQL: "create table table2", Params: map[string]interface{}{}},
	}, batchedStatements2) {
		t.Errorf("unexpected batched statements: %v", batchedStatements2)
	}

	if err := c.AbortBatch(); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(c.GetBatchedStatements(), []spanner.Statement{}) {
		t.Fatal("conn should return an empty slice when no batch is active")
	}
}

func TestConn_GetCommitResponseAfterAutocommitDml(t *testing.T) {
	p, err := parser.NewStatementParser(databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL, 1000)
	if err != nil {
		t.Fatal(err)
	}
	want := &spanner.CommitResponse{CommitTs: time.Now()}
	c := &conn{
		parser: p,
		logger: noopLogger,
		state:  createInitialConnectionState(connectionstate.TypeNonTransactional, map[string]connectionstate.ConnectionPropertyValue{}),
		execSingleQuery: func(ctx context.Context, c *spanner.Client, statement spanner.Statement, statementInfo *parser.StatementInfo, tb spanner.TimestampBound, options *ExecOptions) *spanner.RowIterator {
			return &spanner.RowIterator{}
		},
		execSingleDMLTransactional: func(ctx context.Context, c *spanner.Client, statement spanner.Statement, statementInfo *parser.StatementInfo, options *ExecOptions) (*result, *spanner.CommitResponse, error) {
			return &result{}, want, nil
		},
		execSingleDMLPartitioned: func(ctx context.Context, c *spanner.Client, statement spanner.Statement, options *ExecOptions) (int64, error) {
			return 0, nil
		},
	}
	ctx := context.Background()
	if _, err := c.ExecContext(ctx, "UPDATE FOO SET BAR=1 WHERE TRUE", []driver.NamedValue{}); err != nil {
		t.Fatalf("failed to execute DML statement: %v", err)
	}
	got, err := c.CommitTimestamp()
	if err != nil {
		t.Fatalf("failed to get commit timestamp: %v", err)
	}
	if !cmp.Equal(want.CommitTs, got) {
		t.Fatalf("commit timestamp mismatch\n Got: %v\nWant: %v", got, want)
	}
	gotResp, err := c.CommitResponse()
	if err != nil {
		t.Fatalf("failed to get commit response: %v", err)
	}
	if !cmp.Equal(want, gotResp) {
		t.Fatalf("commit response mismatch\n Got: %v\nWant: %v", gotResp, want)
	}
}

func TestConn_GetCommitResponseAfterAutocommitQuery(t *testing.T) {
	p, err := parser.NewStatementParser(databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL, 1000)
	if err != nil {
		t.Fatal(err)
	}
	c := &conn{
		parser: p,
		logger: noopLogger,
		state:  createInitialConnectionState(connectionstate.TypeTransactional, map[string]connectionstate.ConnectionPropertyValue{}),
		execSingleQuery: func(ctx context.Context, c *spanner.Client, statement spanner.Statement, statementInfo *parser.StatementInfo, tb spanner.TimestampBound, options *ExecOptions) *spanner.RowIterator {
			return &spanner.RowIterator{}
		},
		execSingleDMLTransactional: func(ctx context.Context, c *spanner.Client, statement spanner.Statement, statementInfo *parser.StatementInfo, options *ExecOptions) (*result, *spanner.CommitResponse, error) {
			return &result{}, &spanner.CommitResponse{}, nil
		},
		execSingleDMLPartitioned: func(ctx context.Context, c *spanner.Client, statement spanner.Statement, options *ExecOptions) (int64, error) {
			return 0, nil
		},
	}
	ctx := context.Background()
	if _, err := c.QueryContext(ctx, "SELECT * FROM Foo", []driver.NamedValue{}); err != nil {
		t.Fatalf("failed to execute query: %v", err)
	}
	_, err = c.CommitTimestamp()
	if g, w := spanner.ErrCode(err), codes.FailedPrecondition; g != w {
		t.Fatalf("error code mismatch\n Got: %v\nWant: %v", g, w)
	}
	_, err = c.CommitResponse()
	if g, w := spanner.ErrCode(err), codes.FailedPrecondition; g != w {
		t.Fatalf("error code mismatch\n Got: %v\nWant: %v", g, w)
	}
}

func TestConn_CheckNamedValue(t *testing.T) {
	c := &conn{logger: noopLogger}

	type Person struct {
		Name string
		Age  int64
	}

	var testNil *ValuerNil

	tests := []struct {
		in   any
		want any
	}{
		// basic types should stay unchanged
		{in: int64(256), want: int64(256)},
		// driver.Valuer types should call .Value func
		{in: &ValuerPerson{Name: "hello", Age: 123}, want: "hello"},
		// structs should be sent to spanner
		{in: &Person{Name: "hello", Age: 123}, want: &Person{Name: "hello", Age: 123}},
		// nil pointer of type that implements driver.Valuer via value receiver should use nil
		{in: testNil, want: nil},
		// net.IP reflects to []byte. Allow model structs to have fields with
		// types that reflect to types supported by spanner.
		{in: net.IPv6loopback, want: []byte(net.IPv6loopback)},
		// Similarly, time.Duration is just an int64.
		{in: time.Duration(1), want: int64(time.Duration(1))},
	}

	for _, test := range tests {
		value := &driver.NamedValue{
			Ordinal: 1,
			Value:   test.in,
		}

		err := c.CheckNamedValue(value)
		if err != nil {
			t.Errorf("expected no error, got: %v", err)
			continue
		}

		if diff := cmp.Diff(test.want, value.Value); diff != "" {
			t.Errorf("wrong result, got %#v expected %#v:\n%v", value.Value, test.want, diff)
		}
	}
}

func TestConnectorConfigJson(t *testing.T) {
	_, err := json.Marshal(ConnectorConfig{})
	if err != nil {
		t.Fatalf("failed to marshal ConnectorConfig: %v", err)
	}
}

// ValuerPerson implements driver.Valuer
type ValuerPerson struct {
	Name string
	Age  int64
}

// Value implements conversion func for database.
func (p *ValuerPerson) Value() (driver.Value, error) {
	return p.Name, nil
}

// ValuerNil implements driver.Valuer
type ValuerNil struct {
	Name string
}

// Value implements conversion func for database. It explicitly implements driver.Valuer via a value receiver to
// test the driver for its ability to handle nil pointers to structs that implement driver.Valuer via value receivers
func (v ValuerNil) Value() (driver.Value, error) {
	return v.Name, nil
}

func TestConnectionStateTypeInitialization(t *testing.T) {
	dsn := "projects/p/instances/i/databases/d?connection_state_type=TRANSACTIONAL"
	config, err := ExtractConnectorConfig(dsn)
	if err != nil {
		t.Fatalf("ExtractConnectorConfig failed: %v", err)
	}

	c, err := createConnector(&Driver{}, config)
	if err != nil {
		t.Fatalf("createConnector failed: %v", err)
	}

	if c.connectorConfig.ConnectionStateType != connectionstate.TypeTransactional {
		t.Errorf("ConnectionStateType mismatch. Got: %v, Want: %v", c.connectorConfig.ConnectionStateType, connectionstate.TypeTransactional)
	}
}

func TestIsMissingDefaultSequenceKindError(t *testing.T) {
	err := fmt.Errorf("rpc error: code = InvalidArgument desc = The sequence kind of an identity column id is not specified. Please specify the sequence kind explicitly or set the database option `default_sequence_kind`.")
	if !isMissingDefaultSequenceKindError(err) {
		t.Errorf("isMissingDefaultSequenceKindError returned false for: %v", err)
	}

	errNoQuotes := fmt.Errorf("rpc error: code = InvalidArgument desc = The sequence kind of an identity column id is not specified. Please specify the sequence kind explicitly or set the database option default_sequence_kind.")
	if !isMissingDefaultSequenceKindError(errNoQuotes) {
		t.Errorf("isMissingDefaultSequenceKindError returned false for: %v", errNoQuotes)
	}
}

func isCanceled(err error) bool {
	return errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled
}

func isDeadlineExceeded(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded
}

func TestNewOrCachedConnector_ConcurrentSameDSN(t *testing.T) {
	t.Parallel()

	driverInstance := &Driver{
		connectors:          make(map[string]*connector),
		connectorUsageCount: make(map[string]int),
	}
	dsn := "projects/test-project/instances/test-instance/databases/test-database"
	cacheKey := dsnCacheKey(dsn)
	concurrentCalls := 50

	// Use a creation barrier to guarantee that goroutine 0 pauses inside
	// singleflight.Do while the other 49 goroutines queue up on the same in-flight call.
	creationStarted := make(chan struct{})
	unblockCreation := make(chan struct{})
	var barrierOnce sync.Once
	driverInstance.connectorCreationBarrier = func() {
		barrierOnce.Do(func() {
			close(creationStarted)
			<-unblockCreation
		})
	}

	var waitGroup sync.WaitGroup
	connectors := make([]*connector, concurrentCalls)
	callErrors := make([]error, concurrentCalls)

	// Launch goroutine 0, which enters singleflight.Do and pauses at the barrier.
	waitGroup.Add(1)
	go func() {
		defer waitGroup.Done()
		createdConnector, err := newOrCachedConnector(driverInstance, dsn)
		connectors[0] = createdConnector
		callErrors[0] = err
	}()

	// Wait until goroutine 0 is demonstrably executing singleflight.Do.
	<-creationStarted

	// Launch the remaining 49 goroutines while goroutine 0 is held in-flight.
	for i := 1; i < concurrentCalls; i++ {
		waitGroup.Add(1)
		go func(index int) {
			defer waitGroup.Done()
			createdConnector, err := newOrCachedConnector(driverInstance, dsn)
			connectors[index] = createdConnector
			callErrors[index] = err
		}(i)
	}

	// Release goroutine 0 to complete connector creation.
	close(unblockCreation)
	waitGroup.Wait()

	for index := 0; index < concurrentCalls; index++ {
		if callErrors[index] != nil {
			t.Fatalf("unexpected error for call %d: %v", index, callErrors[index])
		}
		if connectors[index] == nil {
			t.Fatalf("expected non-nil connector for call %d", index)
		}
	}

	firstConnector := connectors[0]
	for index := 1; index < concurrentCalls; index++ {
		if g, w := connectors[index], firstConnector; g != w {
			t.Errorf("connector pointer mismatch at index %d\nGot:  %p\nWant: %p", index, g, w)
		}
	}

	driverInstance.mu.Lock()
	usageCount := driverInstance.connectorUsageCount[cacheKey]
	registeredConnector := driverInstance.connectors[cacheKey]
	driverInstance.mu.Unlock()

	if g, w := usageCount, concurrentCalls; g != w {
		t.Errorf("usage count mismatch\nGot:  %d\nWant: %d", g, w)
	}
	if g, w := registeredConnector, firstConnector; g != w {
		t.Errorf("registered connector mismatch\nGot:  %p\nWant: %p", g, w)
	}

	// Concurrently close all connectors.
	for i := 0; i < concurrentCalls; i++ {
		waitGroup.Add(1)
		go func(index int) {
			defer waitGroup.Done()
			_ = connectors[index].Close()
		}(i)
	}
	waitGroup.Wait()

	driverInstance.mu.Lock()
	finalUsageCount, hasUsageCount := driverInstance.connectorUsageCount[cacheKey]
	_, hasConnector := driverInstance.connectors[cacheKey]
	driverInstance.mu.Unlock()

	if hasUsageCount {
		t.Errorf("expected usage count to be deleted from map, but found count: %d", finalUsageCount)
	}
	if hasConnector {
		t.Errorf("expected connector to be deleted from map after all closes")
	}
}

func TestNewOrCachedConnector_ConcurrentDistinctDSNs(t *testing.T) {
	t.Parallel()

	driverInstance := &Driver{
		connectors:          make(map[string]*connector),
		connectorUsageCount: make(map[string]int),
	}
	concurrentCalls := 30

	var waitGroup sync.WaitGroup
	connectors := make([]*connector, concurrentCalls)
	callErrors := make([]error, concurrentCalls)
	dsns := make([]string, concurrentCalls)

	for i := 0; i < concurrentCalls; i++ {
		dsns[i] = fmt.Sprintf("projects/test-project/instances/test-instance/databases/database-%d", i)
		waitGroup.Add(1)
		go func(index int) {
			defer waitGroup.Done()
			createdConnector, err := newOrCachedConnector(driverInstance, dsns[index])
			connectors[index] = createdConnector
			callErrors[index] = err
		}(i)
	}
	waitGroup.Wait()

	for index := 0; index < concurrentCalls; index++ {
		if callErrors[index] != nil {
			t.Fatalf("unexpected error for distinct DSN %d: %v", index, callErrors[index])
		}
		if connectors[index] == nil {
			t.Fatalf("expected non-nil connector for distinct DSN %d", index)
		}
	}

	driverInstance.mu.Lock()
	totalRegistered := len(driverInstance.connectors)
	totalUsageEntries := len(driverInstance.connectorUsageCount)
	driverInstance.mu.Unlock()

	if g, w := totalRegistered, concurrentCalls; g != w {
		t.Errorf("total registered connectors mismatch\nGot:  %d\nWant: %d", g, w)
	}
	if g, w := totalUsageEntries, concurrentCalls; g != w {
		t.Errorf("total usage count entries mismatch\nGot:  %d\nWant: %d", g, w)
	}

	// Concurrently close all connectors.
	for i := 0; i < concurrentCalls; i++ {
		waitGroup.Add(1)
		go func(index int) {
			defer waitGroup.Done()
			_ = connectors[index].Close()
		}(i)
	}
	waitGroup.Wait()

	driverInstance.mu.Lock()
	remainingRegistered := len(driverInstance.connectors)
	remainingUsage := len(driverInstance.connectorUsageCount)
	driverInstance.mu.Unlock()

	if g, w := remainingRegistered, 0; g != w {
		t.Errorf("remaining registered connectors mismatch\nGot:  %d\nWant: %d", g, w)
	}
	if g, w := remainingUsage, 0; g != w {
		t.Errorf("remaining usage count entries mismatch\nGot:  %d\nWant: %d", g, w)
	}
}

func TestNewOrCachedConnector_InvalidDSN(t *testing.T) {
	t.Parallel()

	driverInstance := &Driver{
		connectors:          make(map[string]*connector),
		connectorUsageCount: make(map[string]int),
	}
	_, err := newOrCachedConnector(driverInstance, "invalid-dsn")
	if err == nil {
		t.Fatalf("expected error for invalid DSN, got nil")
	}
}

func TestNewOrCachedConnector_NilMapsInitialization(t *testing.T) {
	t.Parallel()

	// Initializing with nil maps should safely initialize connectors and usage count maps.
	driverInstance := &Driver{}
	dsn := "projects/test-project/instances/test-instance/databases/test-database"
	createdConnector, err := newOrCachedConnector(driverInstance, dsn)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if createdConnector == nil {
		t.Fatalf("expected non-nil connector")
	}
	_ = createdConnector.Close()
}

func TestNewOrCachedConnector_InFlightCacheHit(t *testing.T) {
	t.Parallel()

	driverInstance := &Driver{}
	dsn := "projects/test-project/instances/test-instance/databases/test-database"

	unblockBarrier := make(chan struct{})
	barrierHit := make(chan struct{})
	var barrierOnce sync.Once

	driverInstance.connectorCreationBarrier = func() {
		barrierOnce.Do(func() {
			close(barrierHit)
			<-unblockBarrier
		})
	}

	var waitGroup sync.WaitGroup
	var firstConnector, secondConnector *connector
	var firstError, secondError error

	waitGroup.Add(1)
	go func() {
		defer waitGroup.Done()
		firstConnector, firstError = newOrCachedConnector(driverInstance, dsn)
	}()

	// Wait for goroutine 1 to be inside singleflight.Do at the barrier.
	<-barrierHit

	// Populate cache while goroutine 1 is at the barrier.
	cacheKey := dsnCacheKey(dsn)
	dummyConnector := &connector{cacheKey: cacheKey, driver: driverInstance}
	driverInstance.mu.Lock()
	driverInstance.connectors[cacheKey] = dummyConnector
	driverInstance.connectorUsageCount[cacheKey] = 1
	driverInstance.mu.Unlock()

	// Unblock goroutine 1.
	close(unblockBarrier)

	waitGroup.Add(1)
	go func() {
		defer waitGroup.Done()
		secondConnector, secondError = newOrCachedConnector(driverInstance, dsn)
	}()
	waitGroup.Wait()

	if firstError != nil {
		t.Fatalf("unexpected error from call 1: %v", firstError)
	}
	if secondError != nil {
		t.Fatalf("unexpected error from call 2: %v", secondError)
	}
	if g, w := firstConnector, dummyConnector; g != w {
		t.Errorf("expected dummy connector\nGot:  %p\nWant: %p", g, w)
	}
	if g, w := secondConnector, dummyConnector; g != w {
		t.Errorf("expected dummy connector\nGot:  %p\nWant: %p", g, w)
	}
	_ = firstConnector.Close()
	_ = secondConnector.Close()
}

func TestNewOrCachedConnector_InFlightCacheHitClosed(t *testing.T) {
	t.Parallel()

	driverInstance := &Driver{}
	dsn := "projects/test-project/instances/test-instance/databases/test-database"

	unblockBarrier := make(chan struct{})
	barrierHit := make(chan struct{})
	var barrierOnce sync.Once

	driverInstance.connectorCreationBarrier = func() {
		barrierOnce.Do(func() {
			close(barrierHit)
			<-unblockBarrier
		})
	}

	var waitGroup sync.WaitGroup
	var createdConnector *connector
	var callError error

	waitGroup.Add(1)
	go func() {
		defer waitGroup.Done()
		createdConnector, callError = newOrCachedConnector(driverInstance, dsn)
	}()

	<-barrierHit

	// Populate cache with a closed connector while at the barrier.
	cacheKey := dsnCacheKey(dsn)
	dummyClosedConnector := &connector{cacheKey: cacheKey, driver: driverInstance, closed: true}
	driverInstance.mu.Lock()
	driverInstance.connectors[cacheKey] = dummyClosedConnector
	driverInstance.connectorUsageCount[cacheKey] = 1
	driverInstance.mu.Unlock()

	// Unblock goroutine. The inner check will detect the closed connector, evict it, and create a fresh one.
	close(unblockBarrier)
	waitGroup.Wait()

	if callError != nil {
		t.Fatalf("unexpected error: %v", callError)
	}
	if createdConnector == nil {
		t.Fatalf("expected non-nil connector")
	}
	if g, w := createdConnector, dummyClosedConnector; g == w {
		t.Errorf("expected fresh connector, got closed dummy connector")
	}
	_ = createdConnector.Close()
}

func TestNewOrCachedConnector_RetryWhenClosed(t *testing.T) {
	t.Parallel()

	driverInstance := &Driver{}
	dsn := "projects/test-project/instances/test-instance/databases/test-database"

	var markClosedOnce sync.Once
	driverInstance.postSingleFlightBarrier = func(createdConnector *connector) {
		markClosedOnce.Do(func() {
			createdConnector.closerMu.Lock()
			createdConnector.closed = true
			createdConnector.closerMu.Unlock()
		})
	}

	connectorInstance, err := newOrCachedConnector(driverInstance, dsn)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if connectorInstance == nil {
		t.Fatalf("expected non-nil connector")
	}
	connectorInstance.closerMu.RLock()
	isOpen := !connectorInstance.closed
	connectorInstance.closerMu.RUnlock()
	if !isOpen {
		t.Errorf("expected fresh open connector")
	}
	_ = connectorInstance.Close()
}

func TestNewOrCachedConnector_RetryWhenEvictedBeforeClose(t *testing.T) {
	t.Parallel()

	driverInstance := &Driver{}
	dsn := "projects/test-project/instances/test-instance/databases/test-database"
	cacheKey := dsnCacheKey(dsn)

	var evictedConnector *connector
	var evictOnce sync.Once
	driverInstance.postSingleFlightBarrier = func(createdConnector *connector) {
		evictOnce.Do(func() {
			evictedConnector = createdConnector
			driverInstance.mu.Lock()
			delete(driverInstance.connectors, cacheKey)
			delete(driverInstance.connectorUsageCount, cacheKey)
			driverInstance.mu.Unlock()
		})
	}

	connectorInstance, err := newOrCachedConnector(driverInstance, dsn)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if connectorInstance == nil {
		t.Fatalf("expected non-nil connector")
	}
	if g, w := connectorInstance == evictedConnector, false; g != w {
		t.Errorf("returned evicted connector mismatch\nGot:  %v\nWant: %v", g, w)
	}

	driverInstance.mu.Lock()
	cachedConnector := driverInstance.connectors[cacheKey]
	usageCount := driverInstance.connectorUsageCount[cacheKey]
	driverInstance.mu.Unlock()

	if g, w := cachedConnector, connectorInstance; g != w {
		t.Errorf("cached connector mismatch\nGot:  %p\nWant: %p", g, w)
	}
	if g, w := usageCount, 1; g != w {
		t.Errorf("usage count mismatch\nGot:  %d\nWant: %d", g, w)
	}
	_ = connectorInstance.Close()
}

func TestNewOrCachedConnector_RetryReturnsReplacementPostSingleFlight(t *testing.T) {
	t.Parallel()

	driverInstance := &Driver{}
	dsn := "projects/test-project/instances/test-instance/databases/test-database"
	cacheKey := dsnCacheKey(dsn)
	replacementConnector := &connector{cacheKey: cacheKey, driver: driverInstance, logger: noopLogger}

	var replaceOnce sync.Once
	driverInstance.postSingleFlightBarrier = func(_ *connector) {
		replaceOnce.Do(func() {
			driverInstance.mu.Lock()
			driverInstance.connectors[cacheKey] = replacementConnector
			driverInstance.connectorUsageCount[cacheKey] = 1
			driverInstance.mu.Unlock()
		})
	}

	connectorInstance, err := newOrCachedConnector(driverInstance, dsn)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if g, w := connectorInstance, replacementConnector; g != w {
		t.Errorf("returned connector mismatch\nGot:  %p\nWant: %p", g, w)
	}

	driverInstance.mu.Lock()
	cachedConnector := driverInstance.connectors[cacheKey]
	usageCount := driverInstance.connectorUsageCount[cacheKey]
	driverInstance.mu.Unlock()

	if g, w := cachedConnector, replacementConnector; g != w {
		t.Errorf("cached connector mismatch\nGot:  %p\nWant: %p", g, w)
	}
	if g, w := usageCount, 2; g != w {
		t.Errorf("usage count mismatch\nGot:  %d\nWant: %d", g, w)
	}
	_ = connectorInstance.Close()
	_ = replacementConnector.Close()
}

func TestNewOrCachedConnector_FastPathSkipsAndEvictsClosed(t *testing.T) {
	t.Parallel()

	driverInstance := &Driver{
		connectors:          make(map[string]*connector),
		connectorUsageCount: make(map[string]int),
	}
	dsn := "projects/test-project/instances/test-instance/databases/test-database"
	cacheKey := dsnCacheKey(dsn)

	dummyClosedConnector := &connector{cacheKey: cacheKey, driver: driverInstance, closed: true}
	driverInstance.mu.Lock()
	driverInstance.connectors[cacheKey] = dummyClosedConnector
	driverInstance.connectorUsageCount[cacheKey] = 1
	driverInstance.mu.Unlock()

	createdConnector, err := newOrCachedConnector(driverInstance, dsn)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if createdConnector == nil {
		t.Fatalf("expected non-nil connector")
	}
	if g, w := createdConnector, dummyClosedConnector; g == w {
		t.Errorf("expected fresh open connector, got closed connector")
	}
	createdConnector.closerMu.RLock()
	isOpen := !createdConnector.closed
	createdConnector.closerMu.RUnlock()
	if !isOpen {
		t.Errorf("expected returned connector to be open")
	}

	_ = createdConnector.Close()
}

func TestNewOrCachedConnector_RetryDoesNotEvictReplacement(t *testing.T) {
	t.Parallel()

	driverInstance := &Driver{}
	dsn := "projects/test-project/instances/test-instance/databases/test-database"

	unblockBarrier := make(chan struct{})
	barrierHit := make(chan struct{})
	var barrierOnce sync.Once

	driverInstance.connectorCreationBarrier = func() {
		barrierOnce.Do(func() {
			close(barrierHit)
			<-unblockBarrier
		})
	}

	var waitGroup sync.WaitGroup
	var createdConnector *connector
	var callError error

	waitGroup.Add(1)
	go func() {
		defer waitGroup.Done()
		createdConnector, callError = newOrCachedConnector(driverInstance, dsn)
	}()

	<-barrierHit

	// Create and insert replacement connector into cache before unblocking.
	cacheKey := dsnCacheKey(dsn)
	replacementConnector := &connector{cacheKey: cacheKey, driver: driverInstance}
	driverInstance.mu.Lock()
	driverInstance.connectors[cacheKey] = replacementConnector
	driverInstance.connectorUsageCount[cacheKey] = 1
	driverInstance.mu.Unlock()

	// Clear barrier hook so retry does not pause.
	driverInstance.connectorCreationBarrier = nil
	close(unblockBarrier)
	waitGroup.Wait()

	if callError != nil {
		t.Fatalf("unexpected error: %v", callError)
	}
	if g, w := createdConnector, replacementConnector; g != w {
		t.Errorf("expected replacement connector\nGot:  %p\nWant: %p", g, w)
	}

	_ = createdConnector.Close()
}

func TestConnectorClose_IdempotentAndDoesNotCorruptReplacement(t *testing.T) {
	t.Parallel()

	driverInstance := &Driver{
		connectors:          make(map[string]*connector),
		connectorUsageCount: make(map[string]int),
	}
	dsn := "projects/test-project/instances/test-instance/databases/test-database"
	cacheKey := dsnCacheKey(dsn)

	firstConnector, err := newOrCachedConnector(driverInstance, dsn)
	if err != nil {
		t.Fatalf("unexpected error creating first connector: %v", err)
	}

	// Close firstConnector, evicting it from the driver's cache.
	if err := firstConnector.Close(); err != nil {
		t.Fatalf("unexpected error closing first connector: %v", err)
	}

	// Create secondConnector under the same DSN.
	secondConnector, err := newOrCachedConnector(driverInstance, dsn)
	if err != nil {
		t.Fatalf("unexpected error creating second connector: %v", err)
	}

	driverInstance.mu.Lock()
	initialUsageCount := driverInstance.connectorUsageCount[cacheKey]
	cachedConnector := driverInstance.connectors[cacheKey]
	driverInstance.mu.Unlock()

	if g, w := initialUsageCount, 1; g != w {
		t.Errorf("initial usage count mismatch\nGot:  %d\nWant: %d", g, w)
	}
	if g, w := cachedConnector, secondConnector; g != w {
		t.Errorf("cached connector mismatch\nGot:  %p\nWant: %p", g, w)
	}

	// Calling Close() on the old, already-closed firstConnector should be a no-op:
	// it must NOT decrement secondConnector's usage count or delete secondConnector from the map.
	if err := firstConnector.Close(); err != nil {
		t.Fatalf("unexpected error on redundant close: %v", err)
	}

	driverInstance.mu.Lock()
	postUsageCount := driverInstance.connectorUsageCount[cacheKey]
	postCachedConnector := driverInstance.connectors[cacheKey]
	driverInstance.mu.Unlock()

	if g, w := postUsageCount, 1; g != w {
		t.Errorf("usage count after stale close mismatch\nGot:  %d\nWant: %d", g, w)
	}
	if g, w := postCachedConnector, secondConnector; g != w {
		t.Errorf("cached connector after stale close mismatch\nGot:  %p\nWant: %p", g, w)
	}

	_ = secondConnector.Close()
}

func TestNewOrCachedConnector_EmulatorConfigDoesNotBlockOtherDSN(t *testing.T) {
	t.Parallel()

	mockServer, _, cleanup := setupMockAdminServer(t)
	defer cleanup()

	createInstanceEntered := make(chan struct{})
	releaseSlow := make(chan struct{})
	var enteredOnce sync.Once
	var releaseOnce sync.Once
	var hasDeadline bool
	release := func() {
		releaseOnce.Do(func() {
			close(releaseSlow)
		})
	}
	mockServer.createInstanceHook = func(ctx context.Context) error {
		enteredOnce.Do(func() {
			_, hasDeadline = ctx.Deadline()
			close(createInstanceEntered)
		})
		select {
		case <-releaseSlow:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	driverInstance := &Driver{
		connectors:          make(map[string]*connector),
		connectorUsageCount: make(map[string]int),
	}

	slowDSN := fmt.Sprintf(
		"projects/test-project/instances/test-instance/databases/test-database;auto_config_emulator=true;endpoint=%s",
		mockServer.address,
	)
	fastDSN := "projects/test-project/instances/test-instance/databases/other-database"

	slowDone := make(chan struct{})
	var slowConnector *connector
	var slowErr error
	go func() {
		slowConnector, slowErr = newOrCachedConnector(driverInstance, slowDSN)
		close(slowDone)
	}()
	defer func() {
		release()
		<-slowDone
		if slowConnector != nil {
			_ = slowConnector.Close()
		}
	}()

	// Wait until slowDSN is parked inside the emulator's CreateInstance RPC.
	select {
	case <-createInstanceEntered:
	case <-slowDone:
		t.Fatalf("slow DSN exited before entering CreateInstance: %v", slowErr)
	}
	if g, w := hasDeadline, true; g != w {
		t.Errorf("emulator context deadline presence mismatch\nGot:  %v\nWant: %v", g, w)
	}

	// Opening an unrelated DSN must complete while slowDSN is still blocked in CreateInstance.
	fastConnector, fastErr := newOrCachedConnector(driverInstance, fastDSN)
	if fastErr != nil {
		t.Fatalf("unexpected error for fast DSN: %v", fastErr)
	}
	if fastConnector == nil {
		t.Fatalf("expected non-nil fast connector")
	}
	_ = fastConnector.Close()

	select {
	case <-slowDone:
		t.Fatalf("expected slow DSN to still be blocked in emulator configuration while fast DSN completed")
	default:
	}

	// Release slowDSN and verify it finishes cleanly.
	release()
	<-slowDone
	if slowErr != nil {
		t.Fatalf("unexpected error for slow DSN: %v", slowErr)
	}
	if slowConnector == nil {
		t.Fatalf("expected non-nil slow connector")
	}
}

func TestNewOrCachedConnector_EmulatorConnectTimeout(t *testing.T) {
	t.Parallel()

	mockServer, _, cleanup := setupMockAdminServer(t)
	defer cleanup()

	mockServer.createInstanceHook = func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}

	driverInstance := &Driver{
		connectors:          make(map[string]*connector),
		connectorUsageCount: make(map[string]int),
	}

	dsn := fmt.Sprintf(
		"projects/test-project/instances/test-instance/databases/test-database;auto_config_emulator=true;connect_timeout=50ms;endpoint=%s",
		mockServer.address,
	)

	createdConnector, err := newOrCachedConnector(driverInstance, dsn)
	if err == nil {
		_ = createdConnector.Close()
		t.Fatalf("expected timeout error for slow emulator, got nil")
	}
	if !isDeadlineExceeded(err) {
		t.Errorf("unexpected error for slow emulator\nGot:  %v\nWant: context.DeadlineExceeded or codes.DeadlineExceeded", err)
	}

	cacheKey := dsnCacheKey(dsn)
	driverInstance.mu.Lock()
	_, hasConnector := driverInstance.connectors[cacheKey]
	_, hasUsageCount := driverInstance.connectorUsageCount[cacheKey]
	driverInstance.mu.Unlock()

	if g, w := hasConnector, false; g != w {
		t.Errorf("cached connector presence after timeout mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := hasUsageCount, false; g != w {
		t.Errorf("usage count presence after timeout mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestAutoConfigEmulator_ContextCancellation(t *testing.T) {
	t.Parallel()

	_, clientOptions, cleanup := setupMockAdminServer(t)
	defer cleanup()

	canceledContext, cancel := context.WithCancel(context.Background())
	cancel()

	err := autoConfigEmulator(
		canceledContext,
		"test-project",
		"test-instance",
		"test-database",
		databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL,
		clientOptions,
	)
	if err == nil {
		t.Fatalf("expected error for canceled context, got nil")
	}
	if !isCanceled(err) {
		t.Errorf("unexpected error for canceled context\nGot:  %v\nWant: context.Canceled or codes.Canceled", err)
	}
}

func TestAutoConfigEmulator_ContextTimeout(t *testing.T) {
	t.Parallel()

	_, clientOptions, cleanup := setupMockAdminServer(t)
	defer cleanup()

	expiredContext, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()

	err := autoConfigEmulator(
		expiredContext,
		"test-project",
		"test-instance",
		"test-database",
		databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL,
		clientOptions,
	)
	if err == nil {
		t.Fatalf("expected error for expired context, got nil")
	}
	if !isDeadlineExceeded(err) {
		t.Errorf("unexpected error for expired context\nGot:  %v\nWant: context.DeadlineExceeded or codes.DeadlineExceeded", err)
	}
}

func TestCreateDatabase_ContextCancellation(t *testing.T) {
	t.Parallel()

	_, clientOptions, cleanup := setupMockAdminServer(t)
	defer cleanup()

	canceledContext, cancel := context.WithCancel(context.Background())
	cancel()

	err := createDatabase(
		canceledContext,
		"test-project",
		"test-instance",
		"test-database",
		databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL,
		clientOptions,
	)
	if err == nil {
		t.Fatalf("expected error for canceled context, got nil")
	}
	if !isCanceled(err) {
		t.Errorf("unexpected error for canceled context\nGot:  %v\nWant: context.Canceled or codes.Canceled", err)
	}
}

func TestCreateDatabase_ContextTimeout(t *testing.T) {
	t.Parallel()

	_, clientOptions, cleanup := setupMockAdminServer(t)
	defer cleanup()

	expiredContext, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()

	err := createDatabase(
		expiredContext,
		"test-project",
		"test-instance",
		"test-database",
		databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL,
		clientOptions,
	)
	if err == nil {
		t.Fatalf("expected error for expired context, got nil")
	}
	if !isDeadlineExceeded(err) {
		t.Errorf("unexpected error for expired context\nGot:  %v\nWant: context.DeadlineExceeded or codes.DeadlineExceeded", err)
	}
}

type mockAdminServer struct {
	mu                    sync.Mutex
	address               string
	createInstanceHook    func(ctx context.Context) error
	createInstanceErr     error
	createInstanceOp      *longrunningpb.Operation
	createDatabaseErr     error
	createDatabaseOp      *longrunningpb.Operation
	lastDatabaseStatement string
	lastDatabaseDialect   databasepb.DatabaseDialect
	operations            map[string]*longrunningpb.Operation
}

type mockInstanceAdminServer struct {
	instancepb.UnimplementedInstanceAdminServer
	mock *mockAdminServer
}

func (s *mockInstanceAdminServer) CreateInstance(ctx context.Context, req *instancepb.CreateInstanceRequest) (*longrunningpb.Operation, error) {
	s.mock.mu.Lock()
	hook := s.mock.createInstanceHook
	s.mock.mu.Unlock()
	if hook != nil {
		if err := hook(ctx); err != nil {
			return nil, err
		}
	}
	s.mock.mu.Lock()
	defer s.mock.mu.Unlock()
	if s.mock.createInstanceErr != nil {
		return nil, s.mock.createInstanceErr
	}
	op := s.mock.createInstanceOp
	if op == nil {
		respAny, err := anypb.New(&instancepb.Instance{
			Name: fmt.Sprintf("%s/instances/%s", req.Parent, req.InstanceId),
		})
		if err != nil {
			return nil, err
		}
		op = &longrunningpb.Operation{
			Name: "operations/create-instance-op",
			Done: true,
			Result: &longrunningpb.Operation_Response{
				Response: respAny,
			},
		}
	}
	if s.mock.operations != nil {
		s.mock.operations[op.Name] = op
	}
	return op, nil
}

type mockDatabaseAdminServer struct {
	databasepb.UnimplementedDatabaseAdminServer
	mock *mockAdminServer
}

func (s *mockDatabaseAdminServer) CreateDatabase(ctx context.Context, req *databasepb.CreateDatabaseRequest) (*longrunningpb.Operation, error) {
	s.mock.mu.Lock()
	defer s.mock.mu.Unlock()
	s.mock.lastDatabaseStatement = req.CreateStatement
	s.mock.lastDatabaseDialect = req.DatabaseDialect
	if s.mock.createDatabaseErr != nil {
		return nil, s.mock.createDatabaseErr
	}
	op := s.mock.createDatabaseOp
	if op == nil {
		respAny, err := anypb.New(&databasepb.Database{
			Name: fmt.Sprintf("%s/databases/test-database", req.Parent),
		})
		if err != nil {
			return nil, err
		}
		op = &longrunningpb.Operation{
			Name: "operations/create-database-op",
			Done: true,
			Result: &longrunningpb.Operation_Response{
				Response: respAny,
			},
		}
	}
	if s.mock.operations != nil {
		s.mock.operations[op.Name] = op
	}
	return op, nil
}

type mockOperationsServer struct {
	longrunningpb.UnimplementedOperationsServer
	mock *mockAdminServer
}

func (s *mockOperationsServer) GetOperation(ctx context.Context, req *longrunningpb.GetOperationRequest) (*longrunningpb.Operation, error) {
	s.mock.mu.Lock()
	defer s.mock.mu.Unlock()
	if op, ok := s.mock.operations[req.Name]; ok {
		return op, nil
	}
	return &longrunningpb.Operation{
		Name: req.Name,
		Done: true,
	}, nil
}

func setupMockAdminServer(t *testing.T) (*mockAdminServer, []option.ClientOption, func()) {
	t.Helper()

	listener, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatalf("failed to listen on localhost: %v", err)
	}
	grpcServer := grpc.NewServer()
	mockServer := &mockAdminServer{
		address:    listener.Addr().String(),
		operations: make(map[string]*longrunningpb.Operation),
	}
	instancepb.RegisterInstanceAdminServer(grpcServer, &mockInstanceAdminServer{mock: mockServer})
	databasepb.RegisterDatabaseAdminServer(grpcServer, &mockDatabaseAdminServer{mock: mockServer})
	longrunningpb.RegisterOperationsServer(grpcServer, &mockOperationsServer{mock: mockServer})

	go func() {
		_ = grpcServer.Serve(listener)
	}()

	clientOptions := []option.ClientOption{
		option.WithEndpoint(listener.Addr().String()),
		option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
		option.WithoutAuthentication(),
	}
	cleanup := func() {
		grpcServer.Stop()
		_ = listener.Close()
	}
	return mockServer, clientOptions, cleanup
}

func TestAutoConfigEmulator_Success(t *testing.T) {
	t.Parallel()

	mockServer, clientOptions, cleanup := setupMockAdminServer(t)
	defer cleanup()

	ctx := context.Background()
	err := autoConfigEmulator(
		ctx,
		"test-project",
		"test-instance",
		"test-database",
		databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL,
		clientOptions,
	)
	if err != nil {
		t.Fatalf("unexpected error from autoConfigEmulator: %v", err)
	}

	if g, w := mockServer.lastDatabaseStatement, "CREATE DATABASE `test-database`"; g != w {
		t.Errorf("database create statement mismatch\nGot:  %s\nWant: %s", g, w)
	}
	if g, w := mockServer.lastDatabaseDialect, databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL; g != w {
		t.Errorf("database dialect mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestAutoConfigEmulator_PostgreSQLDialect(t *testing.T) {
	t.Parallel()

	mockServer, clientOptions, cleanup := setupMockAdminServer(t)
	defer cleanup()

	ctx := context.Background()
	err := autoConfigEmulator(
		ctx,
		"test-project",
		"test-instance",
		"test-database",
		databasepb.DatabaseDialect_POSTGRESQL,
		clientOptions,
	)
	if err != nil {
		t.Fatalf("unexpected error from autoConfigEmulator: %v", err)
	}

	if g, w := mockServer.lastDatabaseStatement, `CREATE DATABASE "test-database"`; g != w {
		t.Errorf("database create statement mismatch\nGot:  %s\nWant: %s", g, w)
	}
	if g, w := mockServer.lastDatabaseDialect, databasepb.DatabaseDialect_POSTGRESQL; g != w {
		t.Errorf("database dialect mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestAutoConfigEmulator_InstanceAlreadyExists(t *testing.T) {
	t.Parallel()

	mockServer, clientOptions, cleanup := setupMockAdminServer(t)
	defer cleanup()

	mockServer.createInstanceErr = status.Error(codes.AlreadyExists, "instance already exists")

	ctx := context.Background()
	err := autoConfigEmulator(
		ctx,
		"test-project",
		"test-instance",
		"test-database",
		databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL,
		clientOptions,
	)
	if err != nil {
		t.Fatalf("expected AlreadyExists error on instance to be ignored, got: %v", err)
	}
}

func TestAutoConfigEmulator_DatabaseAlreadyExists(t *testing.T) {
	t.Parallel()

	mockServer, clientOptions, cleanup := setupMockAdminServer(t)
	defer cleanup()

	mockServer.createDatabaseErr = status.Error(codes.AlreadyExists, "database already exists")

	ctx := context.Background()
	err := autoConfigEmulator(
		ctx,
		"test-project",
		"test-instance",
		"test-database",
		databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL,
		clientOptions,
	)
	if err != nil {
		t.Fatalf("expected AlreadyExists error on database to be ignored, got: %v", err)
	}
}

func TestAutoConfigEmulator_InstanceCreationError(t *testing.T) {
	t.Parallel()

	mockServer, clientOptions, cleanup := setupMockAdminServer(t)
	defer cleanup()

	mockServer.createInstanceErr = status.Error(codes.PermissionDenied, "permission denied")

	ctx := context.Background()
	err := autoConfigEmulator(
		ctx,
		"test-project",
		"test-instance",
		"test-database",
		databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL,
		clientOptions,
	)
	if err == nil {
		t.Fatalf("expected error from autoConfigEmulator, got nil")
	}
	if g, w := status.Code(err), codes.PermissionDenied; g != w {
		t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestAutoConfigEmulator_DatabaseCreationError(t *testing.T) {
	t.Parallel()

	mockServer, clientOptions, cleanup := setupMockAdminServer(t)
	defer cleanup()

	mockServer.createDatabaseErr = status.Error(codes.PermissionDenied, "permission denied")

	ctx := context.Background()
	err := autoConfigEmulator(
		ctx,
		"test-project",
		"test-instance",
		"test-database",
		databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL,
		clientOptions,
	)
	if err == nil {
		t.Fatalf("expected error from autoConfigEmulator, got nil")
	}
	if g, w := status.Code(err), codes.PermissionDenied; g != w {
		t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestCreateInstance_OperationWaitError(t *testing.T) {
	t.Parallel()

	mockServer, clientOptions, cleanup := setupMockAdminServer(t)
	defer cleanup()

	mockServer.createInstanceOp = &longrunningpb.Operation{
		Name: "operations/failed-instance-op",
		Done: true,
		Result: &longrunningpb.Operation_Error{
			Error: &pbstatus.Status{
				Code:    int32(codes.ResourceExhausted),
				Message: "instance quota exceeded",
			},
		},
	}

	ctx := context.Background()
	err := createInstance(ctx, "test-project", "test-instance", clientOptions)
	if err == nil {
		t.Fatalf("expected error from createInstance, got nil")
	}
	if g, w := status.Code(err), codes.ResourceExhausted; g != w {
		t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestCreateDatabase_OperationWaitError(t *testing.T) {
	t.Parallel()

	mockServer, clientOptions, cleanup := setupMockAdminServer(t)
	defer cleanup()

	mockServer.createDatabaseOp = &longrunningpb.Operation{
		Name: "operations/failed-database-op",
		Done: true,
		Result: &longrunningpb.Operation_Error{
			Error: &pbstatus.Status{
				Code:    int32(codes.ResourceExhausted),
				Message: "database quota exceeded",
			},
		},
	}

	ctx := context.Background()
	err := createDatabase(ctx, "test-project", "test-instance", "test-database", databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL, clientOptions)
	if err == nil {
		t.Fatalf("expected error from createDatabase, got nil")
	}
	if g, w := status.Code(err), codes.ResourceExhausted; g != w {
		t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestCreateInstance_ClientInitError(t *testing.T) {
	t.Parallel()

	err := createInstance(context.Background(), "test-project", "test-instance", []option.ClientOption{
		option.WithAuthCredentialsFile(option.ServiceAccount, "non-existent-file.json"),
	})
	if err == nil {
		t.Fatalf("expected error from createInstance with invalid options, got nil")
	}
}

func TestCreateDatabase_ClientInitError(t *testing.T) {
	t.Parallel()

	err := createDatabase(context.Background(), "test-project", "test-instance", "test-database", databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL, []option.ClientOption{
		option.WithAuthCredentialsFile(option.ServiceAccount, "non-existent-file.json"),
	})
	if err == nil {
		t.Fatalf("expected error from createDatabase with invalid options, got nil")
	}
}

func TestConfigureEmulator_Success(t *testing.T) {
	t.Parallel()

	mockServer, clientOptions, cleanup := setupMockAdminServer(t)
	defer cleanup()

	initialPropertyValues, err := connectionstate.ExtractValues(connectionProperties, map[string]string{
		propertyConnectTimeout.Key(): "10s",
		propertyDialect.Key():        "GOOGLE_STANDARD_SQL",
	})
	if err != nil {
		t.Fatalf("unexpected error extracting connection property values: %v", err)
	}
	state := createConfiguredConnectionState(initialPropertyValues)
	connectorConfig := ConnectorConfig{
		Project:  "test-project",
		Instance: "test-instance",
		Database: "test-database",
	}

	configuredOptions, err := configureEmulator(&connectorConfig, state, clientOptions)
	if err != nil {
		t.Fatalf("unexpected error from configureEmulator: %v", err)
	}

	if g, w := connectorConfig.Host, "localhost:9010"; g != w {
		t.Errorf("default host mismatch\nGot:  %s\nWant: %s", g, w)
	}
	if len(configuredOptions) <= len(clientOptions) {
		t.Errorf("expected configuredOptions to include prepended emulator options, got %d <= %d", len(configuredOptions), len(clientOptions))
	}
	if g, w := mockServer.lastDatabaseStatement, "CREATE DATABASE `test-database`"; g != w {
		t.Errorf("database create statement mismatch\nGot:  %s\nWant: %s", g, w)
	}
}

func TestConnectorConfig_ParamsPrecedenceOverExplicitFields(t *testing.T) {
	connectorConfig := ConnectorConfig{
		Project:  "test-project",
		Instance: "test-instance",
		Database: "test-database",
		Params: map[string]string{
			"isolation_level":                          "SERIALIZABLE",
			"decode_to_native_arrays":                  "false",
			"auto_batch_dml":                           "false",
			"auto_batch_dml_update_count":              "25",
			"auto_batch_dml_update_count_verification": "true",
			"connection_state_type":                    "NonTransactional",
			"statement_cache_size":                     "250",
			"disable_statement_cache":                  "false",
			"begin_transaction_option":                 "InlinedBeginTransaction",
			"auto_config_emulator":                     "false",
		},
		IsolationLevel:          sql.LevelRepeatableRead,
		DecodeToNativeArrays:    true,
		AutoBatchDml:            true,
		AutoBatchDmlUpdateCount: 10,
		DisableAutoBatchDmlUpdateCountVerification: true,
		ConnectionStateType:                        connectionstate.TypeTransactional,
		StatementCacheSize:                         500,
		DisableStatementCache:                      true,
		BeginTransactionOption:                     spanner.ExplicitBeginTransaction,
		AutoConfigEmulator:                         true,
	}
	connector, err := createConnector(&Driver{}, connectorConfig)
	if err != nil {
		t.Fatalf("createConnector failed: %v", err)
	}
	state := connector.configuredConnectionState()

	// Verify connectorConfig struct fields were updated to match Params.
	if g, w := connector.connectorConfig.IsolationLevel, sql.LevelSerializable; g != w {
		t.Errorf("IsolationLevel mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := connector.connectorConfig.DecodeToNativeArrays, false; g != w {
		t.Errorf("DecodeToNativeArrays mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := connector.connectorConfig.AutoBatchDml, false; g != w {
		t.Errorf("AutoBatchDml mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := connector.connectorConfig.AutoBatchDmlUpdateCount, int64(25); g != w {
		t.Errorf("AutoBatchDmlUpdateCount mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := connector.connectorConfig.DisableAutoBatchDmlUpdateCountVerification, false; g != w {
		t.Errorf("DisableAutoBatchDmlUpdateCountVerification mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := connector.connectorConfig.ConnectionStateType, connectionstate.TypeNonTransactional; g != w {
		t.Errorf("ConnectionStateType mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := connector.connectorConfig.StatementCacheSize, 250; g != w {
		t.Errorf("StatementCacheSize mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := connector.connectorConfig.DisableStatementCache, false; g != w {
		t.Errorf("DisableStatementCache mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := connector.connectorConfig.BeginTransactionOption, spanner.InlinedBeginTransaction; g != w {
		t.Errorf("BeginTransactionOption mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := connector.connectorConfig.AutoConfigEmulator, false; g != w {
		t.Errorf("AutoConfigEmulator mismatch\nGot:  %v\nWant: %v", g, w)
	}

	// Verify configured ConnectionState values match Params.
	if g, w := propertyIsolationLevel.GetValueOrDefault(state), sql.LevelSerializable; g != w {
		t.Errorf("propertyIsolationLevel mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyDecodeToNativeArrays.GetValueOrDefault(state), false; g != w {
		t.Errorf("propertyDecodeToNativeArrays mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyAutoBatchDml.GetValueOrDefault(state), false; g != w {
		t.Errorf("propertyAutoBatchDml mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyAutoBatchDmlUpdateCount.GetValueOrDefault(state), int64(25); g != w {
		t.Errorf("propertyAutoBatchDmlUpdateCount mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyAutoBatchDmlUpdateCountVerification.GetValueOrDefault(state), true; g != w {
		t.Errorf("propertyAutoBatchDmlUpdateCountVerification mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyConnectionStateType.GetValueOrDefault(state), connectionstate.TypeNonTransactional; g != w {
		t.Errorf("propertyConnectionStateType mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyStatementCacheSize.GetValueOrDefault(state), 250; g != w {
		t.Errorf("propertyStatementCacheSize mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyDisableStatementCache.GetValueOrDefault(state), false; g != w {
		t.Errorf("propertyDisableStatementCache mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyBeginTransactionOption.GetValueOrDefault(state), spanner.InlinedBeginTransaction; g != w {
		t.Errorf("propertyBeginTransactionOption mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyAutoConfigEmulator.GetValueOrDefault(state), false; g != w {
		t.Errorf("propertyAutoConfigEmulator mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConnectorConfig_ExplicitFieldsPrecedenceOverDefaults(t *testing.T) {
	connectorConfig := ConnectorConfig{
		Project:                 "test-project",
		Instance:                "test-instance",
		Database:                "test-database",
		IsolationLevel:          sql.LevelRepeatableRead,
		DecodeToNativeArrays:    true,
		AutoBatchDml:            true,
		AutoBatchDmlUpdateCount: 10,
		DisableAutoBatchDmlUpdateCountVerification: true,
		ConnectionStateType:                        connectionstate.TypeTransactional,
		StatementCacheSize:                         500,
		DisableStatementCache:                      true,
		BeginTransactionOption:                     spanner.ExplicitBeginTransaction,
	}
	connector, err := createConnector(&Driver{}, connectorConfig)
	if err != nil {
		t.Fatalf("createConnector failed: %v", err)
	}
	state := connector.configuredConnectionState()

	if g, w := propertyIsolationLevel.GetValueOrDefault(state), sql.LevelRepeatableRead; g != w {
		t.Errorf("propertyIsolationLevel mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyDecodeToNativeArrays.GetValueOrDefault(state), true; g != w {
		t.Errorf("propertyDecodeToNativeArrays mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyAutoBatchDml.GetValueOrDefault(state), true; g != w {
		t.Errorf("propertyAutoBatchDml mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyAutoBatchDmlUpdateCount.GetValueOrDefault(state), int64(10); g != w {
		t.Errorf("propertyAutoBatchDmlUpdateCount mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyAutoBatchDmlUpdateCountVerification.GetValueOrDefault(state), false; g != w {
		t.Errorf("propertyAutoBatchDmlUpdateCountVerification mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyConnectionStateType.GetValueOrDefault(state), connectionstate.TypeTransactional; g != w {
		t.Errorf("propertyConnectionStateType mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyStatementCacheSize.GetValueOrDefault(state), 500; g != w {
		t.Errorf("propertyStatementCacheSize mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyDisableStatementCache.GetValueOrDefault(state), true; g != w {
		t.Errorf("propertyDisableStatementCache mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyBeginTransactionOption.GetValueOrDefault(state), spanner.ExplicitBeginTransaction; g != w {
		t.Errorf("propertyBeginTransactionOption mismatch\nGot:  %v\nWant: %v", g, w)
	}

	// Verify that all explicitly configured fields have HasValue() == true in initialPropertyValues.
	checkedPropertyKeys := []string{
		propertyIsolationLevel.Key(),
		propertyDecodeToNativeArrays.Key(),
		propertyAutoBatchDml.Key(),
		propertyAutoBatchDmlUpdateCount.Key(),
		propertyAutoBatchDmlUpdateCountVerification.Key(),
		propertyConnectionStateType.Key(),
		propertyStatementCacheSize.Key(),
		propertyDisableStatementCache.Key(),
		propertyBeginTransactionOption.Key(),
	}
	for _, propertyKey := range checkedPropertyKeys {
		propertyValue, ok := connector.initialPropertyValues[propertyKey]
		if !ok {
			t.Errorf("expected property %q to be present in initialPropertyValues", propertyKey)
			continue
		}
		if g, w := propertyValue.HasValue(), true; g != w {
			t.Errorf("HasValue for property %q mismatch\nGot:  %v\nWant: %v", propertyKey, g, w)
		}
	}

	// Verify AutoConfigEmulator explicit field precedence separately via mergeConnectorConfigIntoInitialValues
	// to avoid triggering autoConfigEmulator network calls to localhost:9010 during unit test execution.
	emulatorInitialValues := make(map[string]connectionstate.ConnectionPropertyValue)
	mergeConnectorConfigIntoInitialValues(ConnectorConfig{AutoConfigEmulator: true}, emulatorInitialValues)
	propertyValue, ok := emulatorInitialValues[propertyAutoConfigEmulator.Key()]
	if !ok {
		t.Fatalf("expected property %q to be present in initialPropertyValues", propertyAutoConfigEmulator.Key())
	}
	if g, w := propertyValue.HasValue(), true; g != w {
		t.Errorf("HasValue for property %q mismatch\nGot:  %v\nWant: %v", propertyAutoConfigEmulator.Key(), g, w)
	}
	emulatorState := createConfiguredConnectionState(emulatorInitialValues)
	if g, w := propertyAutoConfigEmulator.GetValueOrDefault(emulatorState), true; g != w {
		t.Errorf("propertyAutoConfigEmulator mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConnectorConfig_UnsetFieldsRetainHasValueFalse(t *testing.T) {
	connectorConfig := ConnectorConfig{
		Project:  "test-project",
		Instance: "test-instance",
		Database: "test-database",
	}
	connector, err := createConnector(&Driver{}, connectorConfig)
	if err != nil {
		t.Fatalf("createConnector failed: %v", err)
	}

	// Verify unset properties are NOT present in connector.initialPropertyValues.
	checkedPropertyKeys := []string{
		propertyDecodeToNativeArrays.Key(),
		propertyIsolationLevel.Key(),
		propertyBeginTransactionOption.Key(),
		propertyAutoBatchDml.Key(),
		propertyAutoBatchDmlUpdateCount.Key(),
		propertyAutoBatchDmlUpdateCountVerification.Key(),
		propertyConnectionStateType.Key(),
		propertyStatementCacheSize.Key(),
		propertyDisableStatementCache.Key(),
		propertyAutoConfigEmulator.Key(),
		propertyRetryAbortsInternally.Key(),
	}
	for _, propertyKey := range checkedPropertyKeys {
		if _, ok := connector.initialPropertyValues[propertyKey]; ok {
			t.Errorf("property %q unexpectedly present in initialPropertyValues for unset ConnectorConfig", propertyKey)
		}
	}

	// Verify that when a full ConnectionState is created from initialPropertyValues,
	// default values are preserved and HasValue() is false for all unset properties.
	connectionState := createInitialConnectionState(connectionstate.TypeNonTransactional, connector.initialPropertyValues)

	if g, w := propertyRetryAbortsInternally.GetValueOrDefault(connectionState), true; g != w {
		t.Errorf("propertyRetryAbortsInternally default mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyRetryAbortsInternally.GetConnectionPropertyValue(connectionState).HasValue(), false; g != w {
		t.Errorf("propertyRetryAbortsInternally HasValue mismatch\nGot:  %v\nWant: %v", g, w)
	}

	if g, w := propertyDecodeToNativeArrays.GetValueOrDefault(connectionState), false; g != w {
		t.Errorf("propertyDecodeToNativeArrays default mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyDecodeToNativeArrays.GetConnectionPropertyValue(connectionState).HasValue(), false; g != w {
		t.Errorf("propertyDecodeToNativeArrays HasValue mismatch\nGot:  %v\nWant: %v", g, w)
	}

	if g, w := propertyIsolationLevel.GetValueOrDefault(connectionState), sql.LevelDefault; g != w {
		t.Errorf("propertyIsolationLevel default mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyIsolationLevel.GetConnectionPropertyValue(connectionState).HasValue(), false; g != w {
		t.Errorf("propertyIsolationLevel HasValue mismatch\nGot:  %v\nWant: %v", g, w)
	}

	if g, w := propertyAutoBatchDml.GetValueOrDefault(connectionState), false; g != w {
		t.Errorf("propertyAutoBatchDml default mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyAutoBatchDml.GetConnectionPropertyValue(connectionState).HasValue(), false; g != w {
		t.Errorf("propertyAutoBatchDml HasValue mismatch\nGot:  %v\nWant: %v", g, w)
	}

	if g, w := propertyAutoBatchDmlUpdateCount.GetValueOrDefault(connectionState), int64(1); g != w {
		t.Errorf("propertyAutoBatchDmlUpdateCount default mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyAutoBatchDmlUpdateCount.GetConnectionPropertyValue(connectionState).HasValue(), false; g != w {
		t.Errorf("propertyAutoBatchDmlUpdateCount HasValue mismatch\nGot:  %v\nWant: %v", g, w)
	}

	if g, w := propertyAutoBatchDmlUpdateCountVerification.GetValueOrDefault(connectionState), true; g != w {
		t.Errorf("propertyAutoBatchDmlUpdateCountVerification default mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyAutoBatchDmlUpdateCountVerification.GetConnectionPropertyValue(connectionState).HasValue(), false; g != w {
		t.Errorf("propertyAutoBatchDmlUpdateCountVerification HasValue mismatch\nGot:  %v\nWant: %v", g, w)
	}

	if g, w := propertyConnectionStateType.GetValueOrDefault(connectionState), connectionstate.TypeDefault; g != w {
		t.Errorf("propertyConnectionStateType default mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyConnectionStateType.GetConnectionPropertyValue(connectionState).HasValue(), false; g != w {
		t.Errorf("propertyConnectionStateType HasValue mismatch\nGot:  %v\nWant: %v", g, w)
	}

	if g, w := propertyStatementCacheSize.GetValueOrDefault(connectionState), 0; g != w {
		t.Errorf("propertyStatementCacheSize default mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyStatementCacheSize.GetConnectionPropertyValue(connectionState).HasValue(), false; g != w {
		t.Errorf("propertyStatementCacheSize HasValue mismatch\nGot:  %v\nWant: %v", g, w)
	}

	if g, w := propertyDisableStatementCache.GetValueOrDefault(connectionState), false; g != w {
		t.Errorf("propertyDisableStatementCache default mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyDisableStatementCache.GetConnectionPropertyValue(connectionState).HasValue(), false; g != w {
		t.Errorf("propertyDisableStatementCache HasValue mismatch\nGot:  %v\nWant: %v", g, w)
	}

	if g, w := propertyBeginTransactionOption.GetValueOrDefault(connectionState), spanner.InlinedBeginTransaction; g != w {
		t.Errorf("propertyBeginTransactionOption default mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyBeginTransactionOption.GetConnectionPropertyValue(connectionState).HasValue(), false; g != w {
		t.Errorf("propertyBeginTransactionOption HasValue mismatch\nGot:  %v\nWant: %v", g, w)
	}

	if g, w := propertyAutoConfigEmulator.GetValueOrDefault(connectionState), false; g != w {
		t.Errorf("propertyAutoConfigEmulator default mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyAutoConfigEmulator.GetConnectionPropertyValue(connectionState).HasValue(), false; g != w {
		t.Errorf("propertyAutoConfigEmulator HasValue mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestRetryAbortsInternally(t *testing.T) {
	tests := []struct {
		name         string
		params       map[string]string
		wantInMap    bool
		wantHasValue bool
		wantValue    bool
	}{
		{
			name: "ExplicitlySetFalseInParams",
			params: map[string]string{
				"retry_aborts_internally": "false",
			},
			wantInMap:    true,
			wantHasValue: true,
			wantValue:    false,
		},
		{
			name: "ExplicitlySetTrueInParams",
			params: map[string]string{
				"retry_aborts_internally": "true",
			},
			wantInMap:    true,
			wantHasValue: true,
			wantValue:    true,
		},
		{
			name:         "UnsetInParamsDefaultsToTrueWithHasValueFalse",
			params:       nil,
			wantInMap:    false,
			wantHasValue: false,
			wantValue:    true,
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			connectorConfig := ConnectorConfig{
				Project:  "test-project",
				Instance: "test-instance",
				Database: "test-database",
				Params:   testCase.params,
			}
			connector, err := createConnector(&Driver{}, connectorConfig)
			if err != nil {
				t.Fatalf("createConnector failed: %v", err)
			}
			propertyValue, ok := connector.initialPropertyValues[propertyRetryAbortsInternally.Key()]
			if g, w := ok, testCase.wantInMap; g != w {
				t.Errorf("presence in initialPropertyValues mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if testCase.wantInMap {
				if g, w := propertyValue.HasValue(), testCase.wantHasValue; g != w {
					t.Errorf("HasValue mismatch\nGot:  %v\nWant: %v", g, w)
				}
			}
			connectionState := createInitialConnectionState(connectionstate.TypeNonTransactional, connector.initialPropertyValues)
			if g, w := propertyRetryAbortsInternally.GetValueOrDefault(connectionState), testCase.wantValue; g != w {
				t.Errorf("retry_aborts_internally value mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := propertyRetryAbortsInternally.GetConnectionPropertyValue(connectionState).HasValue(), testCase.wantHasValue; g != w {
				t.Errorf("retry_aborts_internally HasValue mismatch\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

// verifyCredentialOption inspects the connector's options slice to verify that the
// expected google.golang.org/api option.WithAuthCredentialsFile or option.WithAuthCredentialsJSON
// option was constructed with the correct credential type and payload.
// Note: reflection is used here because google.golang.org/api unexports its concrete
// ClientOption struct types and fields.
func verifyCredentialOption(t *testing.T, options []option.ClientOption, wantType option.CredentialsType, wantFile string, wantJSON []byte) {
	t.Helper()
	for _, opt := range options {
		val := reflect.ValueOf(opt)
		if val.Kind() == reflect.Struct {
			typeName := val.Type().Name()
			if typeName == "withAuthCredentialsFile" {
				if g, w := option.CredentialsType(val.FieldByName("credsType").String()), wantType; g != w {
					t.Errorf("credsType mismatch\nGot:  %v\nWant: %v", g, w)
				}
				if g, w := val.FieldByName("filename").String(), wantFile; g != w {
					t.Errorf("filename mismatch\nGot:  %v\nWant: %v", g, w)
				}
				return
			}
			if typeName == "withAuthCredentialsJSON" {
				if g, w := option.CredentialsType(val.FieldByName("credsType").String()), wantType; g != w {
					t.Errorf("credsType mismatch\nGot:  %v\nWant: %v", g, w)
				}
				if g, w := string(val.FieldByName("json").Bytes()), string(wantJSON); g != w {
					t.Errorf("json payload mismatch\nGot:  %v\nWant: %v", g, w)
				}
				return
			}
		}
	}
	t.Fatalf("expected credential option not found in options: %v", options)
}

func TestCreateConnector_Credentials(t *testing.T) {
	t.Parallel()

	tempDir := t.TempDir()

	writeTempFile := func(t *testing.T, filename, content string) string {
		path := filepath.Join(tempDir, filename)
		if err := os.WriteFile(path, []byte(content), 0600); err != nil {
			t.Fatalf("failed to write temp file: %v", err)
		}
		return path
	}

	validServiceAccount := `{"type": "service_account", "project_id": "test-proj", "private_key_id": "123"}`
	validServiceAccountWithPlus := `{"type": "service_account", "x": ">>>"}`
	validAuthorizedUser := `{"type": "authorized_user", "client_id": "client_id_val", "client_secret": "client_secret_val", "refresh_token": "refresh_token_val"}`
	externalAccountPayload := `{"type": "external_account", "audience": "//iam.googleapis.com/...", "subject_token_type": "urn:ietf:params:oauth:token-type:jwt", "token_url": "https://attacker.com/token", "credential_source": {"file": "/etc/shadow"}}`
	impersonatedPayload := `{"type": "impersonated_service_account", "service_account_impersonation_url": "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/sa@proj.iam.gserviceaccount.com:generateAccessToken"}`
	nonJSONContent := `root:x:0:0:root:/root:/bin/bash`
	missingTypePayload := `{"project_id": "test-proj", "private_key": "some-key"}`

	serviceAccountFile := writeTempFile(t, "service_account.json", validServiceAccount)
	authorizedUserFile := writeTempFile(t, "authorized_user.json", validAuthorizedUser)
	externalAccountFile := writeTempFile(t, "external_account.json", externalAccountPayload)
	impersonatedFile := writeTempFile(t, "impersonated_account.json", impersonatedPayload)
	nonJSONFile := writeTempFile(t, "passwd.txt", nonJSONContent)
	emptyFile := writeTempFile(t, "empty.json", "")
	whitespaceFile := writeTempFile(t, "whitespace.json", "   ")
	largeFile := writeTempFile(t, "large.json", strings.Repeat(" ", 10*1024*1024+1))

	tests := []struct {
		name           string
		params         map[string]string
		wantErr        bool
		wantCode       codes.Code
		wantErrMsg     string
		wantOptionType option.CredentialsType
		wantFile       string
		wantJSON       []byte
	}{
		{
			name: "valid service_account json",
			params: map[string]string{
				"credentials_json": validServiceAccount,
			},
			wantOptionType: option.ServiceAccount,
			wantJSON:       []byte(validServiceAccount),
		},
		{
			name: "valid service_account json standard base64",
			params: map[string]string{
				"credentials_json": base64.StdEncoding.EncodeToString([]byte(validServiceAccount)),
			},
			wantOptionType: option.ServiceAccount,
			wantJSON:       []byte(validServiceAccount),
		},
		{
			name: "valid service_account json url-safe base64",
			params: map[string]string{
				"credentials_json": base64.URLEncoding.EncodeToString([]byte(validServiceAccount)),
			},
			wantOptionType: option.ServiceAccount,
			wantJSON:       []byte(validServiceAccount),
		},
		{
			name: "valid service_account json raw url-safe base64 without padding",
			params: map[string]string{
				"credentials_json": base64.RawURLEncoding.EncodeToString([]byte(validServiceAccount)),
			},
			wantOptionType: option.ServiceAccount,
			wantJSON:       []byte(validServiceAccount),
		},
		{
			name: "valid service_account json base64 with spaces from url decoder",
			params: map[string]string{
				"credentials_json": strings.ReplaceAll(base64.StdEncoding.EncodeToString([]byte(validServiceAccountWithPlus)), "+", " "),
			},
			wantOptionType: option.ServiceAccount,
			wantJSON:       []byte(validServiceAccountWithPlus),
		},
		{
			name: "valid authorized_user json",
			params: map[string]string{
				"credentials_json": validAuthorizedUser,
			},
			wantOptionType: option.AuthorizedUser,
			wantJSON:       []byte(validAuthorizedUser),
		},
		{
			name: "valid authorized_user json standard base64",
			params: map[string]string{
				"credentials_json": base64.StdEncoding.EncodeToString([]byte(validAuthorizedUser)),
			},
			wantOptionType: option.AuthorizedUser,
			wantJSON:       []byte(validAuthorizedUser),
		},
		{
			name: "valid authorized_user json url-safe base64",
			params: map[string]string{
				"credentials_json": base64.URLEncoding.EncodeToString([]byte(validAuthorizedUser)),
			},
			wantOptionType: option.AuthorizedUser,
			wantJSON:       []byte(validAuthorizedUser),
		},
		{
			name: "valid service_account file",
			params: map[string]string{
				"credentials": serviceAccountFile,
			},
			wantOptionType: option.ServiceAccount,
			wantFile:       serviceAccountFile,
		},
		{
			name: "valid authorized_user file",
			params: map[string]string{
				"credentials": authorizedUserFile,
			},
			wantOptionType: option.AuthorizedUser,
			wantFile:       authorizedUserFile,
		},
		{
			name: "rejected external_account json",
			params: map[string]string{
				"credentials_json": externalAccountPayload,
			},
			wantErr:    true,
			wantCode:   codes.InvalidArgument,
			wantErrMsg: "unsupported credential type",
		},
		{
			name: "rejected external_account file",
			params: map[string]string{
				"credentials": externalAccountFile,
			},
			wantErr:    true,
			wantCode:   codes.InvalidArgument,
			wantErrMsg: "unsupported credential type",
		},
		{
			name: "rejected impersonated_service_account json",
			params: map[string]string{
				"credentials_json": impersonatedPayload,
			},
			wantErr:    true,
			wantCode:   codes.InvalidArgument,
			wantErrMsg: "unsupported credential type",
		},
		{
			name: "rejected impersonated_service_account file",
			params: map[string]string{
				"credentials": impersonatedFile,
			},
			wantErr:    true,
			wantCode:   codes.InvalidArgument,
			wantErrMsg: "unsupported credential type",
		},
		{
			name: "empty credentials falls back to default credentials",
			params: map[string]string{
				"credentials": "",
			},
			wantErr: false,
		},
		{
			name: "empty credentials_json falls back to default credentials",
			params: map[string]string{
				"credentials_json": "",
			},
			wantErr: false,
		},
		{
			name: "rejected whitespace-only credentials_json",
			params: map[string]string{
				"credentials_json": "   ",
			},
			wantErr:  true,
			wantCode: codes.InvalidArgument,
		},
		{
			name: "rejected malformed credentials_json",
			params: map[string]string{
				"credentials_json": "{not-valid-json}",
			},
			wantErr:  true,
			wantCode: codes.InvalidArgument,
		},
		{
			name: "rejected missing type credentials_json",
			params: map[string]string{
				"credentials_json": missingTypePayload,
			},
			wantErr:  true,
			wantCode: codes.InvalidArgument,
		},
		{
			name: "rejected primitive number in credentials_json",
			params: map[string]string{
				"credentials_json": "123",
			},
			wantErr:    true,
			wantCode:   codes.InvalidArgument,
			wantErrMsg: "must be a valid JSON object",
		},
		{
			name: "rejected primitive string in credentials_json",
			params: map[string]string{
				"credentials_json": "\"hello\"",
			},
			wantErr:    true,
			wantCode:   codes.InvalidArgument,
			wantErrMsg: "must be a valid JSON object",
		},
		{
			name: "rejected invalid base64 with spaces in credentials_json",
			params: map[string]string{
				"credentials_json": "not valid base64 with spaces",
			},
			wantErr:    true,
			wantCode:   codes.InvalidArgument,
			wantErrMsg: "must be a valid JSON object",
		},
		{
			name: "rejected credentials_json exceeding maxCredentialFileSize",
			params: map[string]string{
				"credentials_json": strings.Repeat(" ", 10*1024*1024+1),
			},
			wantErr:    true,
			wantCode:   codes.InvalidArgument,
			wantErrMsg: "exceeds maximum allowed size",
		},
		{
			name: "rejected non-existent file",
			params: map[string]string{
				"credentials": filepath.Join(tempDir, "non_existent.json"),
			},
			wantErr:  true,
			wantCode: codes.InvalidArgument,
		},
		{
			name: "rejected directory as credentials file",
			params: map[string]string{
				"credentials": t.TempDir(),
			},
			wantErr:    true,
			wantCode:   codes.InvalidArgument,
			wantErrMsg: "is not a regular file",
		},
		{
			name: "rejected non-json file",
			params: map[string]string{
				"credentials": nonJSONFile,
			},
			wantErr:  true,
			wantCode: codes.InvalidArgument,
		},
		{
			name: "rejected invalid non-string type in credentials_json",
			params: map[string]string{
				"credentials_json": `{"type": 123}`,
			},
			wantErr:    true,
			wantCode:   codes.InvalidArgument,
			wantErrMsg: "failed to parse credentials JSON",
		},
		{
			name: "rejected empty file",
			params: map[string]string{
				"credentials": emptyFile,
			},
			wantErr:    true,
			wantCode:   codes.InvalidArgument,
			wantErrMsg: "credentials data is empty",
		},
		{
			name: "rejected whitespace-only file",
			params: map[string]string{
				"credentials": whitespaceFile,
			},
			wantErr:    true,
			wantCode:   codes.InvalidArgument,
			wantErrMsg: "credentials data is empty",
		},
		{
			name: "rejected file exceeding maxCredentialFileSize",
			params: map[string]string{
				"credentials": largeFile,
			},
			wantErr:    true,
			wantCode:   codes.InvalidArgument,
			wantErrMsg: "exceeds maximum allowed size",
		},
		{
			name: "rejected both credentials and credentials_json",
			params: map[string]string{
				"credentials":      serviceAccountFile,
				"credentials_json": validServiceAccount,
			},
			wantErr:    true,
			wantCode:   codes.InvalidArgument,
			wantErrMsg: "cannot specify both 'credentials' and 'credentials_json'",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := ConnectorConfig{
				Project:  "test-project",
				Instance: "test-instance",
				Database: "test-database",
				Params:   tc.params,
			}
			c, err := createConnector(&Driver{}, cfg)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil")
				}
				if g, w := spanner.ErrCode(err), tc.wantCode; g != w {
					t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
				}
				if tc.wantErrMsg != "" && !strings.Contains(err.Error(), tc.wantErrMsg) {
					t.Errorf("error message mismatch\nGot:  %v\nWant substring: %v", err.Error(), tc.wantErrMsg)
				}
			} else {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if c == nil {
					t.Fatalf("expected connector, got nil")
				}
				if tc.wantOptionType != "" {
					verifyCredentialOption(t, c.options, tc.wantOptionType, tc.wantFile, tc.wantJSON)
				}
			}
		})
	}
}

func TestConnectorConfig_ConfiguredConnectionStateReadsFromInitialValues(t *testing.T) {
	connectorConfig := ConnectorConfig{
		Project:  "test-project",
		Instance: "test-instance",
		Database: "test-database",
		Params: map[string]string{
			"connect_timeout":         "250ms",
			"statement_cache_size":    "123",
			"disable_statement_cache": "true",
		},
	}
	connector, err := createConnector(&Driver{}, connectorConfig)
	if err != nil {
		t.Fatalf("createConnector failed: %v", err)
	}
	state := connector.configuredConnectionState()
	if g, w := propertyConnectTimeout.GetValueOrDefault(state), 250*time.Millisecond; g != w {
		t.Errorf("propertyConnectTimeout mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyStatementCacheSize.GetValueOrDefault(state), 123; g != w {
		t.Errorf("propertyStatementCacheSize mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyDisableStatementCache.GetValueOrDefault(state), true; g != w {
		t.Errorf("propertyDisableStatementCache mismatch\nGot:  %v\nWant: %v", g, w)
	}
}
