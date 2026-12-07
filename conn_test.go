// Copyright 2025 Google LLC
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
	"errors"
	"reflect"
	"testing"
	"time"

	"cloud.google.com/go/spanner"
	"cloud.google.com/go/spanner/admin/database/apiv1/databasepb"
	"cloud.google.com/go/spanner/apiv1/spannerpb"
	"github.com/googleapis/go-sql-spanner/connectionstate"
	"github.com/googleapis/go-sql-spanner/parser"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestApplyStatementScopedValues(t *testing.T) {
	t.Parallel()

	c := &conn{
		logger: noopLogger,
		state:  createInitialConnectionState(connectionstate.TypeNonTransactional, map[string]connectionstate.ConnectionPropertyValue{}),
	}
	if g, w := propertyIsolationLevel.GetValueOrDefault(c.state), sql.LevelDefault; g != w {
		t.Fatalf("default isolation level mismatch\n Got: %v\nWant: %v", g, w)
	}

	// Add a statement-scoped connection property value for isolation_level.
	cleanup, err := c.applyStatementScopedValues(&ExecOptions{
		PropertyValues: []PropertyValue{
			CreatePropertyValue("isolation_level", "repeatable read"),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if g, w := propertyIsolationLevel.GetValueOrDefault(c.state), sql.LevelRepeatableRead; g != w {
		t.Fatalf("statement isolation level mismatch\n Got: %v\nWant: %v", g, w)
	}
	// Clean up the statement-scoped connection properties.
	cleanup()

	// The isolation level should now be back to default.
	if g, w := propertyIsolationLevel.GetValueOrDefault(c.state), sql.LevelDefault; g != w {
		t.Fatalf("default isolation level mismatch\n Got: %v\nWant: %v", g, w)
	}
}

func TestApplyStatementScopedValuesWithInvalidValue(t *testing.T) {
	t.Parallel()

	c := &conn{
		logger: noopLogger,
		state:  createInitialConnectionState(connectionstate.TypeNonTransactional, map[string]connectionstate.ConnectionPropertyValue{}),
	}

	// Add a statement-scoped connection property value for isolation_level with an invalid value.
	_, err := c.applyStatementScopedValues(&ExecOptions{
		PropertyValues: []PropertyValue{
			CreatePropertyValue("isolation_level", "not an isolation level"),
		},
	})
	if g, w := status.Code(err), codes.InvalidArgument; g != w {
		t.Fatalf("error mismatch\n Got: %v\nWant: %v", g, w)
	}
	if g, w := propertyIsolationLevel.GetValueOrDefault(c.state), sql.LevelDefault; g != w {
		t.Fatalf("statement isolation level mismatch\n Got: %v\nWant: %v", g, w)
	}
}

func TestApplyStatementScopedValuesWithUnknownProperty(t *testing.T) {
	t.Parallel()

	c := &conn{
		logger: noopLogger,
		state:  createInitialConnectionState(connectionstate.TypeNonTransactional, map[string]connectionstate.ConnectionPropertyValue{}),
	}

	// Add a statement-scoped connection property value for an unknown property without an extension.
	_, err := c.applyStatementScopedValues(&ExecOptions{
		PropertyValues: []PropertyValue{
			CreatePropertyValue("non_existing_property", "some-value"),
		},
	})
	if g, w := status.Code(err), codes.InvalidArgument; g != w {
		t.Fatalf("error mismatch\n Got: %v\nWant: %v", g, w)
	}
	if g, w := propertyIsolationLevel.GetValueOrDefault(c.state), sql.LevelDefault; g != w {
		t.Fatalf("statement isolation level mismatch\n Got: %v\nWant: %v", g, w)
	}
}

func TestApplyStatementScopedValuesWithExtension(t *testing.T) {
	t.Parallel()

	c := &conn{
		logger: noopLogger,
		state:  createInitialConnectionState(connectionstate.TypeNonTransactional, map[string]connectionstate.ConnectionPropertyValue{}),
	}

	// Add a statement-scoped connection property value for an unknown property with an extension.
	// Property values for unknown properties with an extension are allowed.
	propValue := PropertyValue{
		Identifier: parser.Identifier{Parts: []string{"my_extension", "my_property"}},
		Value:      "some-value",
	}
	cleanup, err := c.applyStatementScopedValues(&ExecOptions{
		PropertyValues: []PropertyValue{propValue},
	})
	if g, w := status.Code(err), codes.OK; g != w {
		t.Fatalf("error mismatch\n Got: %v\nWant: %v", g, w)
	}
	val, ok, err := c.state.GetValue("my_extension", "my_property")
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("missing my_extension.my_property")
	}
	if g, w := val, "some-value"; g != w {
		t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
	}
	cleanup()

	// The value should now be gone.
	_, ok, err = c.state.GetValue("my_extension", "my_property")
	if g, w := status.Code(err), codes.InvalidArgument; g != w {
		t.Fatalf("error mismatch\n Got: %v\nWant: %v", g, w)
	}
	if ok {
		t.Fatal("got unexpected value for my_extension.my_property")
	}
}

func TestInErrorTxBehavior_Dialects(t *testing.T) {
	t.Parallel()

	t.Run("GoogleSQL_Default", func(t *testing.T) {
		c := &conn{
			logger: noopLogger,
			state:  createInitialConnectionStateWithDialect(databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL, connectionstate.TypeNonTransactional, nil),
		}
		if g, w := c.InErrorTxBehavior(), connectionstate.InErrorTxBehaviorAllowCommands; g != w {
			t.Errorf("GoogleSQL default in_error_tx_behavior mismatch\nGot:  %v\nWant: %v", g, w)
		}
	})

	t.Run("PostgreSQL_Default", func(t *testing.T) {
		c := &conn{
			logger: noopLogger,
			state:  createInitialConnectionStateWithDialect(databasepb.DatabaseDialect_POSTGRESQL, connectionstate.TypeTransactional, nil),
		}
		if g, w := c.InErrorTxBehavior(), connectionstate.InErrorTxBehaviorAllowCommands; g != w {
			t.Errorf("PostgreSQL default in_error_tx_behavior mismatch\nGot:  %v\nWant: %v", g, w)
		}
	})

	t.Run("SetInErrorTxBehavior", func(t *testing.T) {
		c := &conn{
			logger: noopLogger,
			state:  createInitialConnectionStateWithDialect(databasepb.DatabaseDialect_POSTGRESQL, connectionstate.TypeTransactional, nil),
		}
		if err := c.SetInErrorTxBehavior(connectionstate.InErrorTxBehaviorAllowCommands); err != nil {
			t.Fatalf("SetInErrorTxBehavior failed: %v", err)
		}
		if g, w := c.InErrorTxBehavior(), connectionstate.InErrorTxBehaviorAllowCommands; g != w {
			t.Errorf("updated in_error_tx_behavior mismatch\nGot:  %v\nWant: %v", g, w)
		}
	})
}

func TestDatabaseDialect(t *testing.T) {
	t.Parallel()

	pGoogleSQL, err := parser.NewStatementParser(databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL, 0)
	if err != nil {
		t.Fatalf("failed to create GoogleSQL parser: %v", err)
	}
	pPostgreSQL, err := parser.NewStatementParser(databasepb.DatabaseDialect_POSTGRESQL, 0)
	if err != nil {
		t.Fatalf("failed to create PostgreSQL parser: %v", err)
	}

	stateGoogleSQL := createInitialConnectionStateWithDialect(databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL, connectionstate.TypeNonTransactional, nil)
	statePostgreSQL := createInitialConnectionStateWithDialect(databasepb.DatabaseDialect_POSTGRESQL, connectionstate.TypeTransactional, nil)
	stateUnspecified := createConfiguredConnectionState(nil)

	tests := []struct {
		name        string
		conn        *conn
		wantDialect databasepb.DatabaseDialect
		wantIsPG    bool
	}{
		{
			name:        "NilConn",
			conn:        nil,
			wantDialect: databasepb.DatabaseDialect_DATABASE_DIALECT_UNSPECIFIED,
			wantIsPG:    false,
		},
		{
			name:        "EmptyConn",
			conn:        &conn{},
			wantDialect: databasepb.DatabaseDialect_DATABASE_DIALECT_UNSPECIFIED,
			wantIsPG:    false,
		},
		{
			name: "State_GoogleSQL_NoParser",
			conn: &conn{
				state: stateGoogleSQL,
			},
			wantDialect: databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL,
			wantIsPG:    false,
		},
		{
			name: "State_PostgreSQL_NoParser",
			conn: &conn{
				state: statePostgreSQL,
			},
			wantDialect: databasepb.DatabaseDialect_POSTGRESQL,
			wantIsPG:    true,
		},
		{
			name: "Parser_GoogleSQL_NoState",
			conn: &conn{
				parser: pGoogleSQL,
			},
			wantDialect: databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL,
			wantIsPG:    false,
		},
		{
			name: "Parser_PostgreSQL_NoState",
			conn: &conn{
				parser: pPostgreSQL,
			},
			wantDialect: databasepb.DatabaseDialect_POSTGRESQL,
			wantIsPG:    true,
		},
		{
			name: "Precedence_StatePostgreSQL_Overrides_ParserGoogleSQL",
			conn: &conn{
				state:  statePostgreSQL,
				parser: pGoogleSQL,
			},
			wantDialect: databasepb.DatabaseDialect_POSTGRESQL,
			wantIsPG:    true,
		},
		{
			name: "Precedence_StateGoogleSQL_Overrides_ParserPostgreSQL",
			conn: &conn{
				state:  stateGoogleSQL,
				parser: pPostgreSQL,
			},
			wantDialect: databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL,
			wantIsPG:    false,
		},
		{
			name: "Fallback_StateUnspecified_FallsBackToParserPostgreSQL",
			conn: &conn{
				state:  stateUnspecified,
				parser: pPostgreSQL,
			},
			wantDialect: databasepb.DatabaseDialect_POSTGRESQL,
			wantIsPG:    true,
		},
		{
			name: "Fallback_StateUnspecified_FallsBackToParserGoogleSQL",
			conn: &conn{
				state:  stateUnspecified,
				parser: pGoogleSQL,
			},
			wantDialect: databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL,
			wantIsPG:    false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if g, w := tc.conn.DatabaseDialect(), tc.wantDialect; g != w {
				t.Errorf("DatabaseDialect mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := tc.conn.isPostgreSQL(), tc.wantIsPG; g != w {
				t.Errorf("isPostgreSQL mismatch\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func TestCreateDatabaseDialect(t *testing.T) {
	t.Parallel()

	stateGoogleSQL := createInitialConnectionStateWithDialect(databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL, connectionstate.TypeNonTransactional, nil)
	statePostgreSQL := createInitialConnectionStateWithDialect(databasepb.DatabaseDialect_POSTGRESQL, connectionstate.TypeTransactional, nil)

	stateGoogleSQLOverridePG := createInitialConnectionStateWithDialect(databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL, connectionstate.TypeNonTransactional, map[string]connectionstate.ConnectionPropertyValue{
		propertyDialect.Key(): propertyDialect.CreateTypedInitialValue(databasepb.DatabaseDialect_POSTGRESQL),
	})
	statePostgreSQLOverrideGoogle := createInitialConnectionStateWithDialect(databasepb.DatabaseDialect_POSTGRESQL, connectionstate.TypeTransactional, map[string]connectionstate.ConnectionPropertyValue{
		propertyDialect.Key(): propertyDialect.CreateTypedInitialValue(databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL),
	})

	tests := []struct {
		name        string
		conn        *conn
		wantDialect databasepb.DatabaseDialect
	}{
		{
			name:        "NilConn",
			conn:        nil,
			wantDialect: databasepb.DatabaseDialect_DATABASE_DIALECT_UNSPECIFIED,
		},
		{
			name:        "EmptyConn",
			conn:        &conn{},
			wantDialect: databasepb.DatabaseDialect_DATABASE_DIALECT_UNSPECIFIED,
		},
		{
			name:        "Fallback_GoogleSQL",
			conn:        &conn{state: stateGoogleSQL},
			wantDialect: databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL,
		},
		{
			name:        "Fallback_PostgreSQL",
			conn:        &conn{state: statePostgreSQL},
			wantDialect: databasepb.DatabaseDialect_POSTGRESQL,
		},
		{
			name:        "Override_GoogleSQL_To_PostgreSQL",
			conn:        &conn{state: stateGoogleSQLOverridePG},
			wantDialect: databasepb.DatabaseDialect_POSTGRESQL,
		},
		{
			name:        "Override_PostgreSQL_To_GoogleSQL",
			conn:        &conn{state: statePostgreSQLOverrideGoogle},
			wantDialect: databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if g, w := tc.conn.createDatabaseDialect(), tc.wantDialect; g != w {
				t.Errorf("createDatabaseDialect mismatch\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func TestLastDDLOperationID(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		conn         *conn
		setOpID      string
		wantInitial  string
		wantAfterSet string
	}{
		{
			name:         "NilState",
			conn:         &conn{},
			setOpID:      "operations/test-op",
			wantInitial:  "",
			wantAfterSet: "",
		},
		{
			name: "PopulatedState",
			conn: &conn{
				state: createInitialConnectionState(connectionstate.TypeNonTransactional, nil),
			},
			setOpID:      "projects/test-project/instances/test-instance/databases/test-db/operations/op-12345",
			wantInitial:  "",
			wantAfterSet: "projects/test-project/instances/test-instance/databases/test-db/operations/op-12345",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if g, w := tc.conn.LastDDLOperationID(), tc.wantInitial; g != w {
				t.Errorf("initial LastDDLOperationID mismatch\nGot:  %v\nWant: %v", g, w)
			}
			tc.conn.setLastDDLOperationID(tc.setOpID)
			if g, w := tc.conn.LastDDLOperationID(), tc.wantAfterSet; g != w {
				t.Errorf("after set LastDDLOperationID mismatch\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func TestConn_BeginTransactions_Error(t *testing.T) {
	t.Parallel()

	canceledContext, cancel := context.WithCancel(context.Background())
	cancel()

	testCases := []struct {
		name         string
		dialect      databasepb.DatabaseDialect
		activeTx     bool
		activeBatch  bool
		resetRetry   bool
		useCanceled  bool
		beginFunc    func(connection *conn, ctx context.Context) (driver.Tx, error)
		wantErr      error
		wantErrCode  codes.Code
		wantSQLState string
	}{
		{
			name:        "ReadOnlyTransaction_GoogleSQL_Canceled",
			dialect:     databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL,
			useCanceled: true,
			beginFunc: func(connection *conn, ctx context.Context) (driver.Tx, error) {
				return connection.BeginReadOnlyTransaction(ctx, &ReadOnlyTransactionOptions{}, nil)
			},
			wantErr:     context.Canceled,
			wantErrCode: codes.Unknown,
		},
		{
			name:        "ReadOnlyTransaction_PostgreSQL_Canceled",
			dialect:     databasepb.DatabaseDialect_POSTGRESQL,
			useCanceled: true,
			beginFunc: func(connection *conn, ctx context.Context) (driver.Tx, error) {
				return connection.BeginReadOnlyTransaction(ctx, &ReadOnlyTransactionOptions{}, nil)
			},
			wantErr:      context.Canceled,
			wantErrCode:  codes.Unknown,
			wantSQLState: "XX000",
		},
		{
			name:        "ReadWriteTransaction_GoogleSQL_Canceled",
			dialect:     databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL,
			useCanceled: true,
			beginFunc: func(connection *conn, ctx context.Context) (driver.Tx, error) {
				return connection.BeginReadWriteTransaction(ctx, &ReadWriteTransactionOptions{}, nil)
			},
			wantErr:     context.Canceled,
			wantErrCode: codes.Unknown,
		},
		{
			name:        "ReadWriteTransaction_PostgreSQL_Canceled",
			dialect:     databasepb.DatabaseDialect_POSTGRESQL,
			useCanceled: true,
			beginFunc: func(connection *conn, ctx context.Context) (driver.Tx, error) {
				return connection.BeginReadWriteTransaction(ctx, &ReadWriteTransactionOptions{}, nil)
			},
			wantErr:      context.Canceled,
			wantErrCode:  codes.Unknown,
			wantSQLState: "XX000",
		},
		{
			name:     "ReadOnlyTransaction_GoogleSQL_AlreadyInTx",
			dialect:  databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL,
			activeTx: true,
			beginFunc: func(connection *conn, ctx context.Context) (driver.Tx, error) {
				return connection.BeginReadOnlyTransaction(ctx, &ReadOnlyTransactionOptions{}, nil)
			},
			wantErrCode: codes.FailedPrecondition,
		},
		{
			name:     "ReadOnlyTransaction_PostgreSQL_AlreadyInTx",
			dialect:  databasepb.DatabaseDialect_POSTGRESQL,
			activeTx: true,
			beginFunc: func(connection *conn, ctx context.Context) (driver.Tx, error) {
				return connection.BeginReadOnlyTransaction(ctx, &ReadOnlyTransactionOptions{}, nil)
			},
			wantErrCode:  codes.FailedPrecondition,
			wantSQLState: "XX000",
		},
		{
			name:     "ReadWriteTransaction_GoogleSQL_AlreadyInTx",
			dialect:  databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL,
			activeTx: true,
			beginFunc: func(connection *conn, ctx context.Context) (driver.Tx, error) {
				return connection.BeginReadWriteTransaction(ctx, &ReadWriteTransactionOptions{}, nil)
			},
			wantErrCode: codes.FailedPrecondition,
		},
		{
			name:     "ReadWriteTransaction_PostgreSQL_AlreadyInTx",
			dialect:  databasepb.DatabaseDialect_POSTGRESQL,
			activeTx: true,
			beginFunc: func(connection *conn, ctx context.Context) (driver.Tx, error) {
				return connection.BeginReadWriteTransaction(ctx, &ReadWriteTransactionOptions{}, nil)
			},
			wantErrCode:  codes.FailedPrecondition,
			wantSQLState: "XX000",
		},
		{
			name:        "ReadOnlyTransaction_GoogleSQL_InBatch",
			dialect:     databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL,
			activeBatch: true,
			beginFunc: func(connection *conn, ctx context.Context) (driver.Tx, error) {
				return connection.BeginReadOnlyTransaction(ctx, &ReadOnlyTransactionOptions{}, nil)
			},
			wantErrCode: codes.FailedPrecondition,
		},
		{
			name:        "ReadWriteTransaction_PostgreSQL_InBatch",
			dialect:     databasepb.DatabaseDialect_POSTGRESQL,
			activeBatch: true,
			beginFunc: func(connection *conn, ctx context.Context) (driver.Tx, error) {
				return connection.BeginReadWriteTransaction(ctx, &ReadWriteTransactionOptions{}, nil)
			},
			wantErrCode:  codes.FailedPrecondition,
			wantSQLState: "XX000",
		},
		{
			name:       "ReadOnlyTransaction_GoogleSQL_ResetRetryWithoutTx",
			dialect:    databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL,
			resetRetry: true,
			beginFunc: func(connection *conn, ctx context.Context) (driver.Tx, error) {
				return connection.BeginReadOnlyTransaction(ctx, &ReadOnlyTransactionOptions{}, nil)
			},
			wantErrCode: codes.FailedPrecondition,
		},
		{
			name:       "ReadOnlyTransaction_PostgreSQL_ResetRetryWithoutTx",
			dialect:    databasepb.DatabaseDialect_POSTGRESQL,
			resetRetry: true,
			beginFunc: func(connection *conn, ctx context.Context) (driver.Tx, error) {
				return connection.BeginReadOnlyTransaction(ctx, &ReadOnlyTransactionOptions{}, nil)
			},
			wantErrCode:  codes.FailedPrecondition,
			wantSQLState: "XX000",
		},
		{
			name:       "ReadWriteTransaction_GoogleSQL_ResetRetryWithoutTx",
			dialect:    databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL,
			resetRetry: true,
			beginFunc: func(connection *conn, ctx context.Context) (driver.Tx, error) {
				return connection.BeginReadWriteTransaction(ctx, &ReadWriteTransactionOptions{}, nil)
			},
			wantErrCode: codes.FailedPrecondition,
		},
		{
			name:       "ReadWriteTransaction_PostgreSQL_ResetRetryWithoutTx",
			dialect:    databasepb.DatabaseDialect_POSTGRESQL,
			resetRetry: true,
			beginFunc: func(connection *conn, ctx context.Context) (driver.Tx, error) {
				return connection.BeginReadWriteTransaction(ctx, &ReadWriteTransactionOptions{}, nil)
			},
			wantErrCode:  codes.FailedPrecondition,
			wantSQLState: "XX000",
		},
		{
			name:    "ReadOnlyTransaction_GoogleSQL_NilOptions",
			dialect: databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL,
			beginFunc: func(connection *conn, ctx context.Context) (driver.Tx, error) {
				return connection.BeginReadOnlyTransaction(ctx, nil, nil)
			},
		},
		{
			name:    "ReadOnlyTransaction_PostgreSQL_NilOptions",
			dialect: databasepb.DatabaseDialect_POSTGRESQL,
			beginFunc: func(connection *conn, ctx context.Context) (driver.Tx, error) {
				return connection.BeginReadOnlyTransaction(ctx, nil, nil)
			},
		},
		{
			name:    "ReadWriteTransaction_GoogleSQL_NilOptions",
			dialect: databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL,
			beginFunc: func(connection *conn, ctx context.Context) (driver.Tx, error) {
				return connection.BeginReadWriteTransaction(ctx, nil, nil)
			},
		},
		{
			name:    "ReadWriteTransaction_PostgreSQL_NilOptions",
			dialect: databasepb.DatabaseDialect_POSTGRESQL,
			beginFunc: func(connection *conn, ctx context.Context) (driver.Tx, error) {
				return connection.BeginReadWriteTransaction(ctx, nil, nil)
			},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			statementParser, err := parser.NewStatementParser(testCase.dialect, 0)
			if err != nil {
				t.Fatalf("failed to create parser: %v", err)
			}
			connection := &conn{
				parser:        statementParser,
				state:         createInitialConnectionStateWithDialect(testCase.dialect, connectionstate.TypeTransactional, nil),
				resetForRetry: testCase.resetRetry,
			}
			if testCase.activeTx {
				connection.tx = &delegatingTransaction{}
			}
			if testCase.activeBatch {
				connection.batch = &batch{}
			}
			ctx := context.Background()
			if testCase.useCanceled {
				ctx = canceledContext
			}
			transaction, err := testCase.beginFunc(connection, ctx)
			if testCase.wantErr == nil && testCase.wantErrCode == codes.OK {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if transaction == nil {
					t.Fatal("expected non-nil transaction")
				}
				if err := transaction.Rollback(); err != nil {
					t.Fatalf("unexpected rollback error: %v", err)
				}
				return
			}
			if transaction != nil {
				_ = transaction.Rollback()
				t.Fatalf("expected nil transaction, got: %v", transaction)
			}
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			if testCase.wantErr != nil {
				if g, w := errors.Is(err, testCase.wantErr), true; g != w {
					t.Fatalf("errors.Is(err, %v) mismatch\nGot:  %v\nWant: %v", testCase.wantErr, g, w)
				}
			}
			if g, w := spanner.ErrCode(err), testCase.wantErrCode; g != w {
				t.Fatalf("error code mismatch\nGot:  %v\nWant: %v", g, w)
			}
			var pgErr *pgError
			if testCase.wantSQLState != "" {
				if !errors.As(err, &pgErr) {
					t.Fatalf("expected *pgError, got %T (%v)", err, err)
				}
				if g, w := pgErr.code, testCase.wantSQLState; g != w {
					t.Errorf("SQLSTATE mismatch\nGot:  %v\nWant: %v", g, w)
				}
			} else if errors.As(err, &pgErr) {
				t.Errorf("expected non-pgError for GoogleSQL, got %T (%v)", err, err)
			}
		})
	}
}

func TestConn_ResetSession_ClearsResetForRetry(t *testing.T) {
	t.Parallel()

	connection := &conn{
		state:         createInitialConnectionState(connectionstate.TypeTransactional, nil),
		resetForRetry: true,
	}
	if err := connection.ResetSession(context.Background()); err != nil {
		t.Fatalf("ResetSession failed: %v", err)
	}
	if g, w := connection.resetForRetry, false; g != w {
		t.Errorf("resetForRetry mismatch after ResetSession\nGot:  %v\nWant: %v", g, w)
	}
	// Ensure nil options helpers remain safe to invoke.
	connection.setReadWriteTransactionOptions(nil)
	connection.setReadOnlyTransactionOptions(nil)
	connection.setBatchReadOnlyTransactionOptions(nil)
}

func TestConn_BeginTransactions_CloseCallback(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name       string
		readOnly   bool
		commitTx   bool
		nilClose   bool
		wantCalled int
	}{
		{
			name:       "ReadOnly_Commit",
			readOnly:   true,
			commitTx:   true,
			wantCalled: 1,
		},
		{
			name:       "ReadOnly_Rollback",
			readOnly:   true,
			commitTx:   false,
			wantCalled: 1,
		},
		{
			name:       "ReadWrite_Commit",
			readOnly:   false,
			commitTx:   true,
			wantCalled: 1,
		},
		{
			name:       "ReadWrite_Rollback",
			readOnly:   false,
			commitTx:   false,
			wantCalled: 1,
		},
		{
			name:       "ReadOnly_NilClose",
			readOnly:   true,
			commitTx:   true,
			nilClose:   true,
			wantCalled: 0,
		},
		{
			name:       "ReadWrite_NilClose",
			readOnly:   false,
			commitTx:   false,
			nilClose:   true,
			wantCalled: 0,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			connection := &conn{
				state: createInitialConnectionState(connectionstate.TypeTransactional, nil),
			}
			closeCalls := 0
			var closeFn func()
			if !testCase.nilClose {
				closeFn = func() {
					closeCalls++
				}
			}

			var tx driver.Tx
			var err error
			if testCase.readOnly {
				tx, err = connection.BeginReadOnlyTransaction(context.Background(), &ReadOnlyTransactionOptions{}, closeFn)
			} else {
				tx, err = connection.BeginReadWriteTransaction(context.Background(), &ReadWriteTransactionOptions{}, closeFn)
			}
			if err != nil {
				t.Fatalf("failed to begin transaction: %v", err)
			}
			if testCase.commitTx {
				if err := tx.Commit(); err != nil {
					t.Fatalf("commit failed: %v", err)
				}
			} else {
				if err := tx.Rollback(); err != nil {
					t.Fatalf("rollback failed: %v", err)
				}
			}
			if g, w := closeCalls, testCase.wantCalled; g != w {
				t.Fatalf("close callback count mismatch\nGot:  %v\nWant: %v", g, w)
			}

			// A subsequent BeginTx on the same connection must not reuse the previous close callback.
			nextTx, err := connection.BeginTx(context.Background(), driver.TxOptions{ReadOnly: testCase.readOnly})
			if err != nil {
				t.Fatalf("subsequent BeginTx failed: %v", err)
			}
			if err := nextTx.Commit(); err != nil {
				t.Fatalf("subsequent Commit failed: %v", err)
			}
			if g, w := closeCalls, testCase.wantCalled; g != w {
				t.Fatalf("close callback count changed on subsequent BeginTx\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func TestConn_InternalExecOptionsProperties_HiddenAndNonNil(t *testing.T) {
	t.Parallel()

	internalProps := []connectionstate.ConnectionProperty{
		propertyDecodeOption,
		propertyReturnResultSetMetadata,
		propertyReturnResultSetStats,
		propertyDirectExecuteQuery,
		propertyDirectExecuteContext,
		propertyQueryMetadata,
		propertyPartitionQuery,
		propertyPartitionBytes,
		propertyExecutePartition,
		propertyQueryMode,
		propertyExecDataBoostEnabled,
		propertyLastStatement,
		propertyExecQueryOptions,
	}

	state := createInitialConnectionState(connectionstate.TypeNonTransactional, nil)
	for _, prop := range internalProps {
		if prop == nil || reflect.ValueOf(prop).IsNil() {
			t.Fatalf("expected internal connection property to be non-nil")
		}
		if g, w := prop.Internal(), true; g != w {
			t.Errorf("Internal() mismatch for %q\nGot:  %v\nWant: %v", prop.Key(), g, w)
		}
		if _, err := state.FindProperty("", prop.Key()); err == nil {
			t.Errorf("expected FindProperty(%q) to fail for internal property, got nil", prop.Key())
		}
	}
}

func TestConn_ApplyExecOptionsToState_PrecedenceAndNoAliasing(t *testing.T) {
	t.Parallel()

	connDirectedRead := &spannerpb.DirectedReadOptions{
		Replicas: &spannerpb.DirectedReadOptions_IncludeReplicas_{
			IncludeReplicas: &spannerpb.DirectedReadOptions_IncludeReplicas{
				ReplicaSelections: []*spannerpb.DirectedReadOptions_ReplicaSelection{
					{Location: "us-central1", Type: spannerpb.DirectedReadOptions_ReplicaSelection_READ_ONLY},
				},
			},
		},
	}
	stmtDirectedRead := &spannerpb.DirectedReadOptions{
		Replicas: &spannerpb.DirectedReadOptions_IncludeReplicas_{
			IncludeReplicas: &spannerpb.DirectedReadOptions_IncludeReplicas{
				ReplicaSelections: []*spannerpb.DirectedReadOptions_ReplicaSelection{
					{Location: "us-east1", Type: spannerpb.DirectedReadOptions_ReplicaSelection_READ_ONLY},
				},
			},
		},
	}
	stmtQueryOptions := &spannerpb.ExecuteSqlRequest_QueryOptions{
		OptimizerVersion:           "2",
		OptimizerStatisticsPackage: "pkg_stmt",
	}

	c := &conn{
		logger: noopLogger,
		state:  createInitialConnectionState(connectionstate.TypeNonTransactional, nil),
	}
	if err := c.SetDirectedReadOptions(connDirectedRead); err != nil {
		t.Fatalf("SetDirectedReadOptions failed: %v", err)
	}
	if err := propertyOptimizerVersion.SetValue(c.state, "1", connectionstate.ContextUser); err != nil {
		t.Fatalf("SetValue(optimizer_version) failed: %v", err)
	}

	// Nil ExecOptions is a no-op.
	if err := c.applyExecOptionsToState(nil); err != nil {
		t.Fatalf("applyExecOptionsToState(nil) failed: %v", err)
	}

	// Typed ExecOptions fields override PropertyValues, which override connection state.
	opts := &ExecOptions{
		DecodeOption:            DecodeOptionProto,
		DecodeToNativeArrays:    true,
		ReturnResultSetMetadata: true,
		ReturnResultSetStats:    true,
		DirectExecuteQuery:      true,
		AutocommitDMLMode:       PartitionedNonAtomic,
		PropertyValues: []PropertyValue{
			CreatePropertyValue("statement_tag", "prop_tag"),
			CreatePropertyValue("optimizer_statistics_package", "pkg_prop"),
		},
		QueryOptions: spanner.QueryOptions{
			RequestTag:          "typed_tag",
			Priority:            spannerpb.RequestOptions_PRIORITY_HIGH,
			DirectedReadOptions: stmtDirectedRead,
			Options:             stmtQueryOptions,
			LastStatement:       true,
		},
		TransactionOptions: spanner.TransactionOptions{
			TransactionTag:         "tx_tag",
			CommitPriority:         spannerpb.RequestOptions_PRIORITY_MEDIUM,
			BeginTransactionOption: spanner.ExplicitBeginTransaction,
		},
		PartitionedQueryOptions: PartitionedQueryOptions{
			AutoPartitionQuery: true,
			MaxParallelism:     4,
			PartitionQuery:     true,
			PartitionOptions: spanner.PartitionOptions{
				MaxPartitions:  10,
				PartitionBytes: 1024,
			},
		},
	}

	if err := c.applyExecOptionsToState(opts); err != nil {
		t.Fatalf("applyExecOptionsToState failed: %v", err)
	}

	if g, w := propertyStatementTag.GetValueOrDefault(c.state), "typed_tag"; g != w {
		t.Errorf("statement_tag mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyDecodeOption.GetValueOrDefault(c.state), DecodeOptionProto; g != w {
		t.Errorf("decode_option mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyDecodeToNativeArrays.GetValueOrDefault(c.state), true; g != w {
		t.Errorf("decode_to_native_arrays mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyLastStatement.GetValueOrDefault(c.state), true; g != w {
		t.Errorf("last_statement mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyPartitionBytes.GetValueOrDefault(c.state), int64(1024); g != w {
		t.Errorf("partition_bytes mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyMaxPartitions.GetValueOrDefault(c.state), 10; g != w {
		t.Errorf("max_partitions mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyReturnResultSetMetadata.GetValueOrDefault(c.state), true; g != w {
		t.Errorf("return_result_set_metadata mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyReturnResultSetStats.GetValueOrDefault(c.state), true; g != w {
		t.Errorf("return_result_set_stats mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyDirectExecuteQuery.GetValueOrDefault(c.state), true; g != w {
		t.Errorf("direct_execute_query mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyAutocommitDmlMode.GetValueOrDefault(c.state), PartitionedNonAtomic; g != w {
		t.Errorf("autocommit_dml_mode mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyRpcPriority.GetValueOrDefault(c.state), spannerpb.RequestOptions_PRIORITY_HIGH; g != w {
		t.Errorf("rpc_priority mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyTransactionTag.GetValueOrDefault(c.state), "tx_tag"; g != w {
		t.Errorf("transaction_tag mismatch\nGot:  %q\nWant: %q", g, w)
	}
	if g, w := propertyCommitPriority.GetValueOrDefault(c.state), spannerpb.RequestOptions_PRIORITY_MEDIUM; g != w {
		t.Errorf("commit_priority mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyBeginTransactionOption.GetValueOrDefault(c.state), spanner.ExplicitBeginTransaction; g != w {
		t.Errorf("begin_transaction_option mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyAutoPartitionMode.GetValueOrDefault(c.state), true; g != w {
		t.Errorf("auto_partition_mode mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyMaxPartitionedParallelism.GetValueOrDefault(c.state), 4; g != w {
		t.Errorf("max_partitioned_parallelism mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyPartitionQuery.GetValueOrDefault(c.state), true; g != w {
		t.Errorf("partition_query mismatch\nGot:  %v\nWant: %v", g, w)
	}

	// Mutating the built QueryOptions protos must not mutate connection state or caller ExecOptions.
	qo := c.buildQueryOptions()
	if qo.Options == nil || qo.Options.OptimizerVersion != "2" || qo.Options.OptimizerStatisticsPackage != "pkg_stmt" {
		t.Fatalf("unexpected built QueryOptions.Options: %v", qo.Options)
	}
	qo.Options.OptimizerVersion = "mutated"
	qo.DirectedReadOptions.GetIncludeReplicas().ReplicaSelections = nil
	if g, w := stmtQueryOptions.OptimizerVersion, "2"; g != w {
		t.Errorf("caller QueryOptions.Options was mutated\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := len(stmtDirectedRead.GetIncludeReplicas().GetReplicaSelections()), 1; g != w {
		t.Errorf("caller DirectedReadOptions was mutated\nGot:  %v\nWant: %v", g, w)
	}

	c.state.ClearStatementScopedValues()

	// Connection-level state must remain intact after clearing statement-scoped values.
	if g, w := propertyStatementTag.GetValueOrDefault(c.state), ""; g != w {
		t.Errorf("statement_tag after clear mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyOptimizerVersion.GetValueOrDefault(c.state), "1"; g != w {
		t.Errorf("optimizer_version after clear mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := propertyOptimizerStatisticsPackage.GetValueOrDefault(c.state), ""; g != w {
		t.Errorf("optimizer_statistics_package after clear mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if !proto.Equal(c.DirectedReadOptions(), connDirectedRead) {
		t.Errorf("connection DirectedReadOptions mutated\nGot:  %v\nWant: %v", c.DirectedReadOptions(), connDirectedRead)
	}
}

func TestConn_ApplyExecOptionsToState_ErrorCleanup(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		opts     *ExecOptions
		wantCode codes.Code
	}{
		{
			name: "invalid PropertyValues",
			opts: &ExecOptions{
				QueryOptions: spanner.QueryOptions{RequestTag: "leaked"},
				PropertyValues: []PropertyValue{
					CreatePropertyValue("statement_tag", "leaked_prop"),
					CreatePropertyValue("non_existent_prop", "val"),
				},
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "sensitive PropertyValues rejected",
			opts: &ExecOptions{
				QueryOptions: spanner.QueryOptions{RequestTag: "leaked"},
				PropertyValues: []PropertyValue{
					CreatePropertyValue("statement_tag", "leaked_prop"),
					CreatePropertyValue("credentials", "/tmp/creds.json"),
				},
			},
			wantCode: codes.PermissionDenied,
		},
		{
			name: "invalid AutocommitDMLMode",
			opts: &ExecOptions{
				DecodeOption:      DecodeOptionProto,
				PropertyValues:    []PropertyValue{CreatePropertyValue("statement_tag", "leaked_prop")},
				QueryOptions:      spanner.QueryOptions{RequestTag: "leaked"},
				AutocommitDMLMode: AutocommitDMLMode(999),
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "invalid TransactionOptions IsolationLevel",
			opts: &ExecOptions{
				DecodeOption: DecodeOptionProto,
				QueryOptions: spanner.QueryOptions{RequestTag: "leaked"},
				TransactionOptions: spanner.TransactionOptions{
					IsolationLevel: spannerpb.TransactionOptions_IsolationLevel(999),
				},
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "invalid TransactionOptions BeginTransactionOption",
			opts: &ExecOptions{
				DecodeOption: DecodeOptionProto,
				QueryOptions: spanner.QueryOptions{RequestTag: "leaked"},
				TransactionOptions: spanner.TransactionOptions{
					BeginTransactionOption: spanner.BeginTransactionOption(999),
				},
			},
			wantCode: codes.InvalidArgument,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			c := &conn{
				logger: noopLogger,
				state:  createInitialConnectionState(connectionstate.TypeNonTransactional, nil),
			}
			err := c.applyExecOptionsToState(tc.opts)
			if err == nil {
				t.Fatalf("expected error from applyExecOptionsToState, got nil")
			}
			if g, w := status.Code(err), tc.wantCode; g != w {
				t.Errorf("error code mismatch\nGot:  %v (err=%v)\nWant: %v", g, err, w)
			}
			if g, w := propertyStatementTag.GetValueOrDefault(c.state), ""; g != w {
				t.Errorf("statement_tag leaked after error\nGot:  %q\nWant: %q", g, w)
			}
			if g, w := propertyDecodeOption.GetValueOrDefault(c.state), DecodeOptionNormal; g != w {
				t.Errorf("decode_option leaked after error\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func TestConn_BuildQueryOptions(t *testing.T) {
	t.Parallel()

	planMode := spannerpb.ExecuteSqlRequest_PLAN
	tests := []struct {
		name  string
		setup func(t *testing.T, c *conn)
		want  spanner.QueryOptions
	}{
		{
			name:  "defaults produce empty QueryOptions",
			setup: func(t *testing.T, c *conn) {},
			want:  spanner.QueryOptions{},
		},
		{
			name: "connection optimizer and tag settings propagate",
			setup: func(t *testing.T, c *conn) {
				if err := propertyStatementTag.SetValue(c.state, "q_tag", connectionstate.ContextUser); err != nil {
					t.Fatalf("SetValue(statement_tag) failed: %v", err)
				}
				if err := propertyRpcPriority.SetValue(c.state, spannerpb.RequestOptions_PRIORITY_MEDIUM, connectionstate.ContextUser); err != nil {
					t.Fatalf("SetValue(rpc_priority) failed: %v", err)
				}
				if err := propertyOptimizerVersion.SetValue(c.state, "4", connectionstate.ContextUser); err != nil {
					t.Fatalf("SetValue(optimizer_version) failed: %v", err)
				}
				if err := propertyOptimizerStatisticsPackage.SetValue(c.state, "latest", connectionstate.ContextUser); err != nil {
					t.Fatalf("SetValue(optimizer_statistics_package) failed: %v", err)
				}
			},
			want: spanner.QueryOptions{
				RequestTag: "q_tag",
				Priority:   spannerpb.RequestOptions_PRIORITY_MEDIUM,
			},
		},
		{
			name: "internal QueryMode, LastStatement, and ExecQueryOptions populate QueryOptions",
			setup: func(t *testing.T, c *conn) {
				if err := propertyQueryMode.SetStatementScopedValue(c.state, planMode); err != nil {
					t.Fatalf("SetStatementScopedValue(query_mode) failed: %v", err)
				}
				if err := propertyLastStatement.SetStatementScopedValue(c.state, true); err != nil {
					t.Fatalf("SetStatementScopedValue(last_statement) failed: %v", err)
				}
				if err := propertyExecQueryOptions.SetStatementScopedValue(c.state, &spannerpb.ExecuteSqlRequest_QueryOptions{
					OptimizerStatisticsPackage: "override_pkg",
				}); err != nil {
					t.Fatalf("SetStatementScopedValue(exec_query_options) failed: %v", err)
				}
			},
			want: spanner.QueryOptions{
				Mode:          &planMode,
				LastStatement: true,
				Options: &spannerpb.ExecuteSqlRequest_QueryOptions{
					OptimizerStatisticsPackage: "override_pkg",
				},
			},
		},
		{
			name: "session and statement-scoped property data_boost_enabled and exclude_txn_from_change_streams are omitted",
			setup: func(t *testing.T, c *conn) {
				if err := propertyDataBoostEnabled.SetValue(c.state, true, connectionstate.ContextUser); err != nil {
					t.Fatalf("SetValue(data_boost_enabled) failed: %v", err)
				}
				if err := propertyDataBoostEnabled.SetStatementScopedValue(c.state, true); err != nil {
					t.Fatalf("SetStatementScopedValue(data_boost_enabled) failed: %v", err)
				}
				if err := propertyExcludeTxnFromChangeStreams.SetValue(c.state, true, connectionstate.ContextUser); err != nil {
					t.Fatalf("SetValue(exclude_txn_from_change_streams) failed: %v", err)
				}
			},
			want: spanner.QueryOptions{},
		},
		{
			name: "typed exec_data_boost_enabled propagates while exclude_txn_from_change_streams stays omitted",
			setup: func(t *testing.T, c *conn) {
				if err := propertyExecDataBoostEnabled.SetStatementScopedValue(c.state, true); err != nil {
					t.Fatalf("SetStatementScopedValue(exec_data_boost_enabled) failed: %v", err)
				}
				if err := propertyExcludeTxnFromChangeStreams.SetStatementScopedValue(c.state, true); err != nil {
					t.Fatalf("SetStatementScopedValue(exclude_txn_from_change_streams) failed: %v", err)
				}
			},
			want: spanner.QueryOptions{
				DataBoostEnabled: true,
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			c := &conn{
				logger: noopLogger,
				state:  createInitialConnectionState(connectionstate.TypeNonTransactional, nil),
			}
			tc.setup(t, c)
			got := c.buildQueryOptions()
			if g, w := got.RequestTag, tc.want.RequestTag; g != w {
				t.Errorf("RequestTag mismatch\nGot:  %q\nWant: %q", g, w)
			}
			if g, w := got.Priority, tc.want.Priority; g != w {
				t.Errorf("Priority mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := got.LastStatement, tc.want.LastStatement; g != w {
				t.Errorf("LastStatement mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if (got.Mode == nil) != (tc.want.Mode == nil) || (got.Mode != nil && *got.Mode != *tc.want.Mode) {
				t.Errorf("Mode mismatch\nGot:  %v\nWant: %v", got.Mode, tc.want.Mode)
			}
			if g, w := got.DataBoostEnabled, tc.want.DataBoostEnabled; g != w {
				t.Errorf("DataBoostEnabled mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := got.ExcludeTxnFromChangeStreams, tc.want.ExcludeTxnFromChangeStreams; g != w {
				t.Errorf("ExcludeTxnFromChangeStreams mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if !proto.Equal(got.Options, tc.want.Options) {
				t.Errorf("Options mismatch\nGot:  %v\nWant: %v", got.Options, tc.want.Options)
			}
		})
	}
}

func TestConn_BuildTransactionOptions(t *testing.T) {
	t.Parallel()

	c := &conn{
		logger: noopLogger,
		state:  createInitialConnectionState(connectionstate.TypeNonTransactional, nil),
	}
	delay := 5 * time.Millisecond
	if err := propertyExcludeTxnFromChangeStreams.SetValue(c.state, true, connectionstate.ContextUser); err != nil {
		t.Fatalf("SetValue(exclude_txn_from_change_streams) failed: %v", err)
	}
	if err := propertyTransactionTag.SetValue(c.state, "tx_tag", connectionstate.ContextUser); err != nil {
		t.Fatalf("SetValue(transaction_tag) failed: %v", err)
	}
	if err := propertyIsolationLevel.SetValue(c.state, sql.LevelRepeatableRead, connectionstate.ContextUser); err != nil {
		t.Fatalf("SetValue(isolation_level) failed: %v", err)
	}
	if err := propertyReadLockMode.SetValue(c.state, spannerpb.TransactionOptions_ReadWrite_OPTIMISTIC, connectionstate.ContextUser); err != nil {
		t.Fatalf("SetValue(read_lock_mode) failed: %v", err)
	}
	if err := propertyCommitPriority.SetValue(c.state, spannerpb.RequestOptions_PRIORITY_HIGH, connectionstate.ContextUser); err != nil {
		t.Fatalf("SetValue(commit_priority) failed: %v", err)
	}
	if err := propertyBeginTransactionOption.SetValue(c.state, spanner.ExplicitBeginTransaction, connectionstate.ContextUser); err != nil {
		t.Fatalf("SetValue(begin_transaction_option) failed: %v", err)
	}
	if err := propertyMaxCommitDelay.SetValue(c.state, delay, connectionstate.ContextUser); err != nil {
		t.Fatalf("SetValue(max_commit_delay) failed: %v", err)
	}
	if err := propertyReturnCommitStats.SetValue(c.state, true, connectionstate.ContextUser); err != nil {
		t.Fatalf("SetValue(return_commit_stats) failed: %v", err)
	}

	got := c.buildTransactionOptions()
	if g, w := got.ExcludeTxnFromChangeStreams, true; g != w {
		t.Errorf("ExcludeTxnFromChangeStreams mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := got.TransactionTag, "tx_tag"; g != w {
		t.Errorf("TransactionTag mismatch\nGot:  %q\nWant: %q", g, w)
	}
	if g, w := got.IsolationLevel, spannerpb.TransactionOptions_REPEATABLE_READ; g != w {
		t.Errorf("IsolationLevel mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := got.ReadLockMode, spannerpb.TransactionOptions_ReadWrite_OPTIMISTIC; g != w {
		t.Errorf("ReadLockMode mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := got.CommitPriority, spannerpb.RequestOptions_PRIORITY_HIGH; g != w {
		t.Errorf("CommitPriority mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := got.BeginTransactionOption, spanner.ExplicitBeginTransaction; g != w {
		t.Errorf("BeginTransactionOption mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := got.CommitOptions.ReturnCommitStats, true; g != w {
		t.Errorf("ReturnCommitStats mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if got.CommitOptions.MaxCommitDelay == nil || *got.CommitOptions.MaxCommitDelay != delay {
		t.Errorf("MaxCommitDelay mismatch\nGot:  %v\nWant: %v", got.CommitOptions.MaxCommitDelay, delay)
	}
}

func TestConn_ApplyExecOptionsToState_MergesExistingExecQueryOptions(t *testing.T) {
	t.Parallel()

	c := &conn{
		logger: noopLogger,
		state:  createInitialConnectionState(connectionstate.TypeNonTransactional, nil),
	}
	first := &spannerpb.ExecuteSqlRequest_QueryOptions{
		OptimizerVersion: "1",
	}
	second := &spannerpb.ExecuteSqlRequest_QueryOptions{
		OptimizerStatisticsPackage: "pkg_two",
	}
	if err := c.applyExecOptionsToState(&ExecOptions{
		QueryOptions: spanner.QueryOptions{Options: first},
	}); err != nil {
		t.Fatalf("first applyExecOptionsToState failed: %v", err)
	}
	if err := c.applyExecOptionsToState(&ExecOptions{
		QueryOptions: spanner.QueryOptions{Options: second},
	}); err != nil {
		t.Fatalf("second applyExecOptionsToState failed: %v", err)
	}

	got := c.buildQueryOptions()
	if got.Options == nil {
		t.Fatalf("expected non-nil QueryOptions.Options")
	}
	if g, w := got.Options.OptimizerVersion, "1"; g != w {
		t.Errorf("OptimizerVersion mismatch\nGot:  %q\nWant: %q", g, w)
	}
	if g, w := got.Options.OptimizerStatisticsPackage, "pkg_two"; g != w {
		t.Errorf("OptimizerStatisticsPackage mismatch\nGot:  %q\nWant: %q", g, w)
	}
	if g, w := first.OptimizerStatisticsPackage, ""; g != w {
		t.Errorf("first input proto was mutated\nGot:  %q\nWant: %q", g, w)
	}
	if g, w := second.OptimizerVersion, ""; g != w {
		t.Errorf("second input proto was mutated\nGot:  %q\nWant: %q", g, w)
	}
}

func TestConn_NilStateSafety(t *testing.T) {
	t.Parallel()

	c := &conn{logger: noopLogger}

	if err := c.applyExecOptionsToState(nil); err != nil {
		t.Errorf("applyExecOptionsToState(nil) error\nGot:  %v\nWant: <nil>", err)
	}
	if err := c.applyExecOptionsToState(&ExecOptions{}); err != nil {
		t.Errorf("applyExecOptionsToState(empty) error\nGot:  %v\nWant: <nil>", err)
	}
	err := c.applyExecOptionsToState(&ExecOptions{DecodeToNativeArrays: true})
	if g, w := status.Code(err), codes.InvalidArgument; g != w {
		t.Errorf("applyExecOptionsToState with nil state error code mismatch\nGot:  %v (err=%v)\nWant: %v", g, err, w)
	}

	queryOptions := c.buildQueryOptions()
	if g, w := queryOptions.RequestTag, ""; g != w {
		t.Errorf("buildQueryOptions RequestTag mismatch\nGot:  %q\nWant: %q", g, w)
	}
	txOptions := c.buildTransactionOptions()
	if g, w := txOptions.BeginTransactionOption, spanner.InlinedBeginTransaction; g != w {
		t.Errorf("buildTransactionOptions BeginTransactionOption mismatch\nGot:  %v\nWant: %v", g, w)
	}
	opts, err := c.options(true)
	if err != nil {
		t.Fatalf("options(true) with nil state failed: %v", err)
	}
	if opts == nil {
		t.Fatalf("expected non-nil ExecOptions from options(true)")
	}

	called := 0
	if err := c.withBatchExecOptions(nil, func() error {
		called++
		return nil
	}); err != nil {
		t.Errorf("withBatchExecOptions(nil) failed: %v", err)
	}
	err = c.withBatchExecOptions(&ExecOptions{DecodeToNativeArrays: true}, func() error {
		called++
		return nil
	})
	if g, w := status.Code(err), codes.InvalidArgument; g != w {
		t.Errorf("withBatchExecOptions(non-nil) with nil state code mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := called, 1; g != w {
		t.Errorf("withBatchExecOptions callback count mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConn_WithBatchExecOptions(t *testing.T) {
	t.Parallel()

	callbackFailure := status.Error(codes.Aborted, "callback failed")
	tests := []struct {
		name               string
		batchOptions       *ExecOptions
		callbackErr        error
		wantRan            bool
		wantErrCode        codes.Code
		wantTagInside      string
		wantTagAfter       string
		wantPriorityInside spannerpb.RequestOptions_Priority
	}{
		{
			name:               "nil options isolates scope and restores outer values",
			batchOptions:       nil,
			wantRan:            true,
			wantErrCode:        codes.OK,
			wantTagInside:      "",
			wantTagAfter:       "outer_tag",
			wantPriorityInside: spannerpb.RequestOptions_PRIORITY_UNSPECIFIED,
		},
		{
			name: "non-nil options isolates scope and restores outer values",
			batchOptions: &ExecOptions{
				QueryOptions: spanner.QueryOptions{
					RequestTag: "batch_tag",
				},
			},
			wantRan:            true,
			wantErrCode:        codes.OK,
			wantTagInside:      "batch_tag",
			wantTagAfter:       "outer_tag",
			wantPriorityInside: spannerpb.RequestOptions_PRIORITY_UNSPECIFIED,
		},
		{
			name: "invalid options returns error without running callback and restores outer values",
			batchOptions: &ExecOptions{
				QueryOptions:      spanner.QueryOptions{RequestTag: "should_be_cleared"},
				AutocommitDMLMode: AutocommitDMLMode(999),
			},
			wantRan:      false,
			wantErrCode:  codes.InvalidArgument,
			wantTagAfter: "outer_tag",
		},
		{
			name:               "callback error is propagated and restores outer values",
			batchOptions:       nil,
			callbackErr:        callbackFailure,
			wantRan:            true,
			wantErrCode:        codes.Aborted,
			wantTagInside:      "",
			wantTagAfter:       "outer_tag",
			wantPriorityInside: spannerpb.RequestOptions_PRIORITY_UNSPECIFIED,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			c := &conn{
				logger: noopLogger,
				state:  createInitialConnectionState(connectionstate.TypeNonTransactional, nil),
			}
			if err := propertyStatementTag.SetStatementScopedValue(c.state, "outer_tag"); err != nil {
				t.Fatalf("SetStatementScopedValue(statement_tag) failed: %v", err)
			}
			if err := propertyRpcPriority.SetStatementScopedValue(c.state, spannerpb.RequestOptions_PRIORITY_LOW); err != nil {
				t.Fatalf("SetStatementScopedValue(rpc_priority) failed: %v", err)
			}

			ran := false
			err := c.withBatchExecOptions(tc.batchOptions, func() error {
				ran = true
				if g, w := propertyStatementTag.GetValueOrDefault(c.state), tc.wantTagInside; g != w {
					t.Errorf("inside statement_tag mismatch\nGot:  %q\nWant: %q", g, w)
				}
				if g, w := propertyRpcPriority.GetValueOrDefault(c.state), tc.wantPriorityInside; g != w {
					t.Errorf("inside rpc_priority mismatch\nGot:  %v\nWant: %v", g, w)
				}
				return tc.callbackErr
			})
			if g, w := status.Code(err), tc.wantErrCode; g != w {
				t.Errorf("withBatchExecOptions error code mismatch\nGot:  %v (err=%v)\nWant: %v", g, err, w)
			}
			if g, w := ran, tc.wantRan; g != w {
				t.Fatalf("callback execution mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := propertyStatementTag.GetValueOrDefault(c.state), tc.wantTagAfter; g != w {
				t.Errorf("after statement_tag mismatch\nGot:  %q\nWant: %q", g, w)
			}
			if g, w := propertyRpcPriority.GetValueOrDefault(c.state), spannerpb.RequestOptions_PRIORITY_LOW; g != w {
				t.Errorf("after rpc_priority mismatch\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func TestConn_Options_DefersBeginTransactionOptionUnlessStatementScoped(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		setup func(t *testing.T, c *conn)
		want  spanner.BeginTransactionOption
	}{
		{
			name:  "default unset stays DefaultBeginTransaction",
			setup: func(t *testing.T, c *conn) {},
			want:  spanner.DefaultBeginTransaction,
		},
		{
			name: "session ExplicitBeginTransaction stays DefaultBeginTransaction",
			setup: func(t *testing.T, c *conn) {
				if err := propertyBeginTransactionOption.SetValue(c.state, spanner.ExplicitBeginTransaction, connectionstate.ContextUser); err != nil {
					t.Fatalf("SetValue(begin_transaction_option) failed: %v", err)
				}
			},
			want: spanner.DefaultBeginTransaction,
		},
		{
			name: "statement-scoped ExplicitBeginTransaction propagates",
			setup: func(t *testing.T, c *conn) {
				if err := propertyBeginTransactionOption.SetStatementScopedValue(c.state, spanner.ExplicitBeginTransaction); err != nil {
					t.Fatalf("SetStatementScopedValue(begin_transaction_option) failed: %v", err)
				}
			},
			want: spanner.ExplicitBeginTransaction,
		},
		{
			name: "statement-scoped InlinedBeginTransaction overrides session ExplicitBeginTransaction",
			setup: func(t *testing.T, c *conn) {
				if err := propertyBeginTransactionOption.SetValue(c.state, spanner.ExplicitBeginTransaction, connectionstate.ContextUser); err != nil {
					t.Fatalf("SetValue(begin_transaction_option) failed: %v", err)
				}
				if err := propertyBeginTransactionOption.SetStatementScopedValue(c.state, spanner.InlinedBeginTransaction); err != nil {
					t.Fatalf("SetStatementScopedValue(begin_transaction_option) failed: %v", err)
				}
			},
			want: spanner.InlinedBeginTransaction,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			c := &conn{
				logger: noopLogger,
				state:  createInitialConnectionState(connectionstate.TypeNonTransactional, nil),
			}
			tc.setup(t, c)
			options, err := c.options(false)
			if err != nil {
				t.Fatalf("options(false) failed: %v", err)
			}
			if g, w := options.TransactionOptions.BeginTransactionOption, tc.want; g != w {
				t.Errorf("BeginTransactionOption mismatch\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func TestConn_ApplyExecOptionsToState_QueryModeDoesNotAlias(t *testing.T) {
	t.Parallel()

	connection := &conn{
		logger: noopLogger,
		state:  createInitialConnectionState(connectionstate.TypeNonTransactional, nil),
	}
	mode := spannerpb.ExecuteSqlRequest_PLAN
	if err := connection.applyExecOptionsToState(&ExecOptions{
		QueryOptions: spanner.QueryOptions{Mode: &mode},
	}); err != nil {
		t.Fatalf("applyExecOptionsToState(PLAN) failed: %v", err)
	}
	mode = spannerpb.ExecuteSqlRequest_NORMAL

	queryOptions := connection.buildQueryOptions()
	if queryOptions.Mode == nil {
		t.Fatalf("expected non-nil QueryOptions.Mode")
	}
	if g, w := *queryOptions.Mode, spannerpb.ExecuteSqlRequest_PLAN; g != w {
		t.Errorf("QueryOptions.Mode was mutated through caller pointer\nGot:  %v\nWant: %v", g, w)
	}

	connection.state.ClearStatementScopedValues()
	normalMode := spannerpb.ExecuteSqlRequest_NORMAL
	if err := connection.applyExecOptionsToState(&ExecOptions{
		QueryOptions: spanner.QueryOptions{Mode: &normalMode},
	}); err != nil {
		t.Fatalf("applyExecOptionsToState(NORMAL) failed: %v", err)
	}
	normalQueryOptions := connection.buildQueryOptions()
	if normalQueryOptions.Mode == nil {
		t.Fatalf("expected explicit NORMAL QueryOptions.Mode pointer to remain non-nil")
	}
	if g, w := *normalQueryOptions.Mode, spannerpb.ExecuteSqlRequest_NORMAL; g != w {
		t.Errorf("QueryOptions.Mode mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConn_AddTransactionTimeout_IgnoresStatementScopedValue(t *testing.T) {
	t.Parallel()

	connection := &conn{
		logger: noopLogger,
		state:  createInitialConnectionState(connectionstate.TypeNonTransactional, nil),
	}
	if err := propertyTransactionTimeout.SetValue(connection.state, time.Hour, connectionstate.ContextUser); err != nil {
		t.Fatalf("SetValue(transaction_timeout) failed: %v", err)
	}
	if err := propertyTransactionTimeout.SetStatementScopedValue(connection.state, time.Millisecond); err != nil {
		t.Fatalf("SetStatementScopedValue(transaction_timeout) failed: %v", err)
	}

	txCtx, cancel := connection.addTransactionTimeout(context.Background())
	defer cancel()
	deadline, hasDeadline := txCtx.Deadline()
	if !hasDeadline {
		t.Fatalf("expected deadline from session transaction_timeout")
	}
	if remaining := time.Until(deadline); remaining < 30*time.Minute {
		t.Errorf("transaction_timeout picked up statement-scoped override\nGot remaining:  %v\nWant at least: 30m", remaining)
	}
}

func TestConn_ApplyExecOptionsToState_UnmappedSpannerOptionFieldsIgnored(t *testing.T) {
	t.Parallel()

	// TODO: Add statement-scoped ConnectionState properties to forward QueryOptions.ClientContext,
	// QueryOptions.ExperimentalBorrowRows, and TransactionOptions.ClientContext.
	connection := &conn{
		logger: noopLogger,
		state:  createInitialConnectionState(connectionstate.TypeNonTransactional, nil),
	}
	clientContext := &spannerpb.RequestOptions_ClientContext{}
	if err := connection.applyExecOptionsToState(&ExecOptions{
		QueryOptions: spanner.QueryOptions{
			ClientContext:          clientContext,
			ExperimentalBorrowRows: true,
		},
		TransactionOptions: spanner.TransactionOptions{
			ClientContext: clientContext,
		},
	}); err != nil {
		t.Fatalf("applyExecOptionsToState failed: %v", err)
	}

	queryOptions := connection.buildQueryOptions()
	if queryOptions.ClientContext != nil {
		t.Errorf("QueryOptions.ClientContext mismatch\nGot:  %v\nWant: <nil>", queryOptions.ClientContext)
	}
	if g, w := queryOptions.ExperimentalBorrowRows, false; g != w {
		t.Errorf("QueryOptions.ExperimentalBorrowRows mismatch\nGot:  %v\nWant: %v", g, w)
	}
	txOptions := connection.buildTransactionOptions()
	if txOptions.ClientContext != nil {
		t.Errorf("TransactionOptions.ClientContext mismatch\nGot:  %v\nWant: <nil>", txOptions.ClientContext)
	}
}

func TestDefaultBeginTransactionOption(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		input spanner.BeginTransactionOption
		want  spanner.BeginTransactionOption
	}{
		{
			name:  "default maps to inlined",
			input: spanner.DefaultBeginTransaction,
			want:  spanner.InlinedBeginTransaction,
		},
		{
			name:  "inlined preserved",
			input: spanner.InlinedBeginTransaction,
			want:  spanner.InlinedBeginTransaction,
		},
		{
			name:  "explicit preserved",
			input: spanner.ExplicitBeginTransaction,
			want:  spanner.ExplicitBeginTransaction,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if g, w := defaultBeginTransactionOption(tc.input), tc.want; g != w {
				t.Errorf("defaultBeginTransactionOption(%v) mismatch\nGot:  %v\nWant: %v", tc.input, g, w)
			}
		})
	}
}
