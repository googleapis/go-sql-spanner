// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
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
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	"cloud.google.com/go/spanner"
	"cloud.google.com/go/spanner/admin/database/apiv1/databasepb"
	"cloud.google.com/go/spanner/apiv1/spannerpb"
	"github.com/googleapis/go-sql-spanner/connectionstate"
	"github.com/googleapis/go-sql-spanner/testutil"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
)

type queryExecer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

func openMockConn(t *testing.T) (*sql.DB, *sql.Conn, *testutil.MockedSpannerInMemTestServer) {
	t.Helper()

	return openMockConnWithConfig(t, "", databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL)
}

func openMockConnWithConfig(t *testing.T, params string, dialect databasepb.DatabaseDialect) (*sql.DB, *sql.Conn, *testutil.MockedSpannerInMemTestServer) {
	t.Helper()

	db, server, teardown := setupTestDBConnectionWithParamsAndDialect(t, params, dialect)
	t.Cleanup(teardown)
	connection, err := db.Conn(context.Background())
	if err != nil {
		t.Fatalf("failed to open connection: %v", err)
	}
	t.Cleanup(func() { silentClose(connection) })
	return db, connection, server
}

func mustExec(t *testing.T, target queryExecer, query string, args ...any) {
	t.Helper()

	if _, err := target.ExecContext(context.Background(), query, args...); err != nil {
		t.Fatalf("ExecContext(%q) failed: %v", query, err)
	}
}

func mustQueryAll(t *testing.T, target queryExecer, requireRow bool, query string, args ...any) int {
	t.Helper()

	rows, err := target.QueryContext(context.Background(), query, args...)
	if err != nil {
		t.Fatalf("QueryContext(%q) failed: %v", query, err)
	}
	resultSets := 0
	rowCount := 0
	for {
		resultSets++
		for rows.Next() {
			rowCount++
		}
		if rowsErr := rows.Err(); rowsErr != nil {
			_ = rows.Close()
			t.Fatalf("rows.Err() for %q at result set %d: %v", query, resultSets, rowsErr)
		}
		if !rows.NextResultSet() {
			break
		}
	}
	if rowsErr := rows.Err(); rowsErr != nil {
		_ = rows.Close()
		t.Fatalf("rows.Err() after NextResultSet for %q: %v", query, rowsErr)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("rows.Close() for %q failed: %v", query, err)
	}
	if requireRow && rowCount == 0 {
		t.Fatalf("expected at least one row for %q, got none", query)
	}
	return resultSets
}

func mustQueryProtoMultiStatement(t *testing.T, target queryExecer, query string, execOptions ExecOptions, wantResultSets int) {
	t.Helper()

	rows, err := target.QueryContext(context.Background(), query, execOptions)
	if err != nil {
		t.Fatalf("QueryContext(%q) failed: %v", query, err)
	}
	defer silentClose(rows)

	subResultSets := 0
	for {
		subResultSets++
		columns, colErr := rows.Columns()
		if colErr != nil {
			t.Fatalf("Columns() failed at sub-result %d: %v", subResultSets, colErr)
		}
		for rows.Next() {
			if len(columns) == 1 && columns[0] == "FOO" {
				var value spanner.GenericColumnValue
				if scanErr := rows.Scan(&value); scanErr != nil {
					t.Fatalf("Scan(GenericColumnValue) failed at sub-result %d: %v", subResultSets, scanErr)
				}
			}
		}
		if rowsErr := rows.Err(); rowsErr != nil {
			t.Fatalf("rows.Err() at sub-result %d: %v", subResultSets, rowsErr)
		}
		if !rows.NextResultSet() {
			break
		}
	}
	if rowsErr := rows.Err(); rowsErr != nil {
		t.Fatalf("rows.Err() after NextResultSet loop: %v", rowsErr)
	}
	if g, w := subResultSets, wantResultSets; g != w {
		t.Errorf("sub-result-set count mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func mustQueryError(t *testing.T, target queryExecer, query string, args ...any) error {
	t.Helper()

	rows, err := target.QueryContext(context.Background(), query, args...)
	if rows != nil {
		_ = rows.Close()
	}
	if err == nil {
		t.Fatalf("expected error from QueryContext(%q), got nil", query)
	}
	return err
}

func registerTestPartitions(t *testing.T, server *testutil.MockedSpannerInMemTestServer, count int, queries ...string) {
	t.Helper()

	for _, query := range queries {
		for index := 0; index < count; index++ {
			resultSet := testutil.CreateSingleColumnInt64ResultSet([]int64{int64(index)}, "FOO")
			token := fmt.Sprintf("%s: %v", query, index)
			if err := server.TestSpanner.PutPartitionResult(
				[]byte(token),
				&testutil.StatementResult{Type: testutil.StatementResultResultSet, ResultSet: resultSet},
			); err != nil {
				t.Fatalf("PutPartitionResult(%q) failed: %v", token, err)
			}
		}
	}
}

func requireRequests[T any](t *testing.T, requests []any, wantCount int) []T {
	t.Helper()

	targetType := reflect.TypeOf((*T)(nil)).Elem()
	matched := testutil.RequestsOfType(requests, targetType)
	if wantCount >= 0 {
		if g, w := len(matched), wantCount; g != w {
			t.Fatalf("%s count mismatch\nGot:  %v\nWant: %v", targetType.Elem().Name(), g, w)
		}
	}
	typed := make([]T, len(matched))
	for index, request := range matched {
		typed[index] = request.(T)
	}
	return typed
}

func injectAbortedCommit(t *testing.T, server *testutil.MockedSpannerInMemTestServer) {
	t.Helper()

	abortedStatus, err := status.New(codes.Aborted, "Aborted").WithDetails(&errdetails.RetryInfo{
		RetryDelay: durationpb.New(time.Nanosecond),
	})
	if err != nil {
		t.Fatalf("failed to build aborted status: %v", err)
	}
	server.TestSpanner.PutExecutionTime(testutil.MethodCommitTransaction, testutil.SimulatedExecutionTime{
		Errors: []error{abortedStatus.Err()},
	})
}

func readOnlyReplicaDirectedRead(location string) *spannerpb.DirectedReadOptions {
	return &spannerpb.DirectedReadOptions{
		Replicas: &spannerpb.DirectedReadOptions_IncludeReplicas_{
			IncludeReplicas: &spannerpb.DirectedReadOptions_IncludeReplicas{
				ReplicaSelections: []*spannerpb.DirectedReadOptions_ReplicaSelection{
					{Location: location, Type: spannerpb.DirectedReadOptions_ReplicaSelection_READ_ONLY},
				},
			},
		},
	}
}

func TestConn_ExecOptions_DirectedReadNoAliasing_MockServer(t *testing.T) {
	t.Parallel()

	_, connection, server := openMockConn(t)
	connDirectedRead := readOnlyReplicaDirectedRead("us-central1")
	stmtDirectedRead := readOnlyReplicaDirectedRead("us-east1")
	if err := connection.Raw(func(driverConn any) error {
		return driverConn.(SpannerConn).SetDirectedReadOptions(connDirectedRead)
	}); err != nil {
		t.Fatalf("SetDirectedReadOptions failed: %v", err)
	}

	mustQueryAll(t, connection, true, testutil.SelectFooFromBar, ExecOptions{
		QueryOptions: spanner.QueryOptions{DirectedReadOptions: stmtDirectedRead},
	})
	mustQueryAll(t, connection, true, testutil.SelectFooFromBar)

	executeRequests := requireRequests[*spannerpb.ExecuteSqlRequest](t, server.TestSpanner.DrainRequestsFromServer(), 2)
	if g, w := len(executeRequests[0].GetDirectedReadOptions().GetIncludeReplicas().GetReplicaSelections()), 2; g != w {
		t.Errorf("first request replica selections count mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if !proto.Equal(executeRequests[1].GetDirectedReadOptions(), connDirectedRead) {
		t.Errorf("second request DirectedReadOptions mutated by prior ExecOptions\nGot:  %v\nWant: %v", executeRequests[1].GetDirectedReadOptions(), connDirectedRead)
	}
}

func TestConn_ExecOptions_FailedCheckNamedValueCleanup_MockServer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		isExec   bool
		query    string
		failArgs []any
	}{
		{
			name:     "unsupported arg on QueryContext",
			query:    testutil.SelectFooFromBar,
			failArgs: []any{ExecOptions{QueryOptions: spanner.QueryOptions{RequestTag: "leaked_tag"}}, make(chan int)},
		},
		{
			name:     "invalid sql.Named arg on QueryContext",
			query:    testutil.SelectFooFromBar,
			failArgs: []any{ExecOptions{QueryOptions: spanner.QueryOptions{RequestTag: "leaked_named_tag"}}, sql.Named("_id", int64(1))},
		},
		{
			name:     "unsupported arg on ExecContext",
			isExec:   true,
			query:    testutil.UpdateBarSetFoo,
			failArgs: []any{ExecOptions{QueryOptions: spanner.QueryOptions{RequestTag: "leaked_dml_tag"}}, make(chan int)},
		},
		{
			name:     "invalid sql.Named arg on ExecContext",
			isExec:   true,
			query:    testutil.UpdateBarSetFoo,
			failArgs: []any{ExecOptions{QueryOptions: spanner.QueryOptions{RequestTag: "leaked_dml_named_tag"}}, sql.Named("_id", int64(1))},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			_, connection, server := openMockConn(t)
			if tc.isExec {
				if _, err := connection.ExecContext(context.Background(), tc.query, tc.failArgs...); err == nil {
					t.Fatalf("expected ExecContext error for invalid argument, got nil")
				}
				mustExec(t, connection, testutil.UpdateBarSetFoo)
			} else {
				mustQueryError(t, connection, tc.query, tc.failArgs...)
				mustQueryAll(t, connection, true, testutil.SelectFooFromBar)
			}

			executeRequests := requireRequests[*spannerpb.ExecuteSqlRequest](t, server.TestSpanner.DrainRequestsFromServer(), 1)
			if g, w := executeRequests[0].GetRequestOptions().GetRequestTag(), ""; g != w {
				t.Errorf("request tag leaked from failed CheckNamedValue\nGot:  %q\nWant: %q", g, w)
			}
		})
	}
}

func TestConn_RunPartitionedQuery_WithExecOptions_MockServer(t *testing.T) {
	t.Parallel()

	_, connection, server := openMockConn(t)
	maxPartitions, _, err := setupRandomPartitionResults(server, " "+testutil.SelectFooFromBar, 5)
	if err != nil {
		t.Fatalf("setupRandomPartitionResults failed: %v", err)
	}

	mustQueryAll(t, connection, false, "RUN PARTITIONED QUERY "+testutil.SelectFooFromBar, ExecOptions{
		PartitionedQueryOptions: PartitionedQueryOptions{
			PartitionOptions: spanner.PartitionOptions{MaxPartitions: int64(maxPartitions)},
		},
		QueryOptions: spanner.QueryOptions{DataBoostEnabled: true, RequestTag: "rpq_tag"},
	})
	// Next query must not inherit auto_partition_mode, data_boost_enabled, or request_tag.
	mustQueryAll(t, connection, true, testutil.SelectFooFromBar)

	requests := server.TestSpanner.DrainRequestsFromServer()
	requireRequests[*spannerpb.PartitionQueryRequest](t, requests, 1)
	executeRequests := requireRequests[*spannerpb.ExecuteSqlRequest](t, requests, -1)
	if len(executeRequests) < 2 {
		t.Fatalf("expected at least 2 ExecuteSqlRequest calls, got %d", len(executeRequests))
	}
	firstRequest := executeRequests[0]
	if g, w := firstRequest.GetRequestOptions().GetRequestTag(), "rpq_tag"; g != w {
		t.Errorf("partitioned query RequestTag mismatch\nGot:  %q\nWant: %q", g, w)
	}
	if g, w := firstRequest.GetDataBoostEnabled(), true; g != w {
		t.Errorf("partitioned query DataBoostEnabled mismatch\nGot:  %v\nWant: %v", g, w)
	}
	followRequest := executeRequests[len(executeRequests)-1]
	if g, w := followRequest.GetRequestOptions().GetRequestTag(), ""; g != w {
		t.Errorf("follow-up RequestTag leaked\nGot:  %q\nWant: %q", g, w)
	}
	if g, w := followRequest.GetDataBoostEnabled(), false; g != w {
		t.Errorf("follow-up DataBoostEnabled leaked\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConn_MultiStatement_ExecOptionsSurviveCommitRollback_MockServer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name               string
		query              string
		wantExecuteCount   int
		wantResultSetCount int
	}{
		{
			name:               "BEGIN SELECT COMMIT SELECT",
			query:              "BEGIN;" + testutil.SelectFooFromBar + ";COMMIT;" + testutil.SelectFooFromBar,
			wantExecuteCount:   2,
			wantResultSetCount: 4,
		},
		{
			name:               "BEGIN SELECT ROLLBACK SELECT",
			query:              "BEGIN;" + testutil.SelectFooFromBar + ";ROLLBACK;" + testutil.SelectFooFromBar,
			wantExecuteCount:   2,
			wantResultSetCount: 4,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			_, connection, server := openMockConn(t)
			// Each statement returns 3 sub-result-sets: metadata, data, stats.
			mustQueryProtoMultiStatement(t, connection, tc.query, ExecOptions{
				DecodeOption:            DecodeOptionProto,
				ReturnResultSetMetadata: true,
				ReturnResultSetStats:    true,
				QueryOptions: spanner.QueryOptions{
					RequestTag: "multi_tag",
					Priority:   spannerpb.RequestOptions_PRIORITY_HIGH,
				},
			}, tc.wantResultSetCount*3)

			executeRequests := requireRequests[*spannerpb.ExecuteSqlRequest](t, server.TestSpanner.DrainRequestsFromServer(), tc.wantExecuteCount)
			for index, request := range executeRequests {
				if g, w := request.GetRequestOptions().GetRequestTag(), "multi_tag"; g != w {
					t.Errorf("request[%d] RequestTag mismatch\nGot:  %q\nWant: %q", index, g, w)
				}
				if g, w := request.GetRequestOptions().GetPriority(), spannerpb.RequestOptions_PRIORITY_HIGH; g != w {
					t.Errorf("request[%d] Priority mismatch\nGot:  %v\nWant: %v", index, g, w)
				}
			}
		})
	}
}

func TestConn_MultiStatement_DmlBatchAfterCommitPreservesMetadataAndStats_MockServer(t *testing.T) {
	t.Parallel()

	_, connection, _ := openMockConn(t)
	query := "BEGIN;" + testutil.SelectFooFromBar + ";COMMIT;" + testutil.UpdateBarSetFoo + ";" + testutil.UpdateBarSetFoo
	subResultSets := mustQueryAll(t, connection, false, query, ExecOptions{
		ReturnResultSetMetadata: true,
		ReturnResultSetStats:    true,
	})
	// 5 statements * 3 (metadata + data + stats) = 15 sub-result-sets.
	if g, w := subResultSets, 15; g != w {
		t.Errorf("sub-result-set count mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConn_RunPartitionedQuery_MultiStatementDoesNotShadowSetAutoPartitionMode_MockServer(t *testing.T) {
	t.Parallel()

	db, _, server := openMockConn(t)
	registerTestPartitions(t, server, 2, " "+testutil.SelectFooFromBar, testutil.SelectFooFromBar)

	tx, err := BeginBatchReadOnlyTransaction(context.Background(), db, BatchReadOnlyTransactionOptions{})
	if err != nil {
		t.Fatalf("BeginBatchReadOnlyTransaction failed: %v", err)
	}
	defer func() { _ = tx.Commit() }()

	query := "RUN PARTITIONED QUERY " + testutil.SelectFooFromBar + "; SET auto_partition_mode = true; " + testutil.SelectFooFromBar
	mustQueryAll(t, tx, false, query, ExecOptions{
		PartitionedQueryOptions: PartitionedQueryOptions{
			PartitionOptions: spanner.PartitionOptions{MaxPartitions: 2},
		},
	})
	requireRequests[*spannerpb.PartitionQueryRequest](t, server.TestSpanner.DrainRequestsFromServer(), 2)
}

func TestConn_ExecutePartition_NegativeIndexRejected_MockServer(t *testing.T) {
	t.Parallel()

	db, _, _ := openMockConn(t)
	ctx := context.Background()
	tx, err := BeginBatchReadOnlyTransaction(ctx, db, BatchReadOnlyTransactionOptions{})
	if err != nil {
		t.Fatalf("BeginBatchReadOnlyTransaction failed: %v", err)
	}
	defer func() { _ = tx.Commit() }()

	var partitionedQuery PartitionedQuery
	if err := tx.QueryRowContext(ctx, testutil.SelectFooFromBar, ExecOptions{
		PartitionedQueryOptions: PartitionedQueryOptions{PartitionQuery: true},
	}).Scan(&partitionedQuery); err != nil {
		t.Fatalf("PartitionQuery failed: %v", err)
	}

	rows, err := partitionedQuery.Execute(ctx, -1, db)
	if rows != nil {
		_ = rows.Close()
	}
	if g, w := status.Code(err), codes.InvalidArgument; g != w {
		t.Errorf("Execute(-1) error code mismatch\nGot:  %v (err=%v)\nWant: %v", g, err, w)
	}
}

func TestConn_PartitionQuery_PartitionBytesDoesNotInheritMaxPartitions_MockServer(t *testing.T) {
	t.Parallel()

	_, connection, server := openMockConn(t)
	ctx := context.Background()
	mustExec(t, connection, "SET max_partitions = 4")

	tx, err := connection.BeginTx(ctx, &sql.TxOptions{
		ReadOnly:  true,
		Isolation: WithBatchReadOnly(sql.LevelDefault),
	})
	if err != nil {
		t.Fatalf("BeginTx failed: %v", err)
	}
	defer func() { _ = tx.Commit() }()

	// Passing PartitionBytes alone must not inherit connection-level max_partitions=4.
	var firstPartitioned, secondPartitioned PartitionedQuery
	if err := tx.QueryRowContext(ctx, testutil.SelectFooFromBar, ExecOptions{
		PartitionedQueryOptions: PartitionedQueryOptions{
			PartitionQuery:   true,
			PartitionOptions: spanner.PartitionOptions{PartitionBytes: 1024},
		},
	}).Scan(&firstPartitioned); err != nil {
		t.Fatalf("first PartitionQuery failed: %v", err)
	}
	if err := tx.QueryRowContext(ctx, testutil.SelectFooFromBar, ExecOptions{
		PartitionedQueryOptions: PartitionedQueryOptions{
			PartitionQuery:   true,
			PartitionOptions: spanner.PartitionOptions{PartitionBytes: 1024, MaxPartitions: 8},
		},
	}).Scan(&secondPartitioned); err != nil {
		t.Fatalf("second PartitionQuery failed: %v", err)
	}

	partitionRequests := requireRequests[*spannerpb.PartitionQueryRequest](t, server.TestSpanner.DrainRequestsFromServer(), 2)
	if g, w := partitionRequests[0].GetPartitionOptions().GetPartitionSizeBytes(), int64(1024); g != w {
		t.Errorf("req1 PartitionSizeBytes mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := partitionRequests[0].GetPartitionOptions().GetMaxPartitions(), int64(0); g != w {
		t.Errorf("req1 MaxPartitions mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := partitionRequests[1].GetPartitionOptions().GetPartitionSizeBytes(), int64(1024); g != w {
		t.Errorf("req2 PartitionSizeBytes mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := partitionRequests[1].GetPartitionOptions().GetMaxPartitions(), int64(8); g != w {
		t.Errorf("req2 MaxPartitions mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConn_InternalPropertiesRejectedBySQL_MockServer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		statement string
		isQuery   bool
		args      []any
	}{
		{name: "SET decode_option", statement: "SET decode_option = '1'"},
		{name: "SHOW decode_option", statement: "SHOW VARIABLE decode_option", isQuery: true},
		{
			name:      "SHOW decode_option while active in statement scope",
			statement: "SHOW VARIABLE decode_option",
			isQuery:   true,
			args:      []any{ExecOptions{DecodeOption: DecodeOptionProto}},
		},
		{name: "RESET decode_option", statement: "RESET decode_option"},
		{name: "SET return_result_set_metadata", statement: "SET return_result_set_metadata = true"},
		{name: "SHOW return_result_set_stats", statement: "SHOW VARIABLE return_result_set_stats", isQuery: true},
		{name: "SET direct_execute_query", statement: "SET direct_execute_query = true"},
		{name: "SHOW direct_execute_context", statement: "SHOW VARIABLE direct_execute_context", isQuery: true},
		{name: "SHOW query_metadata", statement: "SHOW VARIABLE query_metadata", isQuery: true},
		{name: "SET partition_query", statement: "SET partition_query = true"},
		{name: "SHOW partition_bytes", statement: "SHOW VARIABLE partition_bytes", isQuery: true},
		{name: "SHOW execute_partition", statement: "SHOW VARIABLE execute_partition", isQuery: true},
		{name: "SET query_mode", statement: "SET query_mode = 'PLAN'"},
		{name: "SET exec_data_boost_enabled", statement: "SET exec_data_boost_enabled = true"},
		{name: "SHOW last_statement", statement: "SHOW VARIABLE last_statement", isQuery: true},
		{name: "SHOW exec_query_options", statement: "SHOW VARIABLE exec_query_options", isQuery: true},
	}

	db, _, teardown := setupTestDBConnection(t)
	t.Cleanup(teardown)

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var err error
			if tc.isQuery {
				err = mustQueryError(t, db, tc.statement, tc.args...)
			} else {
				_, err = db.ExecContext(context.Background(), tc.statement, tc.args...)
				if err == nil {
					t.Fatalf("expected error for internal property statement %q, got nil", tc.statement)
				}
			}
			if g, w := status.Code(err), codes.InvalidArgument; g != w {
				t.Errorf("error code mismatch for %q\nGot:  %v (err=%v)\nWant: %v", tc.statement, g, err, w)
			}
		})
	}
}

func TestConn_DirectExecuteContext_Cancellation_MockServer(t *testing.T) {
	t.Parallel()

	_, connection, server := openMockConn(t)
	server.TestSpanner.PutExecutionTime(testutil.MethodExecuteStreamingSql, testutil.SimulatedExecutionTime{
		MinimumExecutionTime: 5 * time.Second,
	})

	directCtx, cancelDirect := context.WithCancel(context.Background())
	cancelDirect()
	err := mustQueryError(t, connection, testutil.SelectFooFromBar, ExecOptions{
		DirectExecuteQuery:   true,
		DirectExecuteContext: directCtx,
	})
	if g, w := spanner.ErrCode(err), codes.Canceled; g != w {
		t.Errorf("DirectExecuteContext error code mismatch\nGot:  %v (err=%v)\nWant: %v", g, err, w)
	}

	// Remove the delay and verify the canceled DirectExecuteContext did not leak to the next query.
	server.TestSpanner.PutExecutionTime(testutil.MethodExecuteStreamingSql, testutil.SimulatedExecutionTime{})
	mustQueryAll(t, connection, true, testutil.SelectFooFromBar, ExecOptions{DirectExecuteQuery: true})
}

func TestConn_QueryMetadata_SingleAndMultiStatement_MockServer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		query       string
		otherQuery  string
		wantIsMulti bool
	}{
		{
			name:        "single statement",
			query:       testutil.SelectFooFromBar,
			otherQuery:  testutil.SelectFooFromBar + ";" + testutil.SelectFooFromBar,
			wantIsMulti: false,
		},
		{
			name:        "multi statement",
			query:       testutil.SelectFooFromBar + ";" + testutil.SelectFooFromBar,
			otherQuery:  testutil.SelectFooFromBar,
			wantIsMulti: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			_, connection, _ := openMockConn(t)
			metadata := &QueryMetadata{IsMulti: !tc.wantIsMulti}
			mustQueryAll(t, connection, false, tc.query, ExecOptions{QueryMetadata: metadata})
			if g, w := metadata.IsMulti, tc.wantIsMulti; g != w {
				t.Errorf("QueryMetadata.IsMulti mismatch\nGot:  %v\nWant: %v", g, w)
			}

			// A subsequent query without QueryMetadata must not mutate the previous pointer.
			mustQueryAll(t, connection, false, tc.otherQuery)
			if g, w := metadata.IsMulti, tc.wantIsMulti; g != w {
				t.Errorf("QueryMetadata leaked into follow-up query\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func TestConn_ExecOptions_QueryMode_MockServer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		mode spannerpb.ExecuteSqlRequest_QueryMode
	}{
		{name: "PLAN", mode: spannerpb.ExecuteSqlRequest_PLAN},
		{name: "PROFILE", mode: spannerpb.ExecuteSqlRequest_PROFILE},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			_, connection, server := openMockConn(t)
			mode := tc.mode
			mustQueryAll(t, connection, false, testutil.SelectFooFromBar, ExecOptions{
				QueryOptions: spanner.QueryOptions{Mode: &mode},
			})
			mustQueryAll(t, connection, false, testutil.SelectFooFromBar)

			executeRequests := requireRequests[*spannerpb.ExecuteSqlRequest](t, server.TestSpanner.DrainRequestsFromServer(), 2)
			if g, w := executeRequests[0].GetQueryMode(), tc.mode; g != w {
				t.Errorf("first request QueryMode mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := executeRequests[1].GetQueryMode(), spannerpb.ExecuteSqlRequest_NORMAL; g != w {
				t.Errorf("follow-up request QueryMode leaked\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func TestConn_ExecOptions_ExcludeTxnFromChangeStreams_MockServer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		execOptions ExecOptions
		isPDML      bool
	}{
		{
			name:        "TransactionOptions on autocommit DML",
			execOptions: ExecOptions{TransactionOptions: spanner.TransactionOptions{ExcludeTxnFromChangeStreams: true}},
		},
		{
			name:        "QueryOptions on autocommit DML",
			execOptions: ExecOptions{QueryOptions: spanner.QueryOptions{ExcludeTxnFromChangeStreams: true}},
		},
		{
			name: "QueryOptions on PartitionedNonAtomic DML",
			execOptions: ExecOptions{
				AutocommitDMLMode: PartitionedNonAtomic,
				QueryOptions:      spanner.QueryOptions{ExcludeTxnFromChangeStreams: true},
			},
			isPDML: true,
		},
		{
			name: "TransactionOptions on PartitionedNonAtomic DML",
			execOptions: ExecOptions{
				AutocommitDMLMode:  PartitionedNonAtomic,
				TransactionOptions: spanner.TransactionOptions{ExcludeTxnFromChangeStreams: true},
			},
			isPDML: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			_, connection, server := openMockConn(t)
			mustExec(t, connection, testutil.UpdateBarSetFoo, tc.execOptions)
			firstRequests := server.TestSpanner.DrainRequestsFromServer()

			if tc.isPDML {
				txOptions := requireRequests[*spannerpb.BeginTransactionRequest](t, firstRequests, 1)[0].GetOptions()
				if txOptions.GetPartitionedDml() == nil {
					t.Fatalf("expected PartitionedDml transaction options, got %v", txOptions)
				}
				if g, w := txOptions.GetExcludeTxnFromChangeStreams(), true; g != w {
					t.Errorf("PDML ExcludeTxnFromChangeStreams mismatch\nGot:  %v\nWant: %v", g, w)
				}
			} else {
				execRequest := requireRequests[*spannerpb.ExecuteSqlRequest](t, firstRequests, 1)[0]
				if g, w := execRequest.GetTransaction().GetBegin().GetExcludeTxnFromChangeStreams(), true; g != w {
					t.Errorf("DML ExcludeTxnFromChangeStreams mismatch\nGot:  %v\nWant: %v", g, w)
				}
			}

			// Follow-up DML must not inherit ExcludeTxnFromChangeStreams or PartitionedNonAtomic.
			mustExec(t, connection, testutil.UpdateBarSetFoo)
			followRequest := requireRequests[*spannerpb.ExecuteSqlRequest](t, server.TestSpanner.DrainRequestsFromServer(), 1)[0]
			if g, w := followRequest.GetTransaction().GetBegin().GetExcludeTxnFromChangeStreams(), false; g != w {
				t.Errorf("follow-up ExcludeTxnFromChangeStreams leaked\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func TestConn_ExecOptions_CommitOptionsOverride_MockServer(t *testing.T) {
	t.Parallel()

	_, connection, server := openMockConn(t)
	mustExec(t, connection, "SET max_commit_delay = '10ms'")
	mustExec(t, connection, "SET return_commit_stats = false")

	zeroDelay := time.Duration(0)
	mustExec(t, connection, testutil.UpdateBarSetFoo, ExecOptions{
		TransactionOptions: spanner.TransactionOptions{
			CommitOptions: spanner.CommitOptions{
				ReturnCommitStats: true,
				MaxCommitDelay:    &zeroDelay,
			},
		},
	})
	mustExec(t, connection, testutil.UpdateBarSetFoo)

	commitRequests := requireRequests[*spannerpb.CommitRequest](t, server.TestSpanner.DrainRequestsFromServer(), 2)
	if g, w := commitRequests[0].GetReturnCommitStats(), true; g != w {
		t.Errorf("first CommitRequest ReturnCommitStats mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if commitRequests[0].GetMaxCommitDelay() == nil || commitRequests[0].GetMaxCommitDelay().AsDuration() != 0 {
		t.Errorf("first CommitRequest MaxCommitDelay mismatch\nGot:  %v\nWant: 0s", commitRequests[0].GetMaxCommitDelay())
	}
	if g, w := commitRequests[1].GetReturnCommitStats(), false; g != w {
		t.Errorf("second CommitRequest ReturnCommitStats leaked\nGot:  %v\nWant: %v", g, w)
	}
	if commitRequests[1].GetMaxCommitDelay() == nil || commitRequests[1].GetMaxCommitDelay().AsDuration() != 10*time.Millisecond {
		t.Errorf("second CommitRequest MaxCommitDelay mismatch\nGot:  %v\nWant: 10ms", commitRequests[1].GetMaxCommitDelay())
	}
}

func TestConn_ExecOptions_TimestampBoundStrongOverridesConnectionStaleness_MockServer(t *testing.T) {
	t.Parallel()

	_, connection, server := openMockConn(t)
	mustExec(t, connection, "SET read_only_staleness = 'MAX_STALENESS 30s'")

	strong := spanner.StrongRead()
	mustQueryAll(t, connection, false, testutil.SelectFooFromBar, ExecOptions{TimestampBound: &strong})
	mustQueryAll(t, connection, false, testutil.SelectFooFromBar)

	executeRequests := requireRequests[*spannerpb.ExecuteSqlRequest](t, server.TestSpanner.DrainRequestsFromServer(), 2)
	firstReadOnly := executeRequests[0].GetTransaction().GetSingleUse().GetReadOnly()
	if firstReadOnly == nil || !firstReadOnly.GetStrong() {
		t.Errorf("first query ReadOnly timestamp bound mismatch\nGot:  %v\nWant: strong=true", firstReadOnly)
	}
	secondReadOnly := executeRequests[1].GetTransaction().GetSingleUse().GetReadOnly()
	if secondReadOnly == nil || secondReadOnly.GetMaxStaleness() == nil || secondReadOnly.GetMaxStaleness().AsDuration() != 30*time.Second {
		t.Errorf("second query ReadOnly timestamp bound mismatch\nGot:  %v\nWant: max_staleness=30s", secondReadOnly)
	}
}

func TestConn_ExecOptions_AutocommitDMLMode_MockServer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		useQuery bool
		mode     AutocommitDMLMode
		wantCode codes.Code
	}{
		{name: "ExecContext PartitionedNonAtomic", mode: PartitionedNonAtomic, wantCode: codes.OK},
		{name: "QueryContext PartitionedNonAtomic", useQuery: true, mode: PartitionedNonAtomic, wantCode: codes.OK},
		{name: "ExecContext invalid mode returns InvalidArgument", mode: AutocommitDMLMode(999), wantCode: codes.InvalidArgument},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			_, connection, server := openMockConn(t)
			ctx := context.Background()
			execOptions := ExecOptions{AutocommitDMLMode: tc.mode}
			var err error
			if tc.useQuery {
				var rows *sql.Rows
				rows, err = connection.QueryContext(ctx, testutil.UpdateBarSetFoo, execOptions)
				if rows != nil {
					for rows.Next() {
					}
					_ = rows.Close()
				}
			} else {
				_, err = connection.ExecContext(ctx, testutil.UpdateBarSetFoo, execOptions)
			}
			if g, w := status.Code(err), tc.wantCode; g != w {
				t.Fatalf("error code mismatch\nGot:  %v (err=%v)\nWant: %v", g, err, w)
			}

			requests := server.TestSpanner.DrainRequestsFromServer()
			if tc.wantCode != codes.OK {
				requireRequests[*spannerpb.ExecuteSqlRequest](t, requests, 0)
				return
			}
			beginRequest := requireRequests[*spannerpb.BeginTransactionRequest](t, requests, 1)[0]
			if beginRequest.GetOptions().GetPartitionedDml() == nil {
				t.Errorf("expected PartitionedDml BeginTransactionRequest")
			}

			// Follow-up DML without ExecOptions must revert to transactional DML.
			mustExec(t, connection, testutil.UpdateBarSetFoo)
			requireRequests[*spannerpb.BeginTransactionRequest](t, server.TestSpanner.DrainRequestsFromServer(), 0)
		})
	}
}

func TestConn_ExecOptions_MultipleAndInterleavedArgs_MockServer(t *testing.T) {
	t.Parallel()

	db, _, server := openMockConn(t)
	query := "SELECT FOO FROM BAR WHERE id = ? AND name = ?"
	if err := server.TestSpanner.PutStatementResult(
		"SELECT FOO FROM BAR WHERE id = @p1 AND name = @p2",
		&testutil.StatementResult{
			Type:      testutil.StatementResultResultSet,
			ResultSet: testutil.CreateSingleColumnInt64ResultSet([]int64{42}, "FOO"),
		},
	); err != nil {
		t.Fatalf("PutStatementResult failed: %v", err)
	}

	var typedNil *ExecOptions
	tests := []struct {
		name    string
		args    []any
		wantTag string
	}{
		{
			name: "interleaved between positional args with last ExecOptions winning",
			args: []any{
				int64(1),
				ExecOptions{QueryOptions: spanner.QueryOptions{RequestTag: "first_tag"}},
				"alice",
				&ExecOptions{QueryOptions: spanner.QueryOptions{RequestTag: "winning_tag"}},
			},
			wantTag: "winning_tag",
		},
		{
			name: "typed nil followed by pointer ExecOptions",
			args: []any{
				typedNil,
				int64(1),
				&ExecOptions{QueryOptions: spanner.QueryOptions{RequestTag: "after_nil"}},
				"alice",
			},
			wantTag: "after_nil",
		},
		{
			name: "ExecOptions followed by typed nil clears options",
			args: []any{
				int64(1),
				ExecOptions{QueryOptions: spanner.QueryOptions{RequestTag: "cleared_tag"}},
				"alice",
				typedNil,
			},
			wantTag: "",
		},
	}

	ctx := context.Background()
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			connection, err := db.Conn(ctx)
			if err != nil {
				t.Fatalf("failed to open connection: %v", err)
			}
			defer silentClose(connection)

			var foo int64
			if err := connection.QueryRowContext(ctx, query, tc.args...).Scan(&foo); err != nil {
				t.Fatalf("QueryRowContext failed: %v", err)
			}
			if g, w := foo, int64(42); g != w {
				t.Errorf("scanned value mismatch\nGot:  %v\nWant: %v", g, w)
			}

			request := requireRequests[*spannerpb.ExecuteSqlRequest](t, server.TestSpanner.DrainRequestsFromServer(), 1)[0]
			if g, w := request.GetRequestOptions().GetRequestTag(), tc.wantTag; g != w {
				t.Errorf("RequestTag mismatch\nGot:  %q\nWant: %q", g, w)
			}
			if g, w := request.GetParams().GetFields()["p1"].GetStringValue(), "1"; g != w {
				t.Errorf("p1 param mismatch\nGot:  %q\nWant: %q", g, w)
			}
			if g, w := request.GetParams().GetFields()["p2"].GetStringValue(), "alice"; g != w {
				t.Errorf("p2 param mismatch\nGot:  %q\nWant: %q", g, w)
			}
		})
	}
}

func TestConn_ExecOptions_InvalidInPostgreSQLInErrorTxState_MockServer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		isExec       bool
		query        string
		execOptions  ExecOptions
		wantCode     codes.Code
		wantSQLState string
	}{
		{
			name:  "QueryContext rejects sensitive PropertyValues",
			query: testutil.SelectFooFromBar,
			execOptions: ExecOptions{
				QueryOptions:   spanner.QueryOptions{RequestTag: "leaked_pg_tag"},
				PropertyValues: []PropertyValue{CreatePropertyValue("credentials", "/tmp/creds.json")},
			},
			wantCode:     codes.PermissionDenied,
			wantSQLState: "42501",
		},
		{
			name:   "ExecContext rejects invalid typed IsolationLevel",
			isExec: true,
			query:  testutil.UpdateBarSetFoo,
			execOptions: ExecOptions{
				QueryOptions:       spanner.QueryOptions{RequestTag: "leaked_pg_exec_tag"},
				TransactionOptions: spanner.TransactionOptions{IsolationLevel: spannerpb.TransactionOptions_IsolationLevel(999)},
			},
			wantCode: codes.InvalidArgument,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			_, connection, server := openMockConnWithConfig(t, "", databasepb.DatabaseDialect_POSTGRESQL)
			setPGInErrorTxBehavior(t, connection, connectionstate.InErrorTxBehaviorEnforceInErrorState)
			mustExec(t, connection, "BEGIN")
			server.TestSpanner.DrainRequestsFromServer()

			var err error
			if tc.isExec {
				_, err = connection.ExecContext(context.Background(), tc.query, tc.execOptions)
				if err == nil {
					t.Fatalf("expected ExecContext error, got nil")
				}
			} else {
				err = mustQueryError(t, connection, tc.query, tc.execOptions)
			}
			if g, w := status.Code(err), tc.wantCode; g != w {
				t.Errorf("error code mismatch\nGot:  %v (err=%v)\nWant: %v", g, err, w)
			}
			if tc.wantSQLState != "" && !strings.Contains(err.Error(), tc.wantSQLState) {
				t.Errorf("expected SQLSTATE %s in error message\nGot:  %v", tc.wantSQLState, err)
			}
			requireRequests[*spannerpb.ExecuteSqlRequest](t, server.TestSpanner.DrainRequestsFromServer(), 0)

			// Transaction must now be in error state 'E', rejecting subsequent queries with 25P02.
			abortedErr := mustQueryError(t, connection, testutil.SelectFooFromBar)
			if g, w := status.Code(abortedErr), codes.FailedPrecondition; g != w {
				t.Errorf("in-error tx status code mismatch\nGot:  %v (err=%v)\nWant: %v", g, abortedErr, w)
			}
			if !strings.Contains(abortedErr.Error(), "25P02") {
				t.Errorf("expected SQLSTATE 25P02 in error message\nGot:  %v", abortedErr)
			}

			mustExec(t, connection, "ROLLBACK")
			mustQueryAll(t, connection, true, testutil.SelectFooFromBar)
			afterRequest := requireRequests[*spannerpb.ExecuteSqlRequest](t, server.TestSpanner.DrainRequestsFromServer(), 1)[0]
			if g, w := afterRequest.GetRequestOptions().GetRequestTag(), ""; g != w {
				t.Errorf("post-ROLLBACK RequestTag leaked\nGot:  %q\nWant: %q", g, w)
			}
		})
	}
}

func TestConn_RunPartitionedQuery_PreservesExistingAutoPartitionModeAndCleansUpOnError_MockServer(t *testing.T) {
	t.Parallel()

	_, connection, server := openMockConn(t)
	ctx := context.Background()
	registerTestPartitions(t, server, 2, " "+testutil.SelectFooFromBar)

	mustExec(t, connection, "SET auto_partition_mode = true")
	mustQueryAll(t, connection, false, "RUN PARTITIONED QUERY "+testutil.SelectFooFromBar, ExecOptions{
		PartitionedQueryOptions: PartitionedQueryOptions{
			PartitionOptions: spanner.PartitionOptions{MaxPartitions: 2},
		},
	})
	var autoPartitionMode bool
	if err := connection.QueryRowContext(ctx, "SHOW VARIABLE auto_partition_mode").Scan(&autoPartitionMode); err != nil {
		t.Fatalf("SHOW VARIABLE auto_partition_mode failed: %v", err)
	}
	if g, w := autoPartitionMode, true; g != w {
		t.Errorf("auto_partition_mode after RUN PARTITIONED QUERY mismatch\nGot:  %v\nWant: %v", g, w)
	}

	mustExec(t, connection, "SET auto_partition_mode = false")
	server.TestSpanner.PutExecutionTime(testutil.MethodBeginTransaction, testutil.SimulatedExecutionTime{
		Errors: []error{status.Error(codes.InvalidArgument, "not partitionable")},
	})
	err := mustQueryError(t, connection, "RUN PARTITIONED QUERY "+testutil.SelectFooFromBar)
	if g, w := status.Code(err), codes.InvalidArgument; g != w {
		t.Fatalf("RUN PARTITIONED QUERY error code mismatch\nGot:  %v (err=%v)\nWant: %v", g, err, w)
	}
	if err := connection.QueryRowContext(ctx, "SHOW VARIABLE auto_partition_mode").Scan(&autoPartitionMode); err != nil {
		t.Fatalf("SHOW VARIABLE auto_partition_mode after error failed: %v", err)
	}
	if g, w := autoPartitionMode, false; g != w {
		t.Errorf("auto_partition_mode leaked after failed RUN PARTITIONED QUERY\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConn_MultiStatement_ExecOptionsSurviveImplicitCommitBeforeDDL_MockServer(t *testing.T) {
	t.Parallel()

	_, connection, server := openMockConn(t)
	emptyResponse, err := anypb.New(&emptypb.Empty{})
	if err != nil {
		t.Fatalf("anypb.New failed: %v", err)
	}
	server.TestDatabaseAdmin.SetResps([]proto.Message{
		&longrunningpb.Operation{
			Done:   true,
			Result: &longrunningpb.Operation_Response{Response: emptyResponse},
			Name:   "test-ddl-operation",
		},
	})

	query := testutil.SelectFooFromBar + ";" + testutil.SelectFooFromBar + ";CREATE TABLE singers (id INT64) PRIMARY KEY (id);" + testutil.SelectFooFromBar
	// 4 statements * 3 (metadata + data + stats) = 12 sub-result-sets.
	mustQueryProtoMultiStatement(t, connection, query, ExecOptions{
		DecodeOption:            DecodeOptionProto,
		ReturnResultSetMetadata: true,
		ReturnResultSetStats:    true,
		QueryOptions:            spanner.QueryOptions{RequestTag: "ddl_multi_tag"},
	}, 12)

	executeRequests := requireRequests[*spannerpb.ExecuteSqlRequest](t, server.TestSpanner.DrainRequestsFromServer(), 3)
	for index, request := range executeRequests {
		if g, w := request.GetRequestOptions().GetRequestTag(), "ddl_multi_tag"; g != w {
			t.Errorf("request[%d] RequestTag mismatch\nGot:  %q\nWant: %q", index, g, w)
		}
	}
}

func TestConn_ExecOptions_DataBoostOnSingleUseQuery_MockServer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		setSessionFlag bool
		queryArgs      []any
		wantDataBoost  bool
	}{
		{
			name:           "session data_boost_enabled ignored for single-use query",
			setSessionFlag: true,
			wantDataBoost:  false,
		},
		{
			name: "PropertyValues data_boost_enabled ignored for single-use query",
			queryArgs: []any{ExecOptions{
				PropertyValues: []PropertyValue{CreatePropertyValue("data_boost_enabled", "true")},
			}},
			wantDataBoost: false,
		},
		{
			name:          "statement-scoped ExecOptions DataBoostEnabled forwarded without leaking",
			queryArgs:     []any{ExecOptions{QueryOptions: spanner.QueryOptions{DataBoostEnabled: true}}},
			wantDataBoost: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			_, connection, server := openMockConn(t)
			if tc.setSessionFlag {
				mustExec(t, connection, "SET data_boost_enabled = true")
			}
			server.TestSpanner.DrainRequestsFromServer()

			mustQueryAll(t, connection, true, testutil.SelectFooFromBar, tc.queryArgs...)
			mustQueryAll(t, connection, true, testutil.SelectFooFromBar)

			executeRequests := requireRequests[*spannerpb.ExecuteSqlRequest](t, server.TestSpanner.DrainRequestsFromServer(), 2)
			if g, w := executeRequests[0].GetDataBoostEnabled(), tc.wantDataBoost; g != w {
				t.Errorf("first request DataBoostEnabled mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := executeRequests[1].GetDataBoostEnabled(), false; g != w {
				t.Errorf("follow-up request DataBoostEnabled leaked\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func TestConn_ExecOptions_TimestampBoundDoesNotOverrideExplicitReadOnlyTx_MockServer(t *testing.T) {
	t.Parallel()

	strong := spanner.StrongRead()
	exactStaleness := spanner.ExactStaleness(10 * time.Second)
	tests := []struct {
		name string
		run  func(t *testing.T, db *sql.DB, connection *sql.Conn, server *testutil.MockedSpannerInMemTestServer) *spannerpb.TransactionOptions_ReadOnly
	}{
		{
			name: "BeginReadOnlyTransaction",
			run: func(t *testing.T, db *sql.DB, _ *sql.Conn, server *testutil.MockedSpannerInMemTestServer) *spannerpb.TransactionOptions_ReadOnly {
				t.Helper()

				tx, err := BeginReadOnlyTransaction(context.Background(), db, ReadOnlyTransactionOptions{TimestampBound: exactStaleness})
				if err != nil {
					t.Fatalf("BeginReadOnlyTransaction failed: %v", err)
				}
				t.Cleanup(func() { _ = tx.Commit() })
				server.TestSpanner.DrainRequestsFromServer()
				mustQueryAll(t, tx, true, testutil.SelectFooFromBar, ExecOptions{TimestampBound: &strong})
				return requireRequests[*spannerpb.ExecuteSqlRequest](t, server.TestSpanner.DrainRequestsFromServer(), 1)[0].GetTransaction().GetBegin().GetReadOnly()
			},
		},
		{
			name: "BeginBatchReadOnlyTransaction",
			run: func(t *testing.T, db *sql.DB, _ *sql.Conn, server *testutil.MockedSpannerInMemTestServer) *spannerpb.TransactionOptions_ReadOnly {
				t.Helper()

				tx, err := BeginBatchReadOnlyTransaction(context.Background(), db, BatchReadOnlyTransactionOptions{TimestampBound: exactStaleness})
				if err != nil {
					t.Fatalf("BeginBatchReadOnlyTransaction failed: %v", err)
				}
				t.Cleanup(func() { _ = tx.Commit() })
				server.TestSpanner.DrainRequestsFromServer()
				mustQueryAll(t, tx, true, testutil.SelectFooFromBar, ExecOptions{TimestampBound: &strong})
				return requireRequests[*spannerpb.BeginTransactionRequest](t, server.TestSpanner.DrainRequestsFromServer(), 1)[0].GetOptions().GetReadOnly()
			},
		},
		{
			name: "multi-statement BEGIN READ ONLY",
			run: func(t *testing.T, _ *sql.DB, connection *sql.Conn, server *testutil.MockedSpannerInMemTestServer) *spannerpb.TransactionOptions_ReadOnly {
				t.Helper()

				server.TestSpanner.DrainRequestsFromServer()
				query := "BEGIN TRANSACTION READ ONLY; SET LOCAL read_only_staleness = 'EXACT_STALENESS 10s';" + testutil.SelectFooFromBar + "; COMMIT"
				mustQueryAll(t, connection, false, query, ExecOptions{TimestampBound: &strong})
				return requireRequests[*spannerpb.ExecuteSqlRequest](t, server.TestSpanner.DrainRequestsFromServer(), 1)[0].GetTransaction().GetBegin().GetReadOnly()
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			db, connection, server := openMockConn(t)
			readOnlyOpts := tc.run(t, db, connection, server)
			if readOnlyOpts == nil {
				t.Fatalf("expected non-nil ReadOnly transaction options")
			}
			if g, w := readOnlyOpts.GetExactStaleness().AsDuration(), 10*time.Second; readOnlyOpts.GetExactStaleness() == nil || g != w {
				t.Errorf("ExactStaleness mismatch\nGot:  %v\nWant: %v", readOnlyOpts, w)
			}
		})
	}
}

func TestConn_ExecOptions_BeginTransactionOptionDoesNotOverrideExplicitTx_MockServer(t *testing.T) {
	t.Parallel()

	inlineExecOpts := ExecOptions{
		TransactionOptions: spanner.TransactionOptions{BeginTransactionOption: spanner.InlinedBeginTransaction},
	}
	tests := []struct {
		name     string
		readOnly bool
	}{
		{name: "read-only transaction", readOnly: true},
		{name: "read-write transaction", readOnly: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			db, _, server := openMockConn(t)
			ctx := context.Background()
			var tx *sql.Tx
			var err error
			if tc.readOnly {
				tx, err = BeginReadOnlyTransaction(ctx, db, ReadOnlyTransactionOptions{BeginTransactionOption: spanner.ExplicitBeginTransaction})
			} else {
				tx, err = BeginReadWriteTransaction(ctx, db, ReadWriteTransactionOptions{
					TransactionOptions: spanner.TransactionOptions{BeginTransactionOption: spanner.ExplicitBeginTransaction},
				})
			}
			if err != nil {
				t.Fatalf("failed to begin transaction: %v", err)
			}
			t.Cleanup(func() { _ = tx.Rollback() })
			server.TestSpanner.DrainRequestsFromServer()

			if tc.readOnly {
				mustQueryAll(t, tx, true, testutil.SelectFooFromBar, inlineExecOpts)
			} else {
				mustExec(t, tx, testutil.UpdateBarSetFoo, inlineExecOpts)
			}
			if err := tx.Commit(); err != nil {
				t.Fatalf("Commit failed: %v", err)
			}
			requireRequests[*spannerpb.BeginTransactionRequest](t, server.TestSpanner.DrainRequestsFromServer(), 1)
		})
	}
}

func TestConn_ExecOptions_RetryAbortsPropertyDoesNotOverrideExplicitReadWriteTx_MockServer(t *testing.T) {
	t.Parallel()

	_, connection, server := openMockConn(t)
	injectAbortedCommit(t, server)

	mustExec(t, connection, "BEGIN")
	t.Cleanup(func() { _, _ = connection.ExecContext(context.Background(), "ROLLBACK") })
	server.TestSpanner.DrainRequestsFromServer()

	disableRetryOpts := ExecOptions{
		PropertyValues: []PropertyValue{CreatePropertyValue("retry_aborts_internally", "false")},
	}
	mustExec(t, connection, testutil.UpdateBarSetFoo, disableRetryOpts)
	mustExec(t, connection, "COMMIT")

	requests := server.TestSpanner.DrainRequestsFromServer()
	requireRequests[*spannerpb.ExecuteSqlRequest](t, requests, 2)
	requireRequests[*spannerpb.CommitRequest](t, requests, 2)
}

func TestConn_RunPartitionedQuery_MultiStatementIsolatesAutoPartitionMode_MockServer(t *testing.T) {
	t.Parallel()

	db, _, server := openMockConn(t)
	registerTestPartitions(t, server, 2, " "+testutil.SelectFooFromBar)

	tx, err := BeginBatchReadOnlyTransaction(context.Background(), db, BatchReadOnlyTransactionOptions{})
	if err != nil {
		t.Fatalf("BeginBatchReadOnlyTransaction failed: %v", err)
	}
	defer func() { _ = tx.Commit() }()
	server.TestSpanner.DrainRequestsFromServer()

	query := "RUN PARTITIONED QUERY " + testutil.SelectFooFromBar + ";" + testutil.SelectFooFromBar
	mustQueryAll(t, tx, false, query, ExecOptions{
		QueryOptions:            spanner.QueryOptions{RequestTag: "outer_rpq_tag"},
		PartitionedQueryOptions: PartitionedQueryOptions{PartitionOptions: spanner.PartitionOptions{MaxPartitions: 2}},
	})

	requests := server.TestSpanner.DrainRequestsFromServer()
	requireRequests[*spannerpb.PartitionQueryRequest](t, requests, 1)
	partitionedCount := 0
	unpartitionedCount := 0
	for _, request := range requireRequests[*spannerpb.ExecuteSqlRequest](t, requests, -1) {
		if len(request.GetPartitionToken()) > 0 {
			partitionedCount++
		} else {
			unpartitionedCount++
		}
		if g, w := request.GetRequestOptions().GetRequestTag(), "outer_rpq_tag"; g != w {
			t.Errorf("ExecuteSqlRequest RequestTag mismatch (partition=%q)\nGot:  %q\nWant: %q", request.GetPartitionToken(), g, w)
		}
	}
	if g, w := partitionedCount, 2; g != w {
		t.Errorf("partitioned ExecuteSqlRequest count mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := unpartitionedCount, 1; g != w {
		t.Errorf("unpartitioned ExecuteSqlRequest count mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConn_StartBatchDMLWithOptions_PreservesTagsOnError_MockServer(t *testing.T) {
	t.Parallel()

	_, connection, server := openMockConn(t)
	mustExec(t, connection, "SET statement_tag = 'session_stmt_tag'")
	mustExec(t, connection, "SET transaction_tag = 'session_tx_tag'")

	err := connection.Raw(func(driverConn any) error {
		_, startErr := driverConn.(*conn).startBatchDMLWithOptions(false, &ExecOptions{
			QueryOptions:      spanner.QueryOptions{RequestTag: "invalid_batch_tag"},
			AutocommitDMLMode: AutocommitDMLMode(999),
		})
		return startErr
	})
	if g, w := status.Code(err), codes.InvalidArgument; g != w {
		t.Fatalf("error code mismatch\nGot:  %v (err=%v)\nWant: %v", g, err, w)
	}

	server.TestSpanner.DrainRequestsFromServer()
	mustExec(t, connection, testutil.UpdateBarSetFoo)
	request := requireRequests[*spannerpb.ExecuteSqlRequest](t, server.TestSpanner.DrainRequestsFromServer(), 1)[0]
	if g, w := request.GetRequestOptions().GetRequestTag(), "session_stmt_tag"; g != w {
		t.Errorf("session statement_tag was not preserved\nGot:  %q\nWant: %q", g, w)
	}
	if g, w := request.GetRequestOptions().GetTransactionTag(), "session_tx_tag"; g != w {
		t.Errorf("session transaction_tag was not preserved\nGot:  %q\nWant: %q", g, w)
	}
}

func TestConn_AutoBatchDml_FlushUsesBatchOptionsNotQueryExecOptions_MockServer(t *testing.T) {
	t.Parallel()

	_, connection, server := openMockConn(t)
	mustExec(t, connection, "SET auto_batch_dml = true")
	mustExec(t, connection, fmt.Sprintf("SET auto_batch_dml_update_count = %d", testutil.UpdateBarSetFooRowCount))
	mustExec(t, connection, "BEGIN")
	t.Cleanup(func() { _, _ = connection.ExecContext(context.Background(), "ROLLBACK") })
	server.TestSpanner.DrainRequestsFromServer()

	mustExec(t, connection, testutil.UpdateBarSetFoo, ExecOptions{
		QueryOptions: spanner.QueryOptions{RequestTag: "dml_batch_tag"},
	})
	mustQueryAll(t, connection, true, testutil.SelectFooFromBar, ExecOptions{
		QueryOptions: spanner.QueryOptions{RequestTag: "select_query_tag"},
	})
	mustExec(t, connection, "COMMIT")

	requests := server.TestSpanner.DrainRequestsFromServer()
	batchRequest := requireRequests[*spannerpb.ExecuteBatchDmlRequest](t, requests, 1)[0]
	if g, w := batchRequest.GetRequestOptions().GetRequestTag(), "dml_batch_tag"; g != w {
		t.Errorf("flushed batch RequestTag mismatch\nGot:  %q\nWant: %q", g, w)
	}
	executeRequest := requireRequests[*spannerpb.ExecuteSqlRequest](t, requests, 1)[0]
	if g, w := executeRequest.GetRequestOptions().GetRequestTag(), "select_query_tag"; g != w {
		t.Errorf("SELECT RequestTag mismatch\nGot:  %q\nWant: %q", g, w)
	}
}

func TestConn_RpcPriority_DsnNotClearedBySetNull_MockServer(t *testing.T) {
	t.Parallel()

	// TODO: Stop seeding ClientConfig query, read, and commit priorities from DSN startup parameters
	// so SET rpc_priority = NULL clears the priority on outgoing RPCs.
	_, connection, server := openMockConnWithConfig(t, "rpcPriority=Medium", databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL)
	server.TestSpanner.DrainRequestsFromServer()

	mustExec(t, connection, "SET rpc_priority = NULL")
	mustQueryAll(t, connection, true, testutil.SelectFooFromBar)
	request := requireRequests[*spannerpb.ExecuteSqlRequest](t, server.TestSpanner.DrainRequestsFromServer(), 1)[0]
	if g, w := request.GetRequestOptions().GetPriority(), spannerpb.RequestOptions_PRIORITY_MEDIUM; g != w {
		t.Errorf("ExecuteSqlRequest priority mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConn_AutoPartitionedQuery_IgnoresExecOptionsTimestampBound_MockServer(t *testing.T) {
	t.Parallel()

	// TODO: Forward ExecOptions.TimestampBound via BatchReadOnlyTransactionOptions when opening
	// the implicit batch read-only transaction for ad-hoc auto-partitioned queries.
	_, connection, server := openMockConn(t)
	registerTestPartitions(t, server, 2, testutil.SelectFooFromBar)
	server.TestSpanner.DrainRequestsFromServer()

	exactStaleness := spanner.ExactStaleness(10 * time.Second)
	mustQueryAll(t, connection, false, testutil.SelectFooFromBar, ExecOptions{
		TimestampBound: &exactStaleness,
		PartitionedQueryOptions: PartitionedQueryOptions{
			AutoPartitionQuery: true,
			PartitionOptions:   spanner.PartitionOptions{MaxPartitions: 2},
		},
	})
	readOnlyOpts := requireRequests[*spannerpb.BeginTransactionRequest](t, server.TestSpanner.DrainRequestsFromServer(), 1)[0].GetOptions().GetReadOnly()
	if !readOnlyOpts.GetStrong() {
		t.Errorf("expected implicit batch read-only transaction to use strong read\nGot:  %v\nWant: strong=true", readOnlyOpts)
	}
}

func TestConn_ExecOptions_TransactionModePropertiesDoNotOverrideExplicitTx_MockServer(t *testing.T) {
	t.Parallel()

	beginReadOnly := func(t *testing.T, db *sql.DB) *sql.Tx {
		t.Helper()

		tx, err := db.BeginTx(context.Background(), &sql.TxOptions{ReadOnly: true})
		if err != nil {
			t.Fatalf("BeginTx(ReadOnly) failed: %v", err)
		}
		return tx
	}
	tests := []struct {
		name              string
		setupTx           func(t *testing.T, db *sql.DB) *sql.Tx
		multiStatement    bool
		autoPartitioned   bool
		propertyName      string
		propertyValue     string
		wantBeginReqCount int
		wantCommitCount   int
		wantInlineRO      bool
		wantInlineRW      bool
	}{
		{
			name:          "read-only transaction ignores transaction_read_only=false",
			setupTx:       beginReadOnly,
			propertyName:  "transaction_read_only",
			propertyValue: "false",
			wantInlineRO:  true,
		},
		{
			name: "read-write transaction ignores transaction_read_only=true",
			setupTx: func(t *testing.T, db *sql.DB) *sql.Tx {
				t.Helper()

				tx, err := db.BeginTx(context.Background(), &sql.TxOptions{})
				if err != nil {
					t.Fatalf("BeginTx(ReadWrite) failed: %v", err)
				}
				return tx
			},
			propertyName:    "transaction_read_only",
			propertyValue:   "true",
			wantCommitCount: 1,
			wantInlineRW:    true,
		},
		{
			name: "batch read-only transaction ignores transaction_batch_read_only=false",
			setupTx: func(t *testing.T, db *sql.DB) *sql.Tx {
				t.Helper()

				tx, err := BeginBatchReadOnlyTransaction(context.Background(), db, BatchReadOnlyTransactionOptions{})
				if err != nil {
					t.Fatalf("BeginBatchReadOnlyTransaction failed: %v", err)
				}
				return tx
			},
			propertyName:      "transaction_batch_read_only",
			propertyValue:     "false",
			wantBeginReqCount: 1,
		},
		{
			name:          "read-only transaction ignores transaction_batch_read_only=true",
			setupTx:       beginReadOnly,
			propertyName:  "transaction_batch_read_only",
			propertyValue: "true",
			wantInlineRO:  true,
		},
		{
			name:           "multi-statement BEGIN READ ONLY ignores transaction_read_only=false",
			multiStatement: true,
			propertyName:   "transaction_read_only",
			propertyValue:  "false",
			wantInlineRO:   true,
		},
		{
			name:              "auto-partitioned query ignores transaction_batch_read_only=false",
			autoPartitioned:   true,
			propertyName:      "transaction_batch_read_only",
			propertyValue:     "false",
			wantBeginReqCount: 1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			db, connection, server := openMockConn(t)
			execOptions := ExecOptions{
				PropertyValues: []PropertyValue{CreatePropertyValue(tc.propertyName, tc.propertyValue)},
			}
			if tc.autoPartitioned {
				registerTestPartitions(t, server, 2, testutil.SelectFooFromBar)
				execOptions.PartitionedQueryOptions = PartitionedQueryOptions{
					AutoPartitionQuery: true,
					PartitionOptions:   spanner.PartitionOptions{MaxPartitions: 2},
				}
			}

			var tx *sql.Tx
			if tc.setupTx != nil {
				tx = tc.setupTx(t, db)
				t.Cleanup(func() { _ = tx.Rollback() })
			}
			server.TestSpanner.DrainRequestsFromServer()

			switch {
			case tc.multiStatement:
				t.Cleanup(func() { _, _ = connection.ExecContext(context.Background(), "ROLLBACK") })
				mustQueryAll(t, connection, false, "BEGIN TRANSACTION READ ONLY;"+testutil.SelectFooFromBar, execOptions)
				mustExec(t, connection, "COMMIT")
			case tc.autoPartitioned:
				mustQueryAll(t, connection, false, testutil.SelectFooFromBar, execOptions)
			default:
				mustQueryAll(t, tx, false, testutil.SelectFooFromBar, execOptions)
				if err := tx.Commit(); err != nil {
					t.Fatalf("Commit failed: %v", err)
				}
			}

			requests := server.TestSpanner.DrainRequestsFromServer()
			beginRequests := requireRequests[*spannerpb.BeginTransactionRequest](t, requests, tc.wantBeginReqCount)
			if tc.wantBeginReqCount == 1 && beginRequests[0].GetOptions().GetReadOnly() == nil {
				t.Errorf("expected explicit BeginTransactionRequest with read-only options\nGot:  %v\nWant: non-nil ReadOnly", beginRequests[0])
			}
			requireRequests[*spannerpb.CommitRequest](t, requests, tc.wantCommitCount)
			if tc.wantInlineRO || tc.wantInlineRW {
				beginOpts := requireRequests[*spannerpb.ExecuteSqlRequest](t, requests, 1)[0].GetTransaction().GetBegin()
				if tc.wantInlineRO && beginOpts.GetReadOnly() == nil {
					t.Errorf("expected inline read-only begin options\nGot:  %v\nWant: non-nil ReadOnly", beginOpts)
				}
				if tc.wantInlineRW && beginOpts.GetReadWrite() == nil {
					t.Errorf("expected inline read-write begin options\nGot:  %v\nWant: non-nil ReadWrite", beginOpts)
				}
			}
		})
	}
}

func TestConn_ExecOptions_TransactionReadOnlyDoesNotOverrideStartBatchDML_MockServer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		readOnly      bool
		propertyValue string
		wantErrCode   codes.Code
	}{
		{name: "read-write transaction ignores transaction_read_only=true", propertyValue: "true", wantErrCode: codes.OK},
		{name: "read-only transaction ignores transaction_read_only=false", readOnly: true, propertyValue: "false", wantErrCode: codes.FailedPrecondition},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			db, _, server := openMockConn(t)
			ctx := context.Background()
			tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: tc.readOnly})
			if err != nil {
				t.Fatalf("BeginTx failed: %v", err)
			}
			t.Cleanup(func() { _ = tx.Rollback() })
			server.TestSpanner.DrainRequestsFromServer()

			_, err = tx.ExecContext(ctx, "START BATCH DML", ExecOptions{
				PropertyValues: []PropertyValue{CreatePropertyValue("transaction_read_only", tc.propertyValue)},
			})
			if g, w := spanner.ErrCode(err), tc.wantErrCode; g != w {
				t.Fatalf("START BATCH DML error code mismatch\nGot:  %v (err=%v)\nWant: %v", g, err, w)
			}
			if tc.readOnly {
				if err := tx.Rollback(); err != nil {
					t.Fatalf("Rollback failed: %v", err)
				}
				requireRequests[*spannerpb.CommitRequest](t, server.TestSpanner.DrainRequestsFromServer(), 0)
				return
			}
			mustExec(t, tx, testutil.UpdateBarSetFoo)
			mustExec(t, tx, "RUN BATCH")
			if err := tx.Commit(); err != nil {
				t.Fatalf("Commit failed: %v", err)
			}
			requests := server.TestSpanner.DrainRequestsFromServer()
			requireRequests[*spannerpb.ExecuteBatchDmlRequest](t, requests, 1)
			requireRequests[*spannerpb.CommitRequest](t, requests, 1)
		})
	}
}

func TestConn_ExecOptions_AutoBatchDmlPropertiesIgnored_MockServer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		run  func(t *testing.T, connection *sql.Conn, server *testutil.MockedSpannerInMemTestServer)
	}{
		{
			name: "auto_batch_dml=true does not start batch outliving statement",
			run: func(t *testing.T, connection *sql.Conn, server *testutil.MockedSpannerInMemTestServer) {
				t.Helper()

				tx, err := connection.BeginTx(context.Background(), &sql.TxOptions{})
				if err != nil {
					t.Fatalf("BeginTx failed: %v", err)
				}
				t.Cleanup(func() { _ = tx.Rollback() })
				server.TestSpanner.DrainRequestsFromServer()

				mustExec(t, tx, testutil.UpdateBarSetFoo, ExecOptions{
					PropertyValues: []PropertyValue{CreatePropertyValue("auto_batch_dml", "true")},
				})
				mustExec(t, tx, testutil.UpdateBarSetFoo)
				if err := tx.Commit(); err != nil {
					t.Fatalf("Commit failed: %v", err)
				}
				requests := server.TestSpanner.DrainRequestsFromServer()
				requireRequests[*spannerpb.ExecuteBatchDmlRequest](t, requests, 0)
				requireRequests[*spannerpb.ExecuteSqlRequest](t, requests, 2)
			},
		},
		{
			name: "auto_batch_dml_update_count_verification=false does not bypass flush verification",
			run: func(t *testing.T, connection *sql.Conn, _ *testutil.MockedSpannerInMemTestServer) {
				t.Helper()

				mustExec(t, connection, "SET auto_batch_dml = true")
				mustExec(t, connection, fmt.Sprintf("SET auto_batch_dml_update_count = %d", testutil.UpdateBarSetFooRowCount+10))
				mustExec(t, connection, "SET auto_batch_dml_update_count_verification = true")
				tx, err := connection.BeginTx(context.Background(), &sql.TxOptions{})
				if err != nil {
					t.Fatalf("BeginTx failed: %v", err)
				}
				t.Cleanup(func() { _ = tx.Rollback() })

				mustExec(t, tx, testutil.UpdateBarSetFoo)
				err = mustQueryError(t, tx, testutil.SelectFooFromBar, ExecOptions{
					PropertyValues: []PropertyValue{CreatePropertyValue("auto_batch_dml_update_count_verification", "false")},
				})
				if !strings.Contains(err.Error(), "verifying auto-dml-batch failed") {
					t.Errorf("expected auto-batch update count verification error\nGot:  %v\nWant: error containing %q", err, "verifying auto-dml-batch failed")
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			_, connection, server := openMockConn(t)
			tc.run(t, connection, server)
		})
	}
}

func TestConn_ExecOptions_ReadOnlyStalenessMultiStatementAutocommitTransition_MockServer(t *testing.T) {
	t.Parallel()

	_, connection, server := openMockConn(t)
	server.TestSpanner.DrainRequestsFromServer()

	exactStaleness := spanner.ExactStaleness(10 * time.Second)
	query := "BEGIN TRANSACTION READ ONLY;" + testutil.SelectFooFromBar + ";COMMIT;" + testutil.SelectFooFromBar
	mustQueryAll(t, connection, false, query, ExecOptions{TimestampBound: &exactStaleness})

	executeRequests := requireRequests[*spannerpb.ExecuteSqlRequest](t, server.TestSpanner.DrainRequestsFromServer(), 2)
	txReadOnly := executeRequests[0].GetTransaction().GetBegin().GetReadOnly()
	if !txReadOnly.GetStrong() {
		t.Errorf("transactional SELECT should ignore statement-scoped TimestampBound\nGot:  %v\nWant: strong=true", txReadOnly)
	}
	singleUseReadOnly := executeRequests[1].GetTransaction().GetSingleUse().GetReadOnly()
	if g, w := singleUseReadOnly.GetExactStaleness().AsDuration(), 10*time.Second; g != w {
		t.Errorf("post-COMMIT autocommit SELECT exact staleness mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConn_RunBatchDML_AbortedCommitRetryPreservesBatchOptions_MockServer(t *testing.T) {
	t.Parallel()

	db, _, server := openMockConn(t)
	injectAbortedCommit(t, server)

	tx, err := db.BeginTx(context.Background(), &sql.TxOptions{})
	if err != nil {
		t.Fatalf("BeginTx failed: %v", err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	server.TestSpanner.DrainRequestsFromServer()

	mustExec(t, tx, "START BATCH DML", ExecOptions{
		QueryOptions:       spanner.QueryOptions{RequestTag: "batch_tag", Priority: spannerpb.RequestOptions_PRIORITY_HIGH},
		TransactionOptions: spanner.TransactionOptions{TransactionTag: "batch_tx_tag", CommitPriority: spannerpb.RequestOptions_PRIORITY_HIGH},
	})
	mustExec(t, tx, testutil.UpdateBarSetFoo)
	mustExec(t, tx, "RUN BATCH", ExecOptions{
		QueryOptions:       spanner.QueryOptions{RequestTag: "run_tag", Priority: spannerpb.RequestOptions_PRIORITY_LOW},
		TransactionOptions: spanner.TransactionOptions{TransactionTag: "run_tx_tag", CommitPriority: spannerpb.RequestOptions_PRIORITY_LOW},
	})
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}

	requests := server.TestSpanner.DrainRequestsFromServer()
	for index, batchRequest := range requireRequests[*spannerpb.ExecuteBatchDmlRequest](t, requests, 2) {
		reqOpts := batchRequest.GetRequestOptions()
		if g, w := reqOpts.GetRequestTag(), "batch_tag"; g != w {
			t.Errorf("ExecuteBatchDmlRequest[%d] RequestTag mismatch\nGot:  %q\nWant: %q", index, g, w)
		}
		if g, w := reqOpts.GetTransactionTag(), "batch_tx_tag"; g != w {
			t.Errorf("ExecuteBatchDmlRequest[%d] TransactionTag mismatch\nGot:  %q\nWant: %q", index, g, w)
		}
		if g, w := reqOpts.GetPriority(), spannerpb.RequestOptions_PRIORITY_HIGH; g != w {
			t.Errorf("ExecuteBatchDmlRequest[%d] Priority mismatch\nGot:  %v\nWant: %v", index, g, w)
		}
	}
	for index, commitRequest := range requireRequests[*spannerpb.CommitRequest](t, requests, 2) {
		reqOpts := commitRequest.GetRequestOptions()
		if g, w := reqOpts.GetTransactionTag(), "batch_tx_tag"; g != w {
			t.Errorf("CommitRequest[%d] TransactionTag mismatch\nGot:  %q\nWant: %q", index, g, w)
		}
		if g, w := reqOpts.GetPriority(), spannerpb.RequestOptions_PRIORITY_HIGH; g != w {
			t.Errorf("CommitRequest[%d] Priority mismatch\nGot:  %v\nWant: %v", index, g, w)
		}
	}
}

func TestConn_ExecOptions_DataBoostPropertyValuesAppliedToAutoPartitionedQuery_MockServer(t *testing.T) {
	t.Parallel()

	_, connection, server := openMockConn(t)
	registerTestPartitions(t, server, 2, testutil.SelectFooFromBar)
	server.TestSpanner.DrainRequestsFromServer()

	mustQueryAll(t, connection, false, testutil.SelectFooFromBar, ExecOptions{
		PropertyValues: []PropertyValue{CreatePropertyValue("data_boost_enabled", "true")},
		PartitionedQueryOptions: PartitionedQueryOptions{
			AutoPartitionQuery: true,
			PartitionOptions:   spanner.PartitionOptions{MaxPartitions: 2},
		},
	})
	for index, request := range requireRequests[*spannerpb.ExecuteSqlRequest](t, server.TestSpanner.DrainRequestsFromServer(), 2) {
		if g, w := request.GetDataBoostEnabled(), true; g != w {
			t.Errorf("ExecuteSqlRequest[%d] DataBoostEnabled mismatch\nGot:  %v\nWant: %v", index, g, w)
		}
	}
}
