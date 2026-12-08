package main

import (
	"bufio"
	"context"
	cryptorand "crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/iotest"
	"time"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	"cloud.google.com/go/spanner"
	"cloud.google.com/go/spanner/admin/database/apiv1/databasepb"
	sppb "cloud.google.com/go/spanner/apiv1/spannerpb"
	"github.com/google/uuid"
	"github.com/googleapis/go-sql-spanner/testutil"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/structpb"
	pb "spannerlib/grpc-server/google/spannerlib/v1"
	"spannerlib/grpc-server/internal/transport"
)

func TestCreatePool(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	server, teardown := setupMockSpannerServer(t)
	defer teardown()
	dsn := fmt.Sprintf("%s/projects/p/instances/i/databases/d?useplaintext=true", server.Address)

	client, cleanup := startTestSpannerLibServer(t)
	defer cleanup()

	pool, err := client.CreatePool(ctx, &pb.CreatePoolRequest{ConnectionString: dsn})
	if err != nil {
		t.Fatalf("failed to create pool: %v", err)
	}
	if pool.Id <= 0 {
		t.Fatalf("pool id should be greater than zero")
	}

	if _, err := client.ClosePool(ctx, pool); err != nil {
		t.Fatalf("failed to close pool: %v", err)
	}
}

func TestCreateConnection(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	server, teardown := setupMockSpannerServer(t)
	defer teardown()
	dsn := fmt.Sprintf("%s/projects/p/instances/i/databases/d?useplaintext=true", server.Address)

	client, cleanup := startTestSpannerLibServer(t)
	defer cleanup()

	pool, err := client.CreatePool(ctx, &pb.CreatePoolRequest{ConnectionString: dsn})
	if err != nil {
		t.Fatalf("failed to create pool: %v", err)
	}
	connection, err := client.CreateConnection(ctx, &pb.CreateConnectionRequest{Pool: pool})
	if err != nil {
		t.Fatalf("failed to create connection: %v", err)
	}
	if connection.Id <= 0 {
		t.Fatalf("connection id should be greater than zero")
	}

	if _, err := client.CloseConnection(ctx, connection); err != nil {
		t.Fatalf("failed to close connection: %v", err)
	}
	if _, err := client.ClosePool(ctx, pool); err != nil {
		t.Fatalf("failed to close pool: %v", err)
	}
}

func TestExecute(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	server, teardown := setupMockSpannerServer(t)
	defer teardown()
	dsn := fmt.Sprintf("%s/projects/p/instances/i/databases/d?useplaintext=true", server.Address)

	client, cleanup := startTestSpannerLibServer(t)
	defer cleanup()

	pool, err := client.CreatePool(ctx, &pb.CreatePoolRequest{ConnectionString: dsn})
	if err != nil {
		t.Fatalf("failed to create pool: %v", err)
	}
	connection, err := client.CreateConnection(ctx, &pb.CreateConnectionRequest{Pool: pool})
	if err != nil {
		t.Fatalf("failed to create connection: %v", err)
	}
	rows, err := client.Execute(ctx, &pb.ExecuteRequest{
		Connection:        connection,
		ExecuteSqlRequest: &sppb.ExecuteSqlRequest{Sql: testutil.SelectFooFromBar},
	})
	if err != nil {
		t.Fatalf("failed to execute: %v", err)
	}
	metadata, err := client.Metadata(ctx, rows)
	if err != nil {
		t.Fatalf("failed to get metadata: %v", err)
	}
	if g, w := len(metadata.RowType.Fields), 1; g != w {
		t.Fatalf("num fields mismatch\n Got: %d\nWant: %d", g, w)
	}

	numRows := 0
	for {
		row, err := client.Next(ctx, &pb.NextRequest{Rows: rows, FetchOptions: &pb.FetchOptions{NumRows: 1}})
		if err != nil {
			t.Fatalf("failed to fetch next row: %v", err)
		}
		if row.Values == nil {
			break
		}
		if g, w := len(row.Values), 1; g != w {
			t.Fatalf("num values mismatch\n Got: %v\nWant: %v", g, w)
		}
		numRows++
		if g, w := row.Values[0].GetStringValue(), fmt.Sprintf("%d", numRows); g != w {
			t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
		}
	}
	if g, w := numRows, 2; g != w {
		t.Fatalf("num rows mismatch\n Got: %v\nWant: %v", g, w)
	}
	stats, err := client.ResultSetStats(ctx, rows)
	if err != nil {
		t.Fatalf("failed to get stats: %v", err)
	}
	if g, w := stats.GetRowCountExact(), int64(0); g != w {
		t.Fatalf("row count mismatch\n Got: %v\nWant: %v", g, w)
	}
	if _, err := client.CloseRows(ctx, rows); err != nil {
		t.Fatalf("failed to close rows: %v", err)
	}

	if _, err := client.ClosePool(ctx, pool); err != nil {
		t.Fatalf("failed to close pool: %v", err)
	}
}

func TestExecuteWithTimeout(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	server, teardown := setupMockSpannerServer(t)
	defer teardown()
	dsn := fmt.Sprintf("%s/projects/p/instances/i/databases/d?useplaintext=true", server.Address)

	client, cleanup := startTestSpannerLibServer(t)
	defer cleanup()

	pool, err := client.CreatePool(ctx, &pb.CreatePoolRequest{ConnectionString: dsn})
	if err != nil {
		t.Fatalf("failed to create pool: %v", err)
	}
	connection, err := client.CreateConnection(ctx, &pb.CreateConnectionRequest{Pool: pool})
	if err != nil {
		t.Fatalf("failed to create connection: %v", err)
	}

	server.TestSpanner.PutExecutionTime(testutil.MethodExecuteStreamingSql, testutil.SimulatedExecutionTime{MinimumExecutionTime: 2 * time.Millisecond})
	withTimeout, cancel := context.WithTimeout(ctx, time.Millisecond)
	defer cancel()
	_, err = client.Execute(withTimeout, &pb.ExecuteRequest{
		Connection:        connection,
		ExecuteSqlRequest: &sppb.ExecuteSqlRequest{Sql: testutil.SelectFooFromBar},
	})
	if g, w := status.Code(err), codes.DeadlineExceeded; g != w {
		t.Fatalf("error code mismatch\n Got: %v\nWant: %v", g, w)
	}

	if _, err := client.ClosePool(ctx, pool); err != nil {
		t.Fatalf("failed to close pool: %v", err)
	}
}

func TestExecuteStreaming(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	server, teardown := setupMockSpannerServer(t)
	defer teardown()
	dsn := fmt.Sprintf("%s/projects/p/instances/i/databases/d?useplaintext=true", server.Address)

	client, cleanup := startTestSpannerLibServer(t)
	defer cleanup()

	pool, err := client.CreatePool(ctx, &pb.CreatePoolRequest{ConnectionString: dsn})
	if err != nil {
		t.Fatalf("failed to create pool: %v", err)
	}
	connection, err := client.CreateConnection(ctx, &pb.CreateConnectionRequest{Pool: pool})
	if err != nil {
		t.Fatalf("failed to create connection: %v", err)
	}
	stream, err := client.ExecuteStreaming(ctx, &pb.ExecuteRequest{
		Connection:        connection,
		ExecuteSqlRequest: &sppb.ExecuteSqlRequest{Sql: testutil.SelectFooFromBar},
	})
	if err != nil {
		t.Fatalf("failed to execute: %v", err)
	}
	numRows := 0
	for {
		row, err := stream.Recv()
		if err != nil {
			t.Fatalf("failed to receive row: %v", err)
		}
		if len(row.Data) == 0 {
			break
		}
		if g, w := len(row.Data), 1; g != w {
			t.Fatalf("num rows mismatch\n Got: %v\nWant: %v", g, w)
		}
		if g, w := len(row.Data[0].Values), 1; g != w {
			t.Fatalf("num values mismatch\n Got: %v\nWant: %v", g, w)
		}
		numRows++
		if g, w := row.Data[0].Values[0].GetStringValue(), fmt.Sprintf("%d", numRows); g != w {
			t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
		}
	}
	if g, w := numRows, 2; g != w {
		t.Fatalf("num rows mismatch\n Got: %v\nWant: %v", g, w)
	}

	if _, err := client.ClosePool(ctx, pool); err != nil {
		t.Fatalf("failed to close pool: %v", err)
	}
}

func TestExecuteStreamingBatchSize(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	server, teardown := setupMockSpannerServer(t)
	defer teardown()
	dsn := fmt.Sprintf("%s/projects/p/instances/i/databases/d?useplaintext=true", server.Address)

	// Set up a query with 10 rows
	values := []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
	resultSet := testutil.CreateSingleColumnInt64ResultSet(values, "ID")
	result := &testutil.StatementResult{Type: testutil.StatementResultResultSet, ResultSet: resultSet}
	const query = "SELECT id FROM test_table"
	_ = server.TestSpanner.PutStatementResult(query, result)

	client, cleanup := startTestSpannerLibServer(t)
	defer cleanup()

	pool, err := client.CreatePool(ctx, &pb.CreatePoolRequest{ConnectionString: dsn})
	if err != nil {
		t.Fatalf("failed to create pool: %v", err)
	}
	defer client.ClosePool(ctx, pool)

	connection, err := client.CreateConnection(ctx, &pb.CreateConnectionRequest{Pool: pool})
	if err != nil {
		t.Fatalf("failed to create connection: %v", err)
	}
	defer client.CloseConnection(ctx, connection)

	// Execute streaming with batch size = 4
	const batchSize = int64(4)
	stream, err := client.ExecuteStreaming(ctx, &pb.ExecuteRequest{
		Connection: connection,
		ExecuteSqlRequest: &sppb.ExecuteSqlRequest{
			Sql: query,
		},
		FetchOptions: &pb.FetchOptions{
			NumRows: batchSize,
		},
	})
	if err != nil {
		t.Fatalf("failed to execute streaming: %v", err)
	}

	var fetchedValues []int64
	for {
		resp, err := stream.Recv()
		if err != nil {
			t.Fatalf("failed to receive response from stream: %v", err)
		}
		if len(resp.Data) == 0 {
			break
		}

		// Assert that the returned batch size is less than or equal to batchSize
		if g, w := int64(len(resp.Data)), batchSize; g > w {
			t.Fatalf("batch size exceeded: got %d, max %d", g, w)
		}

		for _, row := range resp.Data {
			if len(row.Values) != 1 {
				t.Fatalf("row should have exactly 1 column, got %d", len(row.Values))
			}
			var id int64
			strVal := row.Values[0].GetStringValue()
			if _, err := fmt.Sscanf(strVal, "%d", &id); err != nil {
				t.Fatalf("failed to parse value %q: %v", strVal, err)
			}
			fetchedValues = append(fetchedValues, id)
		}
	}

	if g, w := fetchedValues, values; !reflect.DeepEqual(g, w) {
		t.Fatalf("fetched values mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestExecuteStreamingMultiQuery(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	server, teardown := setupMockSpannerServer(t)
	defer teardown()
	dsn := fmt.Sprintf("%s/projects/p/instances/i/databases/d?useplaintext=true", server.Address)

	client, cleanup := startTestSpannerLibServer(t)
	defer cleanup()

	query1 := "select c from table1"
	_ = server.TestSpanner.PutStatementResult(query1, &testutil.StatementResult{
		Type:      testutil.StatementResultResultSet,
		ResultSet: testutil.CreateSingleColumnInt64ResultSet([]int64{1, 2}, "c"),
	})
	query2 := "select c1, c2 from table2"
	_ = server.TestSpanner.PutStatementResult(query2, &testutil.StatementResult{
		Type:      testutil.StatementResultResultSet,
		ResultSet: testutil.CreateTwoColumnResultSet([][2]int64{{10, 10}, {11, 11}, {12, 12}}, [2]string{"c1", "c2"}),
	})
	query3 := "select c from table3"
	_ = server.TestSpanner.PutStatementResult(query3, &testutil.StatementResult{
		Type:      testutil.StatementResultResultSet,
		ResultSet: testutil.CreateSingleColumnInt64ResultSet([]int64{3, 4, 5, 6}, "c"),
	})

	pool, err := client.CreatePool(ctx, &pb.CreatePoolRequest{ConnectionString: dsn})
	if err != nil {
		t.Fatalf("failed to create pool: %v", err)
	}
	connection, err := client.CreateConnection(ctx, &pb.CreateConnectionRequest{Pool: pool})
	if err != nil {
		t.Fatalf("failed to create connection: %v", err)
	}
	stream, err := client.ExecuteStreaming(ctx, &pb.ExecuteRequest{
		Connection:        connection,
		ExecuteSqlRequest: &sppb.ExecuteSqlRequest{Sql: fmt.Sprintf("%s;%s;%s", query1, query2, query3)},
	})
	if err != nil {
		t.Fatalf("failed to execute: %v", err)
	}

	consume := func() ([][]string, bool, error) {
		result := make([][]string, 0)
		hasMore := false
		for {
			chunk, err := stream.Recv()
			if err != nil {
				return nil, false, err
			}
			if len(chunk.Data) == 0 {
				hasMore = chunk.HasMoreResults
				break
			}
			for _, row := range chunk.Data {
				rowValues := make([]string, len(row.Values))
				for i := range rowValues {
					rowValues[i] = row.Values[i].GetStringValue()
				}
				result = append(result, rowValues)
			}
		}
		return result, hasMore, nil
	}
	result1, hasMore, err := consume()
	if err != nil {
		t.Fatalf("failed to consume result 1: %v", err)
	}
	if !hasMore {
		t.Fatalf("missing result 2")
	}
	result2, hasMore, err := consume()
	if err != nil {
		t.Fatalf("failed to consume result 2: %v", err)
	}
	if !hasMore {
		t.Fatalf("missing result 3")
	}
	result3, hasMore, err := consume()
	if err != nil {
		t.Fatalf("failed to consume result 3: %v", err)
	}
	if hasMore {
		t.Fatalf("found unexpected results after result 3")
	}
	if g, w := result1, [][]string{{"1"}, {"2"}}; !reflect.DeepEqual(g, w) {
		t.Fatalf("result1 mismatch\n Got: %v\nWant: %v", g, w)
	}
	if g, w := result2, [][]string{{"10", "10"}, {"11", "11"}, {"12", "12"}}; !reflect.DeepEqual(g, w) {
		t.Fatalf("result2 mismatch\n Got: %v\nWant: %v", g, w)
	}
	if g, w := result3, [][]string{{"3"}, {"4"}, {"5"}, {"6"}}; !reflect.DeepEqual(g, w) {
		t.Fatalf("result3 mismatch\n Got: %v\nWant: %v", g, w)
	}

	if _, err := client.ClosePool(ctx, pool); err != nil {
		t.Fatalf("failed to close pool: %v", err)
	}
}

func TestExecuteStreamingMultiStatement(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	server, teardown := setupMockSpannerServer(t)
	defer teardown()
	dsn := fmt.Sprintf("%s/projects/p/instances/i/databases/d?useplaintext=true", server.Address)

	// Add a generic successful DDL response to the mock server.
	var expectedResponse = &emptypb.Empty{}
	anyMsg, _ := anypb.New(expectedResponse)
	server.TestDatabaseAdmin.SetResps([]proto.Message{
		&longrunningpb.Operation{
			Done:   true,
			Result: &longrunningpb.Operation_Response{Response: anyMsg},
			Name:   "test-operation",
		},
	})
	invalidQuery := "select * from unknown_table"
	_ = server.TestSpanner.PutStatementResult(invalidQuery, &testutil.StatementResult{
		Type: testutil.StatementResultError,
		Err:  status.Error(codes.NotFound, "Table not found"),
	})

	client, cleanup := startTestSpannerLibServer(t)
	defer cleanup()

	pool, err := client.CreatePool(ctx, &pb.CreatePoolRequest{ConnectionString: dsn})
	if err != nil {
		t.Fatalf("failed to create pool: %v", err)
	}
	connection, err := client.CreateConnection(ctx, &pb.CreateConnectionRequest{Pool: pool})
	if err != nil {
		t.Fatalf("failed to create connection: %v", err)
	}

	type expectedResults struct {
		numRows  int
		affected int64
		err      codes.Code
	}
	type test struct {
		name               string
		sql                string
		numExecuteRequests int
		numBachDmlRequests int
		expectedResults    []expectedResults
	}

	for _, tt := range []test{
		{
			name:               "two queries",
			sql:                fmt.Sprintf("%s;%s", testutil.SelectFooFromBar, testutil.SelectFooFromBar),
			numExecuteRequests: 2,
			expectedResults: []expectedResults{
				{numRows: 2},
				{numRows: 2},
			},
		},
		{
			name:               "three queries",
			sql:                fmt.Sprintf("%s;%s;%s", testutil.SelectFooFromBar, testutil.SelectFooFromBar, testutil.SelectFooFromBar),
			numExecuteRequests: 3,
			expectedResults: []expectedResults{
				{numRows: 2},
				{numRows: 2},
				{numRows: 2},
			},
		},
		{
			name:               "two DML statements",
			sql:                fmt.Sprintf("%s;%s", testutil.UpdateBarSetFoo, testutil.UpdateBarSetFoo),
			numBachDmlRequests: 1,
			expectedResults: []expectedResults{
				{affected: testutil.UpdateBarSetFooRowCount},
				{affected: testutil.UpdateBarSetFooRowCount},
			},
		},
		{
			name:            "two DDL statements",
			sql:             "create table my_table (id int64 primary key, value varchar(max)); create index my_index on my_table (value);",
			expectedResults: []expectedResults{{}, {}},
		},
		{
			name:               "query then DML",
			sql:                fmt.Sprintf("%s;%s", testutil.SelectFooFromBar, testutil.UpdateBarSetFoo),
			numExecuteRequests: 2,
			expectedResults: []expectedResults{
				{numRows: 2},
				{affected: testutil.UpdateBarSetFooRowCount},
			},
		},
		{
			name:               "DML then query",
			sql:                fmt.Sprintf("%s;%s", testutil.UpdateBarSetFoo, testutil.SelectFooFromBar),
			numExecuteRequests: 2,
			expectedResults: []expectedResults{
				{affected: testutil.UpdateBarSetFooRowCount},
				{numRows: 2},
			},
		},
		{
			name:               "query then DDL",
			sql:                fmt.Sprintf("%s;%s", testutil.SelectFooFromBar, "create table my_table (id int64 primary key, value varchar(max));"),
			numExecuteRequests: 1,
			expectedResults: []expectedResults{
				{numRows: 2},
				{},
			},
		},
		{
			name:               "DDL then query",
			sql:                fmt.Sprintf("%s;%s", "create table my_table (id int64 primary key)", testutil.SelectFooFromBar),
			numExecuteRequests: 1,
			expectedResults: []expectedResults{
				{},
				{numRows: 2},
			},
		},
		{
			name:               "DML then DDL",
			sql:                fmt.Sprintf("%s;%s", testutil.UpdateBarSetFoo, "create table my_table (id int64 primary key, value varchar(max));"),
			numExecuteRequests: 1,
			expectedResults: []expectedResults{
				{affected: testutil.UpdateBarSetFooRowCount},
				{},
			},
		},
		{
			name:               "DDL then DML",
			sql:                fmt.Sprintf("%s;%s", "create table my_table (id int64 primary key)", testutil.UpdateBarSetFoo),
			numExecuteRequests: 1,
			expectedResults: []expectedResults{
				{},
				{affected: testutil.UpdateBarSetFooRowCount},
			},
		},
		{
			name:               "query then error",
			sql:                fmt.Sprintf("%s;%s", testutil.SelectFooFromBar, invalidQuery),
			numExecuteRequests: 2,
			expectedResults: []expectedResults{
				{numRows: 2},
				{err: codes.NotFound},
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			stream, err := client.ExecuteStreaming(ctx, &pb.ExecuteRequest{
				Connection:        connection,
				ExecuteSqlRequest: &sppb.ExecuteSqlRequest{Sql: tt.sql},
			})
			if err != nil {
				t.Fatalf("failed to execute: %v", err)
			}
			numResultSets := 1
			numRows := 0
			for {
				row, err := stream.Recv()
				if tt.expectedResults[numResultSets-1].err != codes.OK {
					if g, w := status.Code(err), tt.expectedResults[numResultSets-1].err; g != w {
						t.Fatalf("err code mismatch\n Got: %v\n Want: %v", g, w)
					}
					break
				} else {
					if err != nil {
						t.Fatalf("failed to receive row: %v", err)
					}
				}
				if len(row.Data) == 0 {
					if g, w := numRows, tt.expectedResults[numResultSets-1].numRows; g != w {
						t.Fatalf("row count mismatch\n Got: %d\nWant: %d", g, w)
					}
					if row.Stats == nil {
						t.Fatal("missing stats in end-of-result-set marker")
					}
					if g, w := row.Stats.GetRowCountExact(), tt.expectedResults[numResultSets-1].affected; g != w {
						t.Fatalf("update count mismatch\n Got: %d\nWant: %d", g, w)
					}
					if row.HasMoreResults {
						numRows = 0
						numResultSets++
						continue
					}
					break
				}
				if g, w := len(row.Data), 1; g != w {
					t.Fatalf("num rows mismatch\n Got: %v\nWant: %v", g, w)
				}
				if g, w := len(row.Data[0].Values), 1; g != w {
					t.Fatalf("num values mismatch\n Got: %v\nWant: %v", g, w)
				}
				numRows++
				if g, w := row.Data[0].Values[0].GetStringValue(), fmt.Sprintf("%d", numRows); g != w {
					t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
				}
			}
			if g, w := numResultSets, len(tt.expectedResults); g != w {
				t.Fatalf("num result sets mismatch\n Got: %v\nWant: %v", g, w)
			}
			requests := server.TestSpanner.DrainRequestsFromServer()
			executeRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&sppb.ExecuteSqlRequest{}))
			batchDmlRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&sppb.ExecuteBatchDmlRequest{}))
			if g, w := len(executeRequests), tt.numExecuteRequests; g != w {
				t.Fatalf("num ExecuteSql requests mismatch\n Got: %d\nWant: %d", g, w)
			}
			if g, w := len(batchDmlRequests), tt.numBachDmlRequests; g != w {
				t.Fatalf("num BatchDml requests mismatch\n Got: %d\nWant: %d", g, w)
			}
		})
	}

	if _, err := client.ClosePool(ctx, pool); err != nil {
		t.Fatalf("failed to close pool: %v", err)
	}
}

func TestLargeMessage(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	server, teardown := setupMockSpannerServer(t)
	defer teardown()
	dsn := fmt.Sprintf("%s/projects/p/instances/i/databases/d?useplaintext=true", server.Address)

	client, cleanup := startTestSpannerLibServer(t)
	defer cleanup()

	pool, err := client.CreatePool(ctx, &pb.CreatePoolRequest{ConnectionString: dsn})
	if err != nil {
		t.Fatalf("failed to create pool: %v", err)
	}
	connection, err := client.CreateConnection(ctx, &pb.CreateConnectionRequest{Pool: pool})
	if err != nil {
		t.Fatalf("failed to create connection: %v", err)
	}

	query := "insert into foo (value) values (@value)"
	b := make([]byte, 10_000_000)
	n, err := cryptorand.Read(b)
	if err != nil {
		t.Fatalf("failed to read value: %v", err)
	}
	if g, w := n, len(b); g != w {
		t.Fatalf("length mismatch\n Got: %v\nWant: %v", g, w)
	}
	value := base64.StdEncoding.EncodeToString(b)
	_ = server.TestSpanner.PutStatementResult(query, &testutil.StatementResult{
		Type:        testutil.StatementResultUpdateCount,
		UpdateCount: 1,
	})
	stream, err := client.ExecuteStreaming(ctx, &pb.ExecuteRequest{
		Connection: connection,
		ExecuteSqlRequest: &sppb.ExecuteSqlRequest{
			Sql: query,
			Params: &structpb.Struct{
				Fields: map[string]*structpb.Value{
					"value": {Kind: &structpb.Value_StringValue{StringValue: value}},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("failed to execute: %v", err)
	}
	numRows := 0
	for {
		row, err := stream.Recv()
		if err != nil {
			t.Fatalf("failed to receive row: %v", err)
		}
		if len(row.Data) == 0 {
			break
		}
		numRows++
	}
	if g, w := numRows, 0; g != w {
		t.Fatalf("num rows mismatch\n Got: %v\nWant: %v", g, w)
	}

	if _, err := client.ClosePool(ctx, pool); err != nil {
		t.Fatalf("failed to close pool: %v", err)
	}
}

func TestExecuteStreamingWithTimeout(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	server, teardown := setupMockSpannerServer(t)
	defer teardown()
	dsn := fmt.Sprintf("%s/projects/p/instances/i/databases/d?useplaintext=true", server.Address)

	client, cleanup := startTestSpannerLibServer(t)
	defer cleanup()

	pool, err := client.CreatePool(ctx, &pb.CreatePoolRequest{ConnectionString: dsn})
	if err != nil {
		t.Fatalf("failed to create pool: %v", err)
	}
	connection, err := client.CreateConnection(ctx, &pb.CreateConnectionRequest{Pool: pool})
	if err != nil {
		t.Fatalf("failed to create connection: %v", err)
	}

	server.TestSpanner.PutExecutionTime(testutil.MethodExecuteStreamingSql, testutil.SimulatedExecutionTime{MinimumExecutionTime: 2 * time.Millisecond})
	withTimeout, cancel := context.WithTimeout(ctx, time.Millisecond)
	defer cancel()
	stream, err := client.ExecuteStreaming(withTimeout, &pb.ExecuteRequest{
		Connection:        connection,
		ExecuteSqlRequest: &sppb.ExecuteSqlRequest{Sql: testutil.SelectFooFromBar},
	})
	// The timeout can happen here or while waiting for the first response.
	if err != nil {
		if g, w := spanner.ErrCode(err), codes.DeadlineExceeded; g != w {
			t.Fatalf("error code mismatch\n Got: %v\nWant: %v", g, w)
		}
	} else {
		_, err = stream.Recv()
		if g, w := spanner.ErrCode(err), codes.DeadlineExceeded; g != w {
			t.Fatalf("error code mismatch\n Got: %v\nWant: %v", g, w)
		}
	}

	if _, err := client.ClosePool(ctx, pool); err != nil {
		t.Fatalf("failed to close pool: %v", err)
	}
}

func TestExecuteStreamingClientSideStatement(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	server, teardown := setupMockSpannerServer(t)
	defer teardown()
	dsn := fmt.Sprintf("%s/projects/p/instances/i/databases/d?useplaintext=true", server.Address)

	client, cleanup := startTestSpannerLibServer(t)
	defer cleanup()

	pool, err := client.CreatePool(ctx, &pb.CreatePoolRequest{ConnectionString: dsn})
	if err != nil {
		t.Fatalf("failed to create pool: %v", err)
	}
	connection, err := client.CreateConnection(ctx, &pb.CreateConnectionRequest{Pool: pool})
	if err != nil {
		t.Fatalf("failed to create connection: %v", err)
	}
	stream, err := client.ExecuteStreaming(ctx, &pb.ExecuteRequest{
		Connection:        connection,
		ExecuteSqlRequest: &sppb.ExecuteSqlRequest{Sql: "begin"},
	})
	if err != nil {
		t.Fatalf("failed to execute: %v", err)
	}
	for {
		row, err := stream.Recv()
		if err != nil {
			t.Fatalf("failed to receive row: %v", err)
		}
		if len(row.Data) == 0 {
			break
		}
	}
	stream, err = client.ExecuteStreaming(context.Background(), &pb.ExecuteRequest{
		Connection:        connection,
		ExecuteSqlRequest: &sppb.ExecuteSqlRequest{Sql: "commit"},
	})
	if err != nil {
		t.Fatalf("failed to execute: %v", err)
	}
	for {
		row, err := stream.Recv()
		if err != nil {
			t.Fatalf("failed to receive row: %v", err)
		}
		if len(row.Data) == 0 {
			break
		}
	}

	if _, err := client.ClosePool(ctx, pool); err != nil {
		t.Fatalf("failed to close pool: %v", err)
	}
}

func TestExecuteStreamingCustomSql(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	server, teardown := setupMockSpannerServer(t)
	defer teardown()
	dsn := fmt.Sprintf("%s/projects/p/instances/i/databases/d?useplaintext=true", server.Address)

	client, cleanup := startTestSpannerLibServer(t)
	defer cleanup()

	pool, err := client.CreatePool(ctx, &pb.CreatePoolRequest{ConnectionString: dsn})
	if err != nil {
		t.Fatalf("failed to create pool: %v", err)
	}
	connection, err := client.CreateConnection(ctx, &pb.CreateConnectionRequest{Pool: pool})
	if err != nil {
		t.Fatalf("failed to create connection: %v", err)
	}

	stream, err := client.ExecuteStreaming(ctx, &pb.ExecuteRequest{
		Connection:        connection,
		ExecuteSqlRequest: &sppb.ExecuteSqlRequest{Sql: "begin"},
	})
	if err != nil {
		t.Fatalf("failed to execute: %v", err)
	}
	row, err := stream.Recv()
	if err != nil {
		t.Fatalf("failed to receive row: %v", err)
	}
	if g, w := len(row.Data), 0; g != w {
		t.Fatalf("row data length mismatch\n Got: %v\nWant: %v", g, w)
	}
	if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("expected io.EOF, got: %v", err)
	}

	stream, err = client.ExecuteStreaming(ctx, &pb.ExecuteRequest{
		Connection:        connection,
		ExecuteSqlRequest: &sppb.ExecuteSqlRequest{Sql: testutil.SelectFooFromBar},
	})
	if err != nil {
		t.Fatalf("failed to execute: %v", err)
	}
	numRows := 0
	for {
		row, err := stream.Recv()
		if err != nil {
			t.Fatalf("failed to receive row: %v", err)
		}
		if len(row.Data) == 0 {
			break
		}
		if g, w := len(row.Data), 1; g != w {
			t.Fatalf("num rows mismatch\n Got: %v\nWant: %v", g, w)
		}
		if g, w := len(row.Data[0].Values), 1; g != w {
			t.Fatalf("num values mismatch\n Got: %v\nWant: %v", g, w)
		}
		numRows++
	}
	if g, w := numRows, 2; g != w {
		t.Fatalf("num rows mismatch\n Got: %v\nWant: %v", g, w)
	}

	stream, err = client.ExecuteStreaming(ctx, &pb.ExecuteRequest{
		Connection:        connection,
		ExecuteSqlRequest: &sppb.ExecuteSqlRequest{Sql: "commit"},
	})
	if err != nil {
		t.Fatalf("failed to execute: %v", err)
	}
	row, err = stream.Recv()
	if err != nil {
		t.Fatalf("failed to receive row: %v", err)
	}
	if g, w := len(row.Data), 0; g != w {
		t.Fatalf("row data length mismatch\n Got: %v\nWant: %v", g, w)
	}
	if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("expected io.EOF, got: %v", err)
	}

	if _, err := client.ClosePool(ctx, pool); err != nil {
		t.Fatalf("failed to close pool: %v", err)
	}
}

func TestExecuteBatch(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	server, teardown := setupMockSpannerServer(t)
	defer teardown()
	dsn := fmt.Sprintf("%s/projects/p/instances/i/databases/d?useplaintext=true", server.Address)

	client, cleanup := startTestSpannerLibServer(t)
	defer cleanup()

	pool, err := client.CreatePool(ctx, &pb.CreatePoolRequest{ConnectionString: dsn})
	if err != nil {
		t.Fatalf("failed to create pool: %v", err)
	}
	connection, err := client.CreateConnection(ctx, &pb.CreateConnectionRequest{Pool: pool})
	if err != nil {
		t.Fatalf("failed to create connection: %v", err)
	}

	resp, err := client.ExecuteBatch(ctx, &pb.ExecuteBatchRequest{
		Connection: connection,
		ExecuteBatchDmlRequest: &sppb.ExecuteBatchDmlRequest{
			Statements: []*sppb.ExecuteBatchDmlRequest_Statement{
				{Sql: testutil.UpdateBarSetFoo},
				{Sql: testutil.UpdateBarSetFoo},
			},
		},
	})
	if err != nil {
		t.Fatalf("failed to execute batch: %v", err)
	}
	if g, w := len(resp.ResultSets), 2; g != w {
		t.Fatalf("num results mismatch\n Got: %v\nWant: %v", g, w)
	}

	if _, err := client.ClosePool(ctx, pool); err != nil {
		t.Fatalf("failed to close pool: %v", err)
	}
}

func TestExecuteBatchBidi(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	server, teardown := setupMockSpannerServer(t)
	defer teardown()
	dsn := fmt.Sprintf("%s/projects/p/instances/i/databases/d?useplaintext=true", server.Address)

	client, cleanup := startTestSpannerLibServer(t)
	defer cleanup()

	pool, err := client.CreatePool(ctx, &pb.CreatePoolRequest{ConnectionString: dsn})
	if err != nil {
		t.Fatalf("failed to create pool: %v", err)
	}
	connection, err := client.CreateConnection(ctx, &pb.CreateConnectionRequest{Pool: pool})
	if err != nil {
		t.Fatalf("failed to create connection: %v", err)
	}
	stream, err := client.ConnectionStream(ctx)
	if err != nil {
		t.Fatalf("failed to start stream: %v", err)
	}
	if err := stream.Send(&pb.ConnectionStreamRequest{
		Request: &pb.ConnectionStreamRequest_ExecuteBatchRequest{
			ExecuteBatchRequest: &pb.ExecuteBatchRequest{
				Connection: connection,
				ExecuteBatchDmlRequest: &sppb.ExecuteBatchDmlRequest{
					Statements: []*sppb.ExecuteBatchDmlRequest_Statement{
						{Sql: testutil.UpdateBarSetFoo},
						{Sql: testutil.UpdateBarSetFoo},
					},
				},
			},
		},
	}); err != nil {
		t.Fatalf("failed to send ExecuteBatch request: %v", err)
	}
	resp, err := stream.Recv()
	if err != nil {
		t.Fatalf("failed to execute batch: %v", err)
	}
	if g, w := len(resp.GetExecuteBatchResponse().ResultSets), 2; g != w {
		t.Fatalf("num results mismatch\n Got: %v\nWant: %v", g, w)
	}

	if err := stream.CloseSend(); err != nil {
		t.Fatalf("failed to close send: %v", err)
	}
	if _, err := client.ClosePool(ctx, pool); err != nil {
		t.Fatalf("failed to close pool: %v", err)
	}
}

func TestExecuteBatchDmlScriptBidi(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	server, teardown := setupMockSpannerServer(t)
	defer teardown()
	dsn := fmt.Sprintf("%s/projects/p/instances/i/databases/d?useplaintext=true", server.Address)

	client, cleanup := startTestSpannerLibServer(t)
	defer cleanup()

	pool, err := client.CreatePool(ctx, &pb.CreatePoolRequest{ConnectionString: dsn})
	if err != nil {
		t.Fatalf("failed to create pool: %v", err)
	}
	connection, err := client.CreateConnection(ctx, &pb.CreateConnectionRequest{Pool: pool})
	if err != nil {
		t.Fatalf("failed to create connection: %v", err)
	}
	stream, err := client.ConnectionStream(ctx)
	if err != nil {
		t.Fatalf("failed to start stream: %v", err)
	}

	if err := stream.Send(&pb.ConnectionStreamRequest{
		Request: &pb.ConnectionStreamRequest_ExecuteRequest{
			ExecuteRequest: &pb.ExecuteRequest{
				Connection: connection,
				ExecuteSqlRequest: &sppb.ExecuteSqlRequest{
					Sql: "START BATCH DML",
				},
			},
		},
	}); err != nil {
		t.Fatalf("failed to send START BATCH DML request: %v", err)
	}
	_, err = stream.Recv()
	if err != nil {
		t.Fatalf("failed to start batch: %v", err)
	}
	for range 2 {
		if err := stream.Send(&pb.ConnectionStreamRequest{
			Request: &pb.ConnectionStreamRequest_ExecuteRequest{
				ExecuteRequest: &pb.ExecuteRequest{
					Connection: connection,
					ExecuteSqlRequest: &sppb.ExecuteSqlRequest{
						Sql: testutil.UpdateBarSetFoo,
					},
				},
			},
		}); err != nil {
			t.Fatalf("failed to send DML request: %v", err)
		}
		_, err := stream.Recv()
		if err != nil {
			t.Fatalf("failed to execute dml: %v", err)
		}
	}
	if err := stream.Send(&pb.ConnectionStreamRequest{
		Request: &pb.ConnectionStreamRequest_ExecuteRequest{
			ExecuteRequest: &pb.ExecuteRequest{
				Connection: connection,
				ExecuteSqlRequest: &sppb.ExecuteSqlRequest{
					Sql: "RUN BATCH",
				},
			},
		},
	}); err != nil {
		t.Fatalf("failed to send RUN BATCH request: %v", err)
	}
	_, err = stream.Recv()
	if err != nil {
		t.Fatalf("failed to execute batch: %v", err)
	}

	if err := stream.CloseSend(); err != nil {
		t.Fatalf("failed to close send: %v", err)
	}
	if _, err := client.ClosePool(ctx, pool); err != nil {
		t.Fatalf("failed to close pool: %v", err)
	}

	requests := server.TestSpanner.DrainRequestsFromServer()
	executeRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&sppb.ExecuteSqlRequest{}))
	if g, w := len(executeRequests), 0; g != w {
		t.Fatalf("num execute requests mismatch\n Got: %v\nWant: %v", g, w)
	}
}

func TestTransaction(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	server, teardown := setupMockSpannerServer(t)
	defer teardown()
	dsn := fmt.Sprintf("%s/projects/p/instances/i/databases/d?useplaintext=true", server.Address)

	client, cleanup := startTestSpannerLibServer(t)
	defer cleanup()

	pool, err := client.CreatePool(ctx, &pb.CreatePoolRequest{ConnectionString: dsn})
	if err != nil {
		t.Fatalf("failed to create pool: %v", err)
	}
	connection, err := client.CreateConnection(ctx, &pb.CreateConnectionRequest{Pool: pool})
	if err != nil {
		t.Fatalf("failed to create connection: %v", err)
	}
	if _, err := client.Execute(ctx, &pb.ExecuteRequest{
		Connection:        connection,
		ExecuteSqlRequest: &sppb.ExecuteSqlRequest{Sql: "set transaction_tag='test_tag'"},
	}); err != nil {
		t.Fatalf("failed to set transaction_tag: %v", err)
	}

	for i := 0; i < 2; i++ {
		if _, err := client.BeginTransaction(ctx, &pb.BeginTransactionRequest{
			Connection:         connection,
			TransactionOptions: &sppb.TransactionOptions{},
		}); err != nil {
			t.Fatalf("failed to begin transaction: %v", err)
		}
		rows, err := client.Execute(ctx, &pb.ExecuteRequest{
			Connection:        connection,
			ExecuteSqlRequest: &sppb.ExecuteSqlRequest{Sql: testutil.UpdateBarSetFoo},
		})
		if err != nil {
			t.Fatalf("failed to execute: %v", err)
		}
		row, err := client.Next(ctx, &pb.NextRequest{Rows: rows, FetchOptions: &pb.FetchOptions{NumRows: 1}})
		if err != nil {
			t.Fatalf("failed to fetch next row: %v", err)
		}
		if row.Values != nil {
			t.Fatalf("row values should be nil: %v", row.Values)
		}
		stats, err := client.ResultSetStats(ctx, rows)
		if err != nil {
			t.Fatalf("failed to get stats: %v", err)
		}
		if g, w := stats.GetRowCountExact(), int64(testutil.UpdateBarSetFooRowCount); g != w {
			t.Fatalf("row count mismatch\n Got: %v\nWant: %v", g, w)
		}
		if _, err := client.CloseRows(ctx, rows); err != nil {
			t.Fatalf("failed to close rows: %v", err)
		}
		if _, err := client.Commit(ctx, connection); err != nil {
			t.Fatalf("failed to commit: %v", err)
		}

		requests := server.TestSpanner.DrainRequestsFromServer()
		executeRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&sppb.ExecuteSqlRequest{}))
		if g, w := len(executeRequests), 1; g != w {
			t.Fatalf("num execute requests mismatch\n Got: %v\nWant: %v", g, w)
		}
		request := executeRequests[0].(*sppb.ExecuteSqlRequest)
		expectedTag := "test_tag"
		if i == 1 {
			expectedTag = ""
		}
		if g, w := request.RequestOptions.TransactionTag, expectedTag; g != w {
			t.Fatalf("transaction tag mismatch\n Got: %v\nWant: %v", g, w)
		}
	}

	if _, err := client.ClosePool(ctx, pool); err != nil {
		t.Fatalf("failed to close pool: %v", err)
	}
}

func TestTransactionBidi(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	server, teardown := setupMockSpannerServer(t)
	defer teardown()
	dsn := fmt.Sprintf("%s/projects/p/instances/i/databases/d?useplaintext=true", server.Address)

	client, cleanup := startTestSpannerLibServer(t)
	defer cleanup()

	pool, err := client.CreatePool(ctx, &pb.CreatePoolRequest{ConnectionString: dsn})
	if err != nil {
		t.Fatalf("failed to create pool: %v", err)
	}
	connection, err := client.CreateConnection(ctx, &pb.CreateConnectionRequest{Pool: pool})
	if err != nil {
		t.Fatalf("failed to create connection: %v", err)
	}
	stream, err := client.ConnectionStream(ctx)
	if err != nil {
		t.Fatalf("failed to open connection stream: %v", err)
	}
	if err := stream.Send(&pb.ConnectionStreamRequest{Request: &pb.ConnectionStreamRequest_ExecuteRequest{
		ExecuteRequest: &pb.ExecuteRequest{
			Connection:        connection,
			ExecuteSqlRequest: &sppb.ExecuteSqlRequest{Sql: "set transaction_tag='test_tag'"},
		},
	}}); err != nil {
		t.Fatalf("failed to set transaction_tag: %v", err)
	}
	if _, err := stream.Recv(); err != nil {
		t.Fatalf("failed to receive response: %v", err)
	}

	for i := 0; i < 2; i++ {
		if err := stream.Send(&pb.ConnectionStreamRequest{
			Request: &pb.ConnectionStreamRequest_BeginTransactionRequest{
				BeginTransactionRequest: &pb.BeginTransactionRequest{
					Connection:         connection,
					TransactionOptions: &sppb.TransactionOptions{},
				},
			},
		}); err != nil {
			t.Fatalf("failed to begin transaction: %v", err)
		}
		if _, err := stream.Recv(); err != nil {
			t.Fatalf("failed to receive response: %v", err)
		}
		if err := stream.Send(&pb.ConnectionStreamRequest{
			Request: &pb.ConnectionStreamRequest_ExecuteRequest{
				ExecuteRequest: &pb.ExecuteRequest{
					Connection:        connection,
					ExecuteSqlRequest: &sppb.ExecuteSqlRequest{Sql: testutil.UpdateBarSetFoo},
				},
			},
		}); err != nil {
			t.Fatalf("failed to execute: %v", err)
		}
		response, err := stream.Recv()
		if err != nil {
			t.Fatalf("failed to execute: %v", err)
		}
		resultSet := response.GetExecuteResponse().ResultSets[0]
		if resultSet.Rows != nil {
			t.Fatalf("row values should be nil: %v", resultSet.Rows)
		}
		stats := response.GetExecuteResponse().ResultSets[0].Stats
		if g, w := stats.GetRowCountExact(), int64(testutil.UpdateBarSetFooRowCount); g != w {
			t.Fatalf("row count mismatch\n Got: %v\nWant: %v", g, w)
		}
		if err := stream.Send(&pb.ConnectionStreamRequest{
			Request: &pb.ConnectionStreamRequest_CommitRequest{
				CommitRequest: connection,
			},
		}); err != nil {
			t.Fatalf("failed to commit: %v", err)
		}
		if _, err := stream.Recv(); err != nil {
			t.Fatalf("failed to receive response: %v", err)
		}

		requests := server.TestSpanner.DrainRequestsFromServer()
		executeRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&sppb.ExecuteSqlRequest{}))
		if g, w := len(executeRequests), 1; g != w {
			t.Fatalf("num execute requests mismatch\n Got: %v\nWant: %v", g, w)
		}
		request := executeRequests[0].(*sppb.ExecuteSqlRequest)
		expectedTag := "test_tag"
		if i == 1 {
			expectedTag = ""
		}
		if g, w := request.RequestOptions.TransactionTag, expectedTag; g != w {
			t.Fatalf("transaction tag mismatch\n Got: %v\nWant: %v", g, w)
		}
	}

	if _, err := client.ClosePool(ctx, pool); err != nil {
		t.Fatalf("failed to close pool: %v", err)
	}
}

func TestRollback(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	server, teardown := setupMockSpannerServer(t)
	defer teardown()
	dsn := fmt.Sprintf("%s/projects/p/instances/i/databases/d?useplaintext=true", server.Address)

	client, cleanup := startTestSpannerLibServer(t)
	defer cleanup()

	pool, err := client.CreatePool(ctx, &pb.CreatePoolRequest{ConnectionString: dsn})
	if err != nil {
		t.Fatalf("failed to create pool: %v", err)
	}
	connection, err := client.CreateConnection(ctx, &pb.CreateConnectionRequest{Pool: pool})
	if err != nil {
		t.Fatalf("failed to create connection: %v", err)
	}
	if _, err := client.BeginTransaction(ctx, &pb.BeginTransactionRequest{
		Connection:         connection,
		TransactionOptions: &sppb.TransactionOptions{},
	}); err != nil {
		t.Fatalf("failed to begin transaction: %v", err)
	}
	rows, err := client.Execute(ctx, &pb.ExecuteRequest{
		Connection:        connection,
		ExecuteSqlRequest: &sppb.ExecuteSqlRequest{Sql: testutil.UpdateBarSetFoo},
	})
	if err != nil {
		t.Fatalf("failed to execute: %v", err)
	}
	if _, err := client.CloseRows(ctx, rows); err != nil {
		t.Fatalf("failed to close rows: %v", err)
	}
	if _, err := client.Rollback(ctx, connection); err != nil {
		t.Fatalf("failed to rollback: %v", err)
	}

	if _, err := client.ClosePool(ctx, pool); err != nil {
		t.Fatalf("failed to close pool: %v", err)
	}
}

func TestWriteMutations(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	server, teardown := setupMockSpannerServer(t)
	defer teardown()
	dsn := fmt.Sprintf("%s/projects/p/instances/i/databases/d?useplaintext=true", server.Address)

	client, cleanup := startTestSpannerLibServer(t)
	defer cleanup()

	pool, err := client.CreatePool(ctx, &pb.CreatePoolRequest{ConnectionString: dsn})
	if err != nil {
		t.Fatalf("failed to create pool: %v", err)
	}
	connection, err := client.CreateConnection(ctx, &pb.CreateConnectionRequest{Pool: pool})
	if err != nil {
		t.Fatalf("failed to create connection: %v", err)
	}
	resp, err := client.WriteMutations(ctx, &pb.WriteMutationsRequest{
		Connection: connection,
		Mutations: &sppb.BatchWriteRequest_MutationGroup{
			Mutations: []*sppb.Mutation{
				{Operation: &sppb.Mutation_Update{
					Update: &sppb.Mutation_Write{
						Table:   "my_table",
						Columns: []string{"id", "value"},
						Values: []*structpb.ListValue{
							{Values: []*structpb.Value{
								{Kind: &structpb.Value_StringValue{StringValue: "1"}},
								{Kind: &structpb.Value_StringValue{StringValue: "One"}},
							}},
							{Values: []*structpb.Value{
								{Kind: &structpb.Value_StringValue{StringValue: "2"}},
								{Kind: &structpb.Value_StringValue{StringValue: "Two"}},
							}},
						},
					},
				}},
			},
		},
	})
	if err != nil {
		t.Fatalf("failed to write mutations: %v", err)
	}
	if resp == nil {
		t.Fatalf("response should not be nil")
	}
	if resp.CommitTimestamp == nil {
		t.Fatalf("commit timestamp should not be nil")
	}

	if _, err := client.ClosePool(ctx, pool); err != nil {
		t.Fatalf("failed to close pool: %v", err)
	}
}

func TestBidiStream(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	server, teardown := setupMockSpannerServer(t)
	defer teardown()
	dsn := fmt.Sprintf("%s/projects/p/instances/i/databases/d?useplaintext=true", server.Address)

	client, cleanup := startTestSpannerLibServer(t)
	defer cleanup()

	pool, err := client.CreatePool(ctx, &pb.CreatePoolRequest{ConnectionString: dsn})
	if err != nil {
		t.Fatalf("failed to create pool: %v", err)
	}
	connection, err := client.CreateConnection(ctx, &pb.CreateConnectionRequest{Pool: pool})
	if err != nil {
		t.Fatalf("failed to create connection: %v", err)
	}

	connStream, err := client.ConnectionStream(ctx)
	if err != nil {
		t.Fatalf("failed to open connection stream: %v", err)
	}
	for range 10 {
		if err := connStream.Send(&pb.ConnectionStreamRequest{Request: &pb.ConnectionStreamRequest_ExecuteRequest{ExecuteRequest: &pb.ExecuteRequest{
			Connection:        connection,
			ExecuteSqlRequest: &sppb.ExecuteSqlRequest{Sql: testutil.SelectFooFromBar},
		}}}); err != nil {
			t.Fatalf("failed to send execute request: %v", err)
		}
		numRows := 0
		response, err := connStream.Recv()
		if err != nil {
			t.Fatalf("failed to receive response: %v", err)
		}
		for _, resultSet := range response.GetExecuteResponse().ResultSets {
			for i, row := range resultSet.Rows {
				if g, w := len(row.Values), 1; g != w {
					t.Fatalf("num values mismatch\n Got: %v\nWant: %v", g, w)
				}
				if g, w := row.Values[0].GetStringValue(), fmt.Sprintf("%d", i+1); g != w {
					t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
				}
				numRows++
			}
		}
		if g, w := numRows, 2; g != w {
			t.Fatalf("num rows mismatch\n Got: %v\nWant: %v", g, w)
		}
	}
	if err := connStream.CloseSend(); err != nil {
		t.Fatalf("failed to close connection stream: %v", err)
	}

	if _, err := client.ClosePool(ctx, pool); err != nil {
		t.Fatalf("failed to close pool: %v", err)
	}
}

func TestBidiStreamMultiStatement(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	server, teardown := setupMockSpannerServer(t)
	defer teardown()
	dsn := fmt.Sprintf("%s/projects/p/instances/i/databases/d?useplaintext=true", server.Address)

	client, cleanup := startTestSpannerLibServer(t)
	defer cleanup()

	pool, err := client.CreatePool(ctx, &pb.CreatePoolRequest{ConnectionString: dsn})
	if err != nil {
		t.Fatalf("failed to create pool: %v", err)
	}
	connection, err := client.CreateConnection(ctx, &pb.CreateConnectionRequest{Pool: pool})
	if err != nil {
		t.Fatalf("failed to create connection: %v", err)
	}

	connStream, err := client.ConnectionStream(ctx)
	if err != nil {
		t.Fatalf("failed to open connection stream: %v", err)
	}
	if err := connStream.Send(&pb.ConnectionStreamRequest{Request: &pb.ConnectionStreamRequest_ExecuteRequest{ExecuteRequest: &pb.ExecuteRequest{
		Connection:        connection,
		ExecuteSqlRequest: &sppb.ExecuteSqlRequest{Sql: fmt.Sprintf("%s;%s", testutil.SelectFooFromBar, testutil.UpdateBarSetFoo)},
	}}}); err != nil {
		t.Fatalf("failed to send execute request: %v", err)
	}
	numRows := 0
	response, err := connStream.Recv()
	if err != nil {
		t.Fatalf("failed to receive response: %v", err)
	}
	if g, w := len(response.GetExecuteResponse().ResultSets), 2; g != w {
		t.Fatalf("num result sets mismatch\n Got: %v\nWant: %v", g, w)
	}

	// Get the query result.
	resultSet := response.GetExecuteResponse().ResultSets[0]
	for i, row := range resultSet.Rows {
		if g, w := len(row.Values), 1; g != w {
			t.Fatalf("num values mismatch\n Got: %v\nWant: %v", g, w)
		}
		if g, w := row.Values[0].GetStringValue(), fmt.Sprintf("%d", i+1); g != w {
			t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
		}
		numRows++
	}
	if g, w := numRows, 2; g != w {
		t.Fatalf("num rows mismatch\n Got: %v\nWant: %v", g, w)
	}
	// Get the DML result.
	dmlResult := response.GetExecuteResponse().ResultSets[1]
	if g, w := len(dmlResult.Rows), 0; g != w {
		t.Fatalf("num rows mismatch\n Got: %v\nWant: %v", g, w)
	}
	if g, w := dmlResult.Stats.GetRowCountExact(), int64(testutil.UpdateBarSetFooRowCount); g != w {
		t.Fatalf("update count mismatch\n Got: %v\nWant: %v", g, w)
	}
	if response.GetExecuteResponse().HasMoreResults {
		t.Fatal("expected no more results")
	}

	if err := connStream.CloseSend(); err != nil {
		t.Fatalf("failed to close connection stream: %v", err)
	}

	if _, err := client.ClosePool(ctx, pool); err != nil {
		t.Fatalf("failed to close pool: %v", err)
	}
}

func TestBidiStreamMultiStatementFirstFails(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	server, teardown := setupMockSpannerServer(t)
	defer teardown()
	dsn := fmt.Sprintf("%s/projects/p/instances/i/databases/d?useplaintext=true", server.Address)

	client, cleanup := startTestSpannerLibServer(t)
	defer cleanup()

	pool, err := client.CreatePool(ctx, &pb.CreatePoolRequest{ConnectionString: dsn})
	if err != nil {
		t.Fatalf("failed to create pool: %v", err)
	}
	connection, err := client.CreateConnection(ctx, &pb.CreateConnectionRequest{Pool: pool})
	if err != nil {
		t.Fatalf("failed to create connection: %v", err)
	}

	connStream, err := client.ConnectionStream(ctx)
	if err != nil {
		t.Fatalf("failed to open connection stream: %v", err)
	}
	if err := connStream.Send(&pb.ConnectionStreamRequest{Request: &pb.ConnectionStreamRequest_ExecuteRequest{ExecuteRequest: &pb.ExecuteRequest{
		Connection:        connection,
		ExecuteSqlRequest: &sppb.ExecuteSqlRequest{Sql: fmt.Sprintf("%s;%s", testutil.SelectFooFromBar, testutil.UpdateBarSetFoo)},
	}}}); err != nil {
		t.Fatalf("failed to send execute request: %v", err)
	}
	numRows := 0
	response, err := connStream.Recv()
	if err != nil {
		t.Fatalf("failed to receive response: %v", err)
	}
	if g, w := len(response.GetExecuteResponse().ResultSets), 2; g != w {
		t.Fatalf("num result sets mismatch\n Got: %v\nWant: %v", g, w)
	}

	// Get the query result.
	resultSet := response.GetExecuteResponse().ResultSets[0]
	for i, row := range resultSet.Rows {
		if g, w := len(row.Values), 1; g != w {
			t.Fatalf("num values mismatch\n Got: %v\nWant: %v", g, w)
		}
		if g, w := row.Values[0].GetStringValue(), fmt.Sprintf("%d", i+1); g != w {
			t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
		}
		numRows++
	}
	if g, w := numRows, 2; g != w {
		t.Fatalf("num rows mismatch\n Got: %v\nWant: %v", g, w)
	}
	// Get the DML result.
	dmlResult := response.GetExecuteResponse().ResultSets[1]
	if g, w := len(dmlResult.Rows), 0; g != w {
		t.Fatalf("num rows mismatch\n Got: %v\nWant: %v", g, w)
	}
	if g, w := dmlResult.Stats.GetRowCountExact(), int64(testutil.UpdateBarSetFooRowCount); g != w {
		t.Fatalf("update count mismatch\n Got: %v\nWant: %v", g, w)
	}
	if response.GetExecuteResponse().HasMoreResults {
		t.Fatal("expected no more results")
	}

	if err := connStream.CloseSend(); err != nil {
		t.Fatalf("failed to close connection stream: %v", err)
	}

	if _, err := client.ClosePool(ctx, pool); err != nil {
		t.Fatalf("failed to close pool: %v", err)
	}
}

func TestBidiStreamEmptyResults(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	server, teardown := setupMockSpannerServer(t)
	defer teardown()
	dsn := fmt.Sprintf("%s/projects/p/instances/i/databases/d?useplaintext=true", server.Address)

	query := "select * from my_table where 1=0"
	_ = server.TestSpanner.PutStatementResult(query, &testutil.StatementResult{
		Type: testutil.StatementResultResultSet,
		ResultSet: &sppb.ResultSet{
			Metadata: &sppb.ResultSetMetadata{
				RowType: &sppb.StructType{
					Fields: []*sppb.StructType_Field{{Name: "c", Type: &sppb.Type{Code: sppb.TypeCode_INT64}}},
				},
			},
			Rows: []*structpb.ListValue{},
		},
	})

	client, cleanup := startTestSpannerLibServer(t)
	defer cleanup()

	pool, err := client.CreatePool(ctx, &pb.CreatePoolRequest{ConnectionString: dsn})
	if err != nil {
		t.Fatalf("failed to create pool: %v", err)
	}
	connection, err := client.CreateConnection(ctx, &pb.CreateConnectionRequest{Pool: pool})
	if err != nil {
		t.Fatalf("failed to create connection: %v", err)
	}

	connStream, err := client.ConnectionStream(ctx)
	if err != nil {
		t.Fatalf("failed to open connection stream: %v", err)
	}
	if err := connStream.Send(&pb.ConnectionStreamRequest{Request: &pb.ConnectionStreamRequest_ExecuteRequest{ExecuteRequest: &pb.ExecuteRequest{
		Connection:        connection,
		ExecuteSqlRequest: &sppb.ExecuteSqlRequest{Sql: query},
	}}}); err != nil {
		t.Fatalf("failed to send execute request: %v", err)
	}
	numRows := 0
	row, err := connStream.Recv()
	if err != nil {
		t.Fatalf("failed to receive response: %v", err)
	}
	for _, resultSet := range row.GetExecuteResponse().ResultSets {
		numRows += len(resultSet.Rows)
	}
	if g, w := numRows, 0; g != w {
		t.Fatalf("num rows mismatch\n Got: %v\nWant: %v", g, w)
	}
	if err := connStream.CloseSend(); err != nil {
		t.Fatalf("failed to close connection stream: %v", err)
	}

	if _, err := client.ClosePool(ctx, pool); err != nil {
		t.Fatalf("failed to close pool: %v", err)
	}
}

func TestBidiStreamLargeResult(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	server, teardown := setupMockSpannerServer(t)
	defer teardown()
	dsn := fmt.Sprintf("%s/projects/p/instances/i/databases/d?useplaintext=true", server.Address)

	numRows := 125
	query := "select id from my_table"
	_ = server.TestSpanner.PutStatementResult(query, &testutil.StatementResult{
		Type:      testutil.StatementResultResultSet,
		ResultSet: testutil.CreateSingleColumnInt64ResultSet(createInt64Slice(numRows), "id"),
	})

	client, cleanup := startTestSpannerLibServer(t)
	defer cleanup()

	pool, err := client.CreatePool(ctx, &pb.CreatePoolRequest{ConnectionString: dsn})
	if err != nil {
		t.Fatalf("failed to create pool: %v", err)
	}
	connection, err := client.CreateConnection(ctx, &pb.CreateConnectionRequest{Pool: pool})
	if err != nil {
		t.Fatalf("failed to create connection: %v", err)
	}

	connStream, err := client.ConnectionStream(ctx)
	if err != nil {
		t.Fatalf("failed to open connection stream: %v", err)
	}
	if err := connStream.Send(&pb.ConnectionStreamRequest{Request: &pb.ConnectionStreamRequest_ExecuteRequest{ExecuteRequest: &pb.ExecuteRequest{
		Connection:        connection,
		ExecuteSqlRequest: &sppb.ExecuteSqlRequest{Sql: query},
	}}}); err != nil {
		t.Fatalf("failed to send execute request: %v", err)
	}
	foundRows := 0
	response, err := connStream.Recv()
	if err != nil {
		t.Fatalf("failed to receive response: %v", err)
	}
	for _, resultSet := range response.GetExecuteResponse().ResultSets {
		for i, row := range resultSet.Rows {
			if g, w := len(row.Values), 1; g != w {
				t.Fatalf("num values mismatch\n Got: %v\nWant: %v", g, w)
			}
			if g, w := row.Values[0].GetStringValue(), fmt.Sprintf("%d", i+1); g != w {
				t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
			}
			foundRows++
		}
	}
	if response.GetExecuteResponse().HasMoreResults {
		stream, err := client.ContinueStreaming(ctx, &pb.ContinueStreamingRequest{
			Rows: response.GetExecuteResponse().Rows,
		})
		if err != nil {
			t.Fatalf("failed to open stream: %v", err)
		}
		for {
			row, err := stream.Recv()
			if err != nil {
				t.Fatalf("failed to receive row: %v", err)
			}
			if len(row.Data) == 0 {
				break
			}
			if g, w := len(row.Data), 1; g != w {
				t.Fatalf("num rows mismatch\n Got: %v\nWant: %v", g, w)
			}
			if g, w := len(row.Data[0].Values), 1; g != w {
				t.Fatalf("num values mismatch\n Got: %v\nWant: %v", g, w)
			}
			if g, w := row.Data[0].Values[0].GetStringValue(), fmt.Sprintf("%d", foundRows+1); g != w {
				t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
			}
			foundRows++
		}
	}
	if g, w := foundRows, numRows; g != w {
		t.Fatalf("num rows mismatch\n Got: %v\nWant: %v", g, w)
	}
	if err := connStream.CloseSend(); err != nil {
		t.Fatalf("failed to close connection stream: %v", err)
	}

	if _, err := client.ClosePool(ctx, pool); err != nil {
		t.Fatalf("failed to close pool: %v", err)
	}
}

func TestRunPartitionedQuery(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	server, teardown := setupMockSpannerServer(t)
	defer teardown()
	dsn := fmt.Sprintf("%s/projects/p/instances/i/databases/d?useplaintext=true", server.Address)

	query := "select * from random where tenant=@tenant"
	type runPartitionedQueryTest struct {
		name    string
		numRows int
	}
	tests := make([]runPartitionedQueryTest, 0)
	for _, numRows := range []int{0, 1, 100, 1000, runtime.NumCPU(), rand.Intn(50)} {
		tests = append(tests, runPartitionedQueryTest{
			fmt.Sprintf("numRows: %v", numRows),
			numRows,
		})
	}

	client, cleanup := startTestSpannerLibServer(t)
	defer cleanup()

	pool, err := client.CreatePool(ctx, &pb.CreatePoolRequest{ConnectionString: dsn})
	if err != nil {
		t.Fatalf("failed to create pool: %v", err)
	}
	connection, err := client.CreateConnection(ctx, &pb.CreateConnectionRequest{Pool: pool})
	if err != nil {
		t.Fatalf("failed to create connection: %v", err)
	}

	connStream, err := client.ConnectionStream(ctx)
	if err != nil {
		t.Fatalf("failed to open connection stream: %v", err)
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			// Setup results for each partition.
			results := testutil.CreateRandomResultSetWithUuidNullOption(test.numRows /* allowNullUuid = */, false, databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL)
			server.TestSpanner.ClearPartitionResults()
			if err := server.TestSpanner.AddResultAsPartitionedResults(" "+query, results); err != nil {
				t.Fatal(err)
			}
			// Set up a regular result for the same query.
			if err := server.TestSpanner.PutStatementResult(query, &testutil.StatementResult{Type: testutil.StatementResultResultSet, ResultSet: results}); err != nil {
				t.Fatal(err)
			}
			if err := connStream.Send(&pb.ConnectionStreamRequest{Request: &pb.ConnectionStreamRequest_ExecuteRequest{ExecuteRequest: &pb.ExecuteRequest{
				Connection:        connection,
				ExecuteSqlRequest: &sppb.ExecuteSqlRequest{Sql: "run partitioned query " + query},
			}}}); err != nil {
				t.Fatalf("failed to send execute request: %v", err)
			}
			foundRows := 0
			response, err := connStream.Recv()
			if err != nil {
				t.Fatalf("failed to receive response: %v", err)
			}
			for _, resultSet := range response.GetExecuteResponse().ResultSets {
				for _, row := range resultSet.Rows {
					if g, w := len(row.Values), len(results.Metadata.RowType.Fields); g != w {
						t.Fatalf("num values mismatch\n Got: %v\nWant: %v", g, w)
					}
					foundRows++
				}
			}
			if response.GetExecuteResponse().HasMoreResults {
				stream, err := client.ContinueStreaming(ctx, &pb.ContinueStreamingRequest{
					Rows: response.GetExecuteResponse().Rows,
				})
				if err != nil {
					t.Fatalf("failed to open stream: %v", err)
				}
				for {
					row, err := stream.Recv()
					if err != nil {
						t.Fatalf("failed to receive row: %v", err)
					}
					if len(row.Data) == 0 {
						break
					}
					if g, w := len(row.Data), 1; g != w {
						t.Fatalf("num rows mismatch\n Got: %v\nWant: %v", g, w)
					}
					if g, w := len(row.Data[0].Values), len(results.Metadata.RowType.Fields); g != w {
						t.Fatalf("num values mismatch\n Got: %v\nWant: %v", g, w)
					}
					foundRows++
				}
			}
			if g, w := foundRows, test.numRows; g != w {
				t.Fatalf("num rows mismatch\n Got: %v\nWant: %v", g, w)
			}
		})
	}
	if err := connStream.CloseSend(); err != nil {
		t.Fatalf("failed to close connection stream: %v", err)
	}
	if _, err := client.ClosePool(ctx, pool); err != nil {
		t.Fatalf("failed to close pool: %v", err)
	}
}

func TestUnaryAndStreamingInvalidNilRequests(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	client, cleanup := startTestSpannerLibServer(t)
	defer cleanup()

	validConnection := &pb.Connection{Pool: &pb.Pool{Id: -1}, Id: -1}
	validRows := &pb.Rows{Connection: validConnection, Id: -1}

	tests := []struct {
		name     string
		call     func() error
		wantCode codes.Code
	}{
		{
			name: "CreateConnection empty request",
			call: func() error {
				_, err := client.CreateConnection(ctx, &pb.CreateConnectionRequest{})
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "CloseConnection empty request",
			call: func() error {
				_, err := client.CloseConnection(ctx, &pb.Connection{})
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "Execute empty request",
			call: func() error {
				_, err := client.Execute(ctx, &pb.ExecuteRequest{})
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "Execute nil pool",
			call: func() error {
				_, err := client.Execute(ctx, &pb.ExecuteRequest{
					Connection:        &pb.Connection{},
					ExecuteSqlRequest: &sppb.ExecuteSqlRequest{Sql: "SELECT 1"},
				})
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "Execute nil ExecuteSqlRequest",
			call: func() error {
				_, err := client.Execute(ctx, &pb.ExecuteRequest{
					Connection: validConnection,
				})
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "ExecuteStreaming empty request",
			call: func() error {
				stream, err := client.ExecuteStreaming(ctx, &pb.ExecuteRequest{})
				if err != nil {
					return err
				}
				_, err = stream.Recv()
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "ExecuteStreaming nil pool",
			call: func() error {
				stream, err := client.ExecuteStreaming(ctx, &pb.ExecuteRequest{
					Connection:        &pb.Connection{},
					ExecuteSqlRequest: &sppb.ExecuteSqlRequest{Sql: "SELECT 1"},
				})
				if err != nil {
					return err
				}
				_, err = stream.Recv()
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "ExecuteStreaming nil ExecuteSqlRequest",
			call: func() error {
				stream, err := client.ExecuteStreaming(ctx, &pb.ExecuteRequest{
					Connection: validConnection,
				})
				if err != nil {
					return err
				}
				_, err = stream.Recv()
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "ContinueStreaming empty request",
			call: func() error {
				stream, err := client.ContinueStreaming(ctx, &pb.ContinueStreamingRequest{})
				if err != nil {
					return err
				}
				_, err = stream.Recv()
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "ContinueStreaming nil connection",
			call: func() error {
				stream, err := client.ContinueStreaming(ctx, &pb.ContinueStreamingRequest{
					Rows: &pb.Rows{},
				})
				if err != nil {
					return err
				}
				_, err = stream.Recv()
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "ContinueStreaming nil pool",
			call: func() error {
				stream, err := client.ContinueStreaming(ctx, &pb.ContinueStreamingRequest{
					Rows: &pb.Rows{Connection: &pb.Connection{}},
				})
				if err != nil {
					return err
				}
				_, err = stream.Recv()
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "ExecuteBatch empty request",
			call: func() error {
				_, err := client.ExecuteBatch(ctx, &pb.ExecuteBatchRequest{})
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "ExecuteBatch nil pool",
			call: func() error {
				_, err := client.ExecuteBatch(ctx, &pb.ExecuteBatchRequest{
					Connection:             &pb.Connection{},
					ExecuteBatchDmlRequest: &sppb.ExecuteBatchDmlRequest{},
				})
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "ExecuteBatch nil ExecuteBatchDmlRequest",
			call: func() error {
				_, err := client.ExecuteBatch(ctx, &pb.ExecuteBatchRequest{
					Connection: validConnection,
				})
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "Metadata empty request",
			call: func() error {
				_, err := client.Metadata(ctx, &pb.Rows{})
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "Metadata nil pool",
			call: func() error {
				_, err := client.Metadata(ctx, &pb.Rows{Connection: &pb.Connection{}})
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "Next empty request",
			call: func() error {
				_, err := client.Next(ctx, &pb.NextRequest{})
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "Next nil connection",
			call: func() error {
				_, err := client.Next(ctx, &pb.NextRequest{Rows: &pb.Rows{}})
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "Next nil pool",
			call: func() error {
				_, err := client.Next(ctx, &pb.NextRequest{Rows: &pb.Rows{Connection: &pb.Connection{}}})
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "ResultSetStats empty request",
			call: func() error {
				_, err := client.ResultSetStats(ctx, &pb.Rows{})
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "ResultSetStats nil pool",
			call: func() error {
				_, err := client.ResultSetStats(ctx, &pb.Rows{Connection: &pb.Connection{}})
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "NextResultSet empty request",
			call: func() error {
				_, err := client.NextResultSet(ctx, &pb.Rows{})
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "NextResultSet nil pool",
			call: func() error {
				_, err := client.NextResultSet(ctx, &pb.Rows{Connection: &pb.Connection{}})
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "CloseRows empty request",
			call: func() error {
				_, err := client.CloseRows(ctx, &pb.Rows{})
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "CloseRows nil pool",
			call: func() error {
				_, err := client.CloseRows(ctx, &pb.Rows{Connection: &pb.Connection{}})
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "BeginTransaction empty request",
			call: func() error {
				_, err := client.BeginTransaction(ctx, &pb.BeginTransactionRequest{})
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "BeginTransaction nil pool",
			call: func() error {
				_, err := client.BeginTransaction(ctx, &pb.BeginTransactionRequest{Connection: &pb.Connection{}})
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "Commit empty request",
			call: func() error {
				_, err := client.Commit(ctx, &pb.Connection{})
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "Rollback empty request",
			call: func() error {
				_, err := client.Rollback(ctx, &pb.Connection{})
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "WriteMutations empty request",
			call: func() error {
				_, err := client.WriteMutations(ctx, &pb.WriteMutationsRequest{})
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "WriteMutations nil pool",
			call: func() error {
				_, err := client.WriteMutations(ctx, &pb.WriteMutationsRequest{
					Connection: &pb.Connection{},
					Mutations:  &sppb.BatchWriteRequest_MutationGroup{},
				})
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "WriteMutations nil Mutations",
			call: func() error {
				_, err := client.WriteMutations(ctx, &pb.WriteMutationsRequest{
					Connection: validConnection,
				})
				return err
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "Next with unknown pool returns error without panic",
			call: func() error {
				_, err := client.Next(ctx, &pb.NextRequest{Rows: validRows})
				return err
			},
			wantCode: codes.NotFound,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.call()
			if g, w := status.Code(err), tc.wantCode; g != w {
				t.Errorf("error code mismatch\nGot:  %v\nWant: %v (err: %v)", g, w, err)
			}
		})
	}

	// Verify the server remained alive and responsive after all invalid requests.
	if _, err := client.Info(ctx, &pb.InfoRequest{}); err != nil {
		t.Fatalf("server became unresponsive after invalid requests: %v", err)
	}
}

func TestConnectionStreamInvalidNilRequests(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	client, cleanup := startTestSpannerLibServer(t)
	defer cleanup()

	validConnection := &pb.Connection{Pool: &pb.Pool{Id: -1}, Id: -1}

	tests := []struct {
		name     string
		req      *pb.ConnectionStreamRequest
		wantCode codes.Code
	}{
		{
			name: "ExecuteRequest empty",
			req: &pb.ConnectionStreamRequest{
				Request: &pb.ConnectionStreamRequest_ExecuteRequest{
					ExecuteRequest: &pb.ExecuteRequest{},
				},
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "ExecuteRequest nil ExecuteSqlRequest",
			req: &pb.ConnectionStreamRequest{
				Request: &pb.ConnectionStreamRequest_ExecuteRequest{
					ExecuteRequest: &pb.ExecuteRequest{Connection: validConnection},
				},
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "ExecuteBatchRequest empty",
			req: &pb.ConnectionStreamRequest{
				Request: &pb.ConnectionStreamRequest_ExecuteBatchRequest{
					ExecuteBatchRequest: &pb.ExecuteBatchRequest{},
				},
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "ExecuteBatchRequest nil ExecuteBatchDmlRequest",
			req: &pb.ConnectionStreamRequest{
				Request: &pb.ConnectionStreamRequest_ExecuteBatchRequest{
					ExecuteBatchRequest: &pb.ExecuteBatchRequest{Connection: validConnection},
				},
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "WriteMutationsRequest empty",
			req: &pb.ConnectionStreamRequest{
				Request: &pb.ConnectionStreamRequest_WriteMutationsRequest{
					WriteMutationsRequest: &pb.WriteMutationsRequest{},
				},
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "WriteMutationsRequest nil Mutations",
			req: &pb.ConnectionStreamRequest{
				Request: &pb.ConnectionStreamRequest_WriteMutationsRequest{
					WriteMutationsRequest: &pb.WriteMutationsRequest{Connection: validConnection},
				},
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "BeginTransactionRequest empty",
			req: &pb.ConnectionStreamRequest{
				Request: &pb.ConnectionStreamRequest_BeginTransactionRequest{
					BeginTransactionRequest: &pb.BeginTransactionRequest{},
				},
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "CommitRequest empty",
			req: &pb.ConnectionStreamRequest{
				Request: &pb.ConnectionStreamRequest_CommitRequest{
					CommitRequest: &pb.Connection{},
				},
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "RollbackRequest empty",
			req: &pb.ConnectionStreamRequest{
				Request: &pb.ConnectionStreamRequest_RollbackRequest{
					RollbackRequest: &pb.Connection{},
				},
			},
			wantCode: codes.InvalidArgument,
		},
	}

	stream, err := client.ConnectionStream(ctx)
	if err != nil {
		t.Fatalf("failed to open connection stream: %v", err)
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if err := stream.Send(tc.req); err != nil {
				t.Fatalf("failed to send request: %v", err)
			}
			resp, err := stream.Recv()
			if err != nil {
				t.Fatalf("failed to receive response: %v", err)
			}
			if g, w := codes.Code(resp.GetStatus().GetCode()), tc.wantCode; g != w {
				t.Errorf("response status code mismatch\nGot:  %v\nWant: %v", g, w)
			}
		})
	}

	// Sending an empty ConnectionStreamRequest{} returns a stream-level Unimplemented error.
	if err := stream.Send(&pb.ConnectionStreamRequest{}); err != nil {
		t.Fatalf("failed to send empty request: %v", err)
	}
	_, err = stream.Recv()
	if g, w := status.Code(err), codes.Unimplemented; g != w {
		t.Errorf("empty ConnectionStreamRequest error code mismatch\nGot:  %v\nWant: %v (err: %v)", g, w, err)
	}
}

func TestExecuteBatchWithRequestOptions(t *testing.T) {
	t.Parallel()

	for _, bidi := range []bool{false, true} {
		mode := "unary"
		if bidi {
			mode = "bidi"
		}
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()

			server, teardown := setupMockSpannerServer(t)
			defer teardown()
			dsn := fmt.Sprintf("%s/projects/p/instances/i/databases/d?useplaintext=true", server.Address)

			client, cleanup := startTestSpannerLibServer(t)
			defer cleanup()

			pool, err := client.CreatePool(ctx, &pb.CreatePoolRequest{ConnectionString: dsn})
			if err != nil {
				t.Fatalf("failed to create pool: %v", err)
			}
			defer func() { _, _ = client.ClosePool(ctx, pool) }()
			connection, err := client.CreateConnection(ctx, &pb.CreateConnectionRequest{Pool: pool})
			if err != nil {
				t.Fatalf("failed to create connection: %v", err)
			}

			if _, err := client.BeginTransaction(ctx, &pb.BeginTransactionRequest{
				Connection:         connection,
				TransactionOptions: &sppb.TransactionOptions{},
			}); err != nil {
				t.Fatalf("BeginTransaction failed: %v", err)
			}
			batchReqProto := &pb.ExecuteBatchRequest{
				Connection: connection,
				ExecuteBatchDmlRequest: &sppb.ExecuteBatchDmlRequest{
					Statements: []*sppb.ExecuteBatchDmlRequest_Statement{
						{Sql: testutil.UpdateBarSetFoo},
					},
					RequestOptions: &sppb.RequestOptions{
						RequestTag:     "grpc_batch_req",
						TransactionTag: "grpc_batch_tx",
						Priority:       sppb.RequestOptions_PRIORITY_MEDIUM,
					},
				},
			}
			if bidi {
				stream, err := client.ConnectionStream(ctx)
				if err != nil {
					t.Fatalf("failed to open connection stream: %v", err)
				}
				if err := stream.Send(&pb.ConnectionStreamRequest{
					Request: &pb.ConnectionStreamRequest_ExecuteBatchRequest{
						ExecuteBatchRequest: batchReqProto,
					},
				}); err != nil {
					t.Fatalf("stream Send ExecuteBatchRequest failed: %v", err)
				}
				if _, err := stream.Recv(); err != nil {
					t.Fatalf("stream Recv failed: %v", err)
				}
			} else {
				if _, err := client.ExecuteBatch(ctx, batchReqProto); err != nil {
					t.Fatalf("ExecuteBatch failed: %v", err)
				}
			}
			if _, err := client.Commit(ctx, connection); err != nil {
				t.Fatalf("Commit failed: %v", err)
			}

			requests := server.TestSpanner.DrainRequestsFromServer()
			batchRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&sppb.ExecuteBatchDmlRequest{}))
			if g, w := len(batchRequests), 1; g != w {
				t.Fatalf("ExecuteBatchDmlRequest count mismatch\nGot:  %v\nWant: %v", g, w)
			}
			batchReq := batchRequests[0].(*sppb.ExecuteBatchDmlRequest)
			if g, w := batchReq.RequestOptions.GetRequestTag(), "grpc_batch_req"; g != w {
				t.Errorf("request tag mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := batchReq.RequestOptions.GetTransactionTag(), "grpc_batch_tx"; g != w {
				t.Errorf("transaction tag mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := batchReq.RequestOptions.GetPriority(), sppb.RequestOptions_PRIORITY_MEDIUM; g != w {
				t.Errorf("priority mismatch\nGot:  %v\nWant: %v", g, w)
			}
			commitRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&sppb.CommitRequest{}))
			if g, w := len(commitRequests), 1; g != w {
				t.Fatalf("CommitRequest count mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := commitRequests[0].(*sppb.CommitRequest).RequestOptions.GetTransactionTag(), "grpc_batch_tx"; g != w {
				t.Errorf("commit transaction tag mismatch\nGot:  %v\nWant: %v", g, w)
			}

			rows, err := client.Execute(ctx, &pb.ExecuteRequest{
				Connection:        connection,
				ExecuteSqlRequest: &sppb.ExecuteSqlRequest{Sql: testutil.UpdateBarSetFoo},
			})
			if err != nil {
				t.Fatalf("subsequent Execute failed: %v", err)
			}
			_, _ = client.CloseRows(ctx, rows)
			requests = server.TestSpanner.DrainRequestsFromServer()
			execRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&sppb.ExecuteSqlRequest{}))
			if g, w := len(execRequests), 1; g != w {
				t.Fatalf("subsequent ExecuteSqlRequest count mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := execRequests[0].(*sppb.ExecuteSqlRequest).RequestOptions.GetRequestTag(), ""; g != w {
				t.Errorf("leaked request tag\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := execRequests[0].(*sppb.ExecuteSqlRequest).RequestOptions.GetTransactionTag(), ""; g != w {
				t.Errorf("leaked transaction tag\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := execRequests[0].(*sppb.ExecuteSqlRequest).RequestOptions.GetPriority(), sppb.RequestOptions_PRIORITY_UNSPECIFIED; g != w {
				t.Errorf("leaked priority\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func testInsertMutationGroup() *sppb.BatchWriteRequest_MutationGroup {
	return &sppb.BatchWriteRequest_MutationGroup{
		Mutations: []*sppb.Mutation{
			{Operation: &sppb.Mutation_Update{
				Update: &sppb.Mutation_Write{
					Table:   "my_table",
					Columns: []string{"id", "value"},
					Values: []*structpb.ListValue{
						{Values: []*structpb.Value{
							structpb.NewStringValue("1"),
							structpb.NewStringValue("One"),
						}},
					},
				},
			}},
		},
	}
}

func TestWriteMutationsWithRequestOptions(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	server, teardown := setupMockSpannerServer(t)
	defer teardown()
	dsn := fmt.Sprintf("%s/projects/p/instances/i/databases/d?useplaintext=true", server.Address)

	client, cleanup := startTestSpannerLibServer(t)
	defer cleanup()

	for _, tp := range []string{"unary", "bidi"} {
		t.Run(tp, func(t *testing.T) {
			pool, err := client.CreatePool(ctx, &pb.CreatePoolRequest{ConnectionString: dsn})
			if err != nil {
				t.Fatalf("failed to create pool: %v", err)
			}
			defer func() { _, _ = client.ClosePool(ctx, pool) }()
			connection, err := client.CreateConnection(ctx, &pb.CreateConnectionRequest{Pool: pool})
			if err != nil {
				t.Fatalf("failed to create connection: %v", err)
			}

			req := &pb.WriteMutationsRequest{
				Connection: connection,
				Mutations:  testInsertMutationGroup(),
				RequestOptions: &sppb.RequestOptions{
					TransactionTag: "grpc_mut_tx",
					Priority:       sppb.RequestOptions_PRIORITY_LOW,
				},
			}
			if tp == "unary" {
				if _, err := client.WriteMutations(ctx, req); err != nil {
					t.Fatalf("WriteMutations failed: %v", err)
				}
			} else {
				stream, err := client.ConnectionStream(ctx)
				if err != nil {
					t.Fatalf("ConnectionStream failed: %v", err)
				}
				if err := stream.Send(&pb.ConnectionStreamRequest{
					Request: &pb.ConnectionStreamRequest_WriteMutationsRequest{WriteMutationsRequest: req},
				}); err != nil {
					t.Fatalf("Send WriteMutations failed: %v", err)
				}
				if _, err := stream.Recv(); err != nil {
					t.Fatalf("Recv WriteMutations failed: %v", err)
				}
				_ = stream.CloseSend()
			}

			// Verify options do not leak onto subsequent Execute.
			if _, err := client.Execute(ctx, &pb.ExecuteRequest{
				Connection:        connection,
				ExecuteSqlRequest: &sppb.ExecuteSqlRequest{Sql: testutil.UpdateBarSetFoo},
			}); err != nil {
				t.Fatalf("subsequent Execute failed: %v", err)
			}

			requests := server.TestSpanner.DrainRequestsFromServer()
			commitRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&sppb.CommitRequest{}))
			if g, w := len(commitRequests), 2; g != w {
				t.Fatalf("CommitRequest count mismatch\nGot:  %v\nWant: %v", g, w)
			}
			commitReq := commitRequests[0].(*sppb.CommitRequest)
			if g, w := commitReq.RequestOptions.GetTransactionTag(), "grpc_mut_tx"; g != w {
				t.Errorf("commit transaction tag mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := commitReq.RequestOptions.GetPriority(), sppb.RequestOptions_PRIORITY_LOW; g != w {
				t.Errorf("commit priority mismatch\nGot:  %v\nWant: %v", g, w)
			}
			secondCommitReq := commitRequests[1].(*sppb.CommitRequest)
			if g, w := secondCommitReq.RequestOptions.GetTransactionTag(), ""; g != w {
				t.Errorf("second commit leaked transaction tag\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := secondCommitReq.RequestOptions.GetPriority(), sppb.RequestOptions_PRIORITY_UNSPECIFIED; g != w {
				t.Errorf("second commit leaked priority\nGot:  %v\nWant: %v", g, w)
			}
			execRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&sppb.ExecuteSqlRequest{}))
			if g, w := len(execRequests), 1; g != w {
				t.Fatalf("ExecuteSqlRequest count mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := execRequests[0].(*sppb.ExecuteSqlRequest).RequestOptions.GetTransactionTag(), ""; g != w {
				t.Errorf("leaked transaction tag\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := execRequests[0].(*sppb.ExecuteSqlRequest).RequestOptions.GetPriority(), sppb.RequestOptions_PRIORITY_UNSPECIFIED; g != w {
				t.Errorf("leaked priority\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func TestBeginTransactionWithRequestOptions(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	server, teardown := setupMockSpannerServer(t)
	defer teardown()
	dsn := fmt.Sprintf("%s/projects/p/instances/i/databases/d?useplaintext=true", server.Address)

	client, cleanup := startTestSpannerLibServer(t)
	defer cleanup()

	for _, tp := range []string{"unary", "bidi"} {
		t.Run(tp, func(t *testing.T) {
			pool, err := client.CreatePool(ctx, &pb.CreatePoolRequest{ConnectionString: dsn})
			if err != nil {
				t.Fatalf("failed to create pool: %v", err)
			}
			defer func() { _, _ = client.ClosePool(ctx, pool) }()
			connection, err := client.CreateConnection(ctx, &pb.CreateConnectionRequest{Pool: pool})
			if err != nil {
				t.Fatalf("failed to create connection: %v", err)
			}

			beginReq := &pb.BeginTransactionRequest{
				Connection:         connection,
				TransactionOptions: &sppb.TransactionOptions{},
				RequestOptions: &sppb.RequestOptions{
					TransactionTag: "grpc_begin_tx",
					Priority:       sppb.RequestOptions_PRIORITY_HIGH,
				},
			}
			batchReq := &sppb.ExecuteBatchDmlRequest{
				Statements: []*sppb.ExecuteBatchDmlRequest_Statement{
					{Sql: testutil.UpdateBarSetFoo},
				},
				RequestOptions: &sppb.RequestOptions{
					RequestTag: "grpc_batch_req",
				},
			}
			mutReq := &pb.WriteMutationsRequest{
				Connection: connection,
				Mutations:  testInsertMutationGroup(),
				RequestOptions: &sppb.RequestOptions{
					TransactionTag: "grpc_begin_tx",
					Priority:       sppb.RequestOptions_PRIORITY_HIGH,
				},
			}
			if tp == "unary" {
				if _, err := client.BeginTransaction(ctx, beginReq); err != nil {
					t.Fatalf("BeginTransaction failed: %v", err)
				}
				if _, err := client.ExecuteBatch(ctx, &pb.ExecuteBatchRequest{
					Connection:             connection,
					ExecuteBatchDmlRequest: batchReq,
				}); err != nil {
					t.Fatalf("ExecuteBatch failed: %v", err)
				}
				if _, err := client.WriteMutations(ctx, mutReq); err != nil {
					t.Fatalf("in-tx WriteMutations failed: %v", err)
				}
				if _, err := client.Commit(ctx, connection); err != nil {
					t.Fatalf("Commit failed: %v", err)
				}
			} else {
				stream, err := client.ConnectionStream(ctx)
				if err != nil {
					t.Fatalf("ConnectionStream failed: %v", err)
				}
				if err := stream.Send(&pb.ConnectionStreamRequest{
					Request: &pb.ConnectionStreamRequest_BeginTransactionRequest{BeginTransactionRequest: beginReq},
				}); err != nil {
					t.Fatalf("Send BeginTransaction failed: %v", err)
				}
				if _, err := stream.Recv(); err != nil {
					t.Fatalf("Recv BeginTransaction failed: %v", err)
				}
				if err := stream.Send(&pb.ConnectionStreamRequest{
					Request: &pb.ConnectionStreamRequest_ExecuteBatchRequest{
						ExecuteBatchRequest: &pb.ExecuteBatchRequest{
							Connection:             connection,
							ExecuteBatchDmlRequest: batchReq,
						},
					},
				}); err != nil {
					t.Fatalf("Send ExecuteBatch failed: %v", err)
				}
				if _, err := stream.Recv(); err != nil {
					t.Fatalf("Recv ExecuteBatch failed: %v", err)
				}
				if err := stream.Send(&pb.ConnectionStreamRequest{
					Request: &pb.ConnectionStreamRequest_WriteMutationsRequest{WriteMutationsRequest: mutReq},
				}); err != nil {
					t.Fatalf("Send in-tx WriteMutations failed: %v", err)
				}
				if _, err := stream.Recv(); err != nil {
					t.Fatalf("Recv in-tx WriteMutations failed: %v", err)
				}
				if err := stream.Send(&pb.ConnectionStreamRequest{
					Request: &pb.ConnectionStreamRequest_CommitRequest{CommitRequest: connection},
				}); err != nil {
					t.Fatalf("Send Commit failed: %v", err)
				}
				if _, err := stream.Recv(); err != nil {
					t.Fatalf("Recv Commit failed: %v", err)
				}
				_ = stream.CloseSend()
			}

			requests := server.TestSpanner.DrainRequestsFromServer()
			batchRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&sppb.ExecuteBatchDmlRequest{}))
			if g, w := len(batchRequests), 1; g != w {
				t.Fatalf("ExecuteBatchDmlRequest count mismatch\nGot:  %v\nWant: %v", g, w)
			}
			gotBatch := batchRequests[0].(*sppb.ExecuteBatchDmlRequest)
			if g, w := gotBatch.RequestOptions.GetRequestTag(), "grpc_batch_req"; g != w {
				t.Errorf("batch request tag mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := gotBatch.RequestOptions.GetTransactionTag(), "grpc_begin_tx"; g != w {
				t.Errorf("batch transaction tag mismatch\nGot:  %v\nWant: %v", g, w)
			}
			commitRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&sppb.CommitRequest{}))
			if g, w := len(commitRequests), 1; g != w {
				t.Fatalf("CommitRequest count mismatch\nGot:  %v\nWant: %v", g, w)
			}
			commitReq := commitRequests[0].(*sppb.CommitRequest)
			if g, w := commitReq.RequestOptions.GetTransactionTag(), "grpc_begin_tx"; g != w {
				t.Errorf("commit transaction tag mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := commitReq.RequestOptions.GetPriority(), sppb.RequestOptions_PRIORITY_HIGH; g != w {
				t.Errorf("commit priority mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := len(commitReq.Mutations), 1; g != w {
				t.Errorf("commit mutation count mismatch\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func createInt64Slice(n int) []int64 {
	res := make([]int64, n)
	for i := 0; i < n; i++ {
		res[i] = int64(i + 1)
	}
	return res
}

type testBearerCredentials struct {
	token string
}

var _ credentials.PerRPCCredentials = testBearerCredentials{}

func (c testBearerCredentials) GetRequestMetadata(_ context.Context, _ ...string) (map[string]string, error) {
	return map[string]string{"authorization": bearerPrefix + c.token}, nil
}

func (c testBearerCredentials) RequireTransportSecurity() bool {
	return false
}

func startTestSpannerLibServer(t *testing.T) (client pb.SpannerLibClient, cleanup func()) {
	t.Helper()
	var tp string
	var name string
	var protocol string
	if runtime.GOOS == "windows" {
		tp = "tcp"
		name = "localhost:0"
		protocol = ""
	} else {
		tp = "unix"
		protocol = "unix://"
		name = filepath.Join(os.TempDir(), fmt.Sprintf("spannerlib-%s", uuid.NewString()))
	}
	lis, err := net.Listen(tp, name)
	if err != nil {
		t.Fatalf("failed to listen: %v\n", err)
	}
	addr := lis.Addr().String()
	const testToken = "0123456789abcdef0123456789abcdef"
	grpcServer, err := createServerWithOptions(serverOptions{authToken: testToken})
	if err != nil {
		t.Fatalf("failed to create server: %v\n", err)
	}
	go func() { _ = grpcServer.Serve(lis) }()

	conn, err := grpc.NewClient(
		fmt.Sprintf("%s%s", protocol, addr),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithPerRPCCredentials(testBearerCredentials{token: testToken}),
	)
	if err != nil {
		t.Fatalf("failed to create client connection: %v", err)
	}
	client = pb.NewSpannerLibClient(conn)

	cleanup = func() {
		_ = conn.Close()
		grpcServer.GracefulStop()
		_ = os.Remove(name)
	}

	return
}

func setupMockSpannerServer(t *testing.T) (server *testutil.MockedSpannerInMemTestServer, teardown func()) {
	return setupMockSpannerServerWithDialect(t, databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL)
}

func setupMockSpannerServerWithDialect(t *testing.T, dialect databasepb.DatabaseDialect) (server *testutil.MockedSpannerInMemTestServer, teardown func()) {
	server, _, serverTeardown := testutil.NewMockedSpannerInMemTestServer(t)
	server.SetupSelectDialectResult(dialect)
	return server, serverTeardown
}

func TestParseServerConfig(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		args    []string
		want    serverConfig
		wantErr bool
	}{
		{name: "missing args", args: nil, wantErr: true},
		{name: "unknown flag", args: []string{"--unknown", "auto"}, wantErr: true},
		{name: "extra trailing args", args: []string{"--auth-token-stdin", "auto", "unix", "extra"}, wantErr: true},
		{name: "misplaced auth flag after positional args", args: []string{"auto", "unix", "--auth-token-stdin"}, wantErr: true},
		{name: "tcp explicit auth-token-stdin=false rejected", args: []string{"--auth-token-stdin=false", "localhost:0", "tcp"}, wantErr: true},
		{name: "tcp4 explicit auth-token-stdin=false rejected", args: []string{"--auth-token-stdin=false", "127.0.0.1:0", "tcp4"}, wantErr: true},
		{name: "tcp6 explicit auth-token-stdin=false rejected", args: []string{"--auth-token-stdin=false", "[::1]:0", "tcp6"}, wantErr: true},
		{name: "unix explicit auth-token-stdin=false rejected", args: []string{"--auth-token-stdin=false", "auto", "unix"}, wantErr: true},
		{name: "unsupported network", args: []string{"--auth-token-stdin", "127.0.0.1:0", "udp"}, wantErr: true},
		{
			name: "tcp with auth flag",
			args: []string{"--auth-token-stdin", "localhost:0", "tcp"},
			want: serverConfig{address: "localhost:0", network: "tcp", authTokenStdin: true},
		},
		{
			name: "tcp defaults to auth stdin",
			args: []string{"localhost:0", "tcp"},
			want: serverConfig{address: "localhost:0", network: "tcp", authTokenStdin: true},
		},
		{
			name: "unix default network with auth flag",
			args: []string{"--auth-token-stdin", "auto"},
			want: serverConfig{address: "auto", network: "unix", authTokenStdin: true},
		},
		{
			name: "unix defaults to auth stdin",
			args: []string{"auto", "unix"},
			want: serverConfig{address: "auto", network: "unix", authTokenStdin: true},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseServerConfig(tc.args)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("parseServerConfig(%v) unexpectedly succeeded", tc.args)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseServerConfig(%v) returned unexpected error: %v", tc.args, err)
			}
			if g, w := got, tc.want; g != w {
				t.Errorf("serverConfig mismatch\nGot:  %+v\nWant: %+v", g, w)
			}
		})
	}
}

func TestPrepareServer_FailureCases(t *testing.T) {
	t.Parallel()

	validToken := strings.Repeat("a1b2c3d4", 8) + "\n"
	tests := []struct {
		name          string
		cfg           serverConfig
		stdin         io.Reader
		wantErrSubstr string
	}{
		{
			name:          "tcp without auth token",
			cfg:           serverConfig{address: "127.0.0.1:0", network: "tcp", authTokenStdin: false},
			stdin:         strings.NewReader(validToken),
			wantErrSubstr: "authentication token via stdin is required",
		},
		{
			name:          "unix without auth token",
			cfg:           serverConfig{address: "auto", network: "unix", authTokenStdin: false},
			stdin:         strings.NewReader(validToken),
			wantErrSubstr: "authentication token via stdin is required",
		},
		{
			name:          "unix with empty stdin",
			cfg:           serverConfig{address: "auto", network: "unix", authTokenStdin: true},
			stdin:         strings.NewReader(""),
			wantErrSubstr: "unexpected EOF before newline",
		},
		{
			name:          "unix with short token",
			cfg:           serverConfig{address: "auto", network: "unix", authTokenStdin: true},
			stdin:         strings.NewReader("too-short\n"),
			wantErrSubstr: "at least 32 characters",
		},
		{
			name:          "tcp with empty stdin",
			cfg:           serverConfig{address: "127.0.0.1:0", network: "tcp", authTokenStdin: true},
			stdin:         strings.NewReader(""),
			wantErrSubstr: "unexpected EOF before newline",
		},
		{
			name:          "tcp with short token",
			cfg:           serverConfig{address: "127.0.0.1:0", network: "tcp", authTokenStdin: true},
			stdin:         strings.NewReader("too-short\n"),
			wantErrSubstr: "at least 32 characters",
		},
		{
			name:          "tcp with stdin error",
			cfg:           serverConfig{address: "127.0.0.1:0", network: "tcp", authTokenStdin: true},
			stdin:         iotest.ErrReader(errors.New("broken pipe")),
			wantErrSubstr: "broken pipe",
		},
		{
			name:          "tcp with non-loopback wildcard before stdin read",
			cfg:           serverConfig{address: "0.0.0.0:0", network: "tcp", authTokenStdin: true},
			stdin:         iotest.ErrReader(errors.New("should not read stdin")),
			wantErrSubstr: "non-loopback",
		},
		{
			name:          "tcp with empty host before stdin read",
			cfg:           serverConfig{address: ":0", network: "tcp", authTokenStdin: true},
			stdin:         iotest.ErrReader(errors.New("should not read stdin")),
			wantErrSubstr: "loopback host",
		},
		{
			name:          "unsupported network",
			cfg:           serverConfig{address: "127.0.0.1:0", network: "udp", authTokenStdin: true},
			stdin:         iotest.ErrReader(errors.New("should not read stdin")),
			wantErrSubstr: "unsupported network type",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			lis, srv, cleanup, err := prepareServer(tc.cfg, tc.stdin)
			if err == nil {
				srv.Stop()
				_ = lis.Close()
				cleanup()
				t.Fatalf("prepareServer(%+v) unexpectedly succeeded", tc.cfg)
			}
			if !strings.Contains(err.Error(), tc.wantErrSubstr) {
				t.Errorf("prepareServer(%+v) error mismatch\nGot:  %v\nWant substring: %q", tc.cfg, err, tc.wantErrSubstr)
			}
		})
	}
}

func TestPrepareServerWithTimeout_SucceedsBeforeDeadline(t *testing.T) {
	t.Parallel()

	const token = "0123456789abcdef0123456789abcdef"
	lis, srv, cleanup, err := prepareServerWithTimeout(
		serverConfig{address: "127.0.0.1:0", network: "tcp", authTokenStdin: true},
		strings.NewReader(token+"\n"),
		15*time.Second,
	)
	if err != nil {
		t.Fatalf("prepareServerWithTimeout failed: %v", err)
	}
	srv.Stop()
	_ = lis.Close()
	cleanup()
}

func TestPrepareServerWithTimeout_TimesOutOnBlockedStdin(t *testing.T) {
	t.Parallel()

	reader, writer := io.Pipe()
	t.Cleanup(func() {
		_ = writer.Close()
		_ = reader.Close()
	})
	lis, srv, cleanup, err := prepareServerWithTimeout(
		serverConfig{address: "127.0.0.1:0", network: "tcp", authTokenStdin: true},
		reader,
		time.Nanosecond,
	)
	if err == nil {
		srv.Stop()
		_ = lis.Close()
		cleanup()
		t.Fatal("prepareServerWithTimeout unexpectedly succeeded on blocked stdin")
	}
	const wantErrSubstr = "timed out waiting for authentication token"
	if !strings.Contains(err.Error(), wantErrSubstr) {
		t.Errorf("timeout error mismatch\nGot:  %v\nWant substring: %q", err, wantErrSubstr)
	}
}

func TestWatchStdinEOF_IgnoresStrayBytesAndStopsOnEOF(t *testing.T) {
	t.Parallel()

	reader, writer := io.Pipe()
	done := make(chan struct{})
	go watchStdinEOF(reader, func() {
		close(done)
	})
	if _, err := writer.Write([]byte("extra-bytes\n")); err != nil {
		t.Fatalf("failed to write stray bytes: %v", err)
	}
	// A second synchronous write on an unbuffered io.Pipe proves watchStdinEOF continued reading.
	if _, err := writer.Write([]byte("more-bytes\n")); err != nil {
		t.Fatalf("failed to write second chunk: %v", err)
	}
	select {
	case <-done:
		t.Fatal("watchStdinEOF triggered before EOF")
	default:
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("failed to close pipe writer: %v", err)
	}
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("watchStdinEOF did not trigger onEOF after stdin closed")
	}
	_ = reader.Close()
}

func TestWatchStdinEOF_StopsOnReadError(t *testing.T) {
	t.Parallel()

	done := make(chan struct{})
	go watchStdinEOF(iotest.ErrReader(errors.New("broken pipe")), func() {
		close(done)
	})
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("watchStdinEOF did not trigger on read error")
	}
}

func TestSanitizeAuthContext_StripsAuthorizationAndPreservesOtherMetadata(t *testing.T) {
	t.Parallel()

	originalMD := metadata.Pairs("authorization", "Bearer secret-token", "x-custom", "kept-value")
	ctx := metadata.NewIncomingContext(context.Background(), originalMD)
	sanitized := sanitizeAuthContext(ctx)
	md, ok := metadata.FromIncomingContext(sanitized)
	if !ok {
		t.Fatal("expected incoming metadata on sanitized context")
	}
	if g, w := len(md.Get("authorization")), 0; g != w {
		t.Errorf("authorization metadata length mismatch\nGot:  %d\nWant: %d", g, w)
	}
	if g, w := md.Get("x-custom"), []string{"kept-value"}; !reflect.DeepEqual(g, w) {
		t.Errorf("preserved metadata mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := originalMD.Get("authorization"), []string{"Bearer secret-token"}; !reflect.DeepEqual(g, w) {
		t.Errorf("original metadata was mutated\nGot:  %v\nWant: %v", g, w)
	}
}

func TestSanitizeAuthContext_NoAuthorizationHeaderUnchanged(t *testing.T) {
	t.Parallel()

	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("x-custom", "value"))
	if sanitizeAuthContext(ctx) != ctx {
		t.Error("expected context without authorization header to be returned unchanged")
	}
	if sanitizeAuthContext(context.Background()) != context.Background() {
		t.Error("expected bare background context to be returned unchanged")
	}
}

func TestCreateServerWithOptions_InvalidAuthTokenRejected(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		token string
	}{
		{name: "empty token", token: ""},
		{name: "too short token", token: "short"},
		{name: "too long token", token: strings.Repeat("a", maxAuthTokenLineBytes)},
		{name: "whitespace in token", token: "0123456789abcdef 0123456789abcdef"},
		{name: "newline in token", token: "0123456789abcdef\n0123456789abcdef"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv, err := createServerWithOptions(serverOptions{authToken: tc.token})
			if err == nil {
				srv.Stop()
				t.Fatalf("createServerWithOptions(%q) unexpectedly succeeded", tc.token)
			}
		})
	}
}

type fakeServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

var _ grpc.ServerStream = (*fakeServerStream)(nil)

func (f *fakeServerStream) Context() context.Context {
	return f.ctx
}

func TestAuthenticateMetadata_EdgeCases(t *testing.T) {
	t.Parallel()

	const token = "0123456789abcdef0123456789abcdef"

	if g, w := status.Code(authenticateMetadata(nil, token)), codes.Unauthenticated; g != w {
		t.Errorf("authenticateMetadata(nil) code mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := status.Code(authenticateMetadata(metadata.Pairs("authorization", "Bearer "), "")), codes.Unauthenticated; g != w {
		t.Errorf("authenticateMetadata(empty expected) code mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestBearerAuthTapHandle_RejectsMissingAndInvalid(t *testing.T) {
	t.Parallel()

	const token = "0123456789abcdef0123456789abcdef"

	tapHandle := bearerAuthTapHandle(token)
	_, err := tapHandle(context.Background(), nil)
	if g, w := status.Code(err), codes.Unauthenticated; g != w {
		t.Errorf("tapHandle(nil) code mismatch\nGot:  %v\nWant: %v", g, w)
	}
	_, err = tapHandle(context.Background(), &tap.Info{Header: metadata.Pairs("authorization", "Bearer wrong")})
	if g, w := status.Code(err), codes.Unauthenticated; g != w {
		t.Errorf("tapHandle(wrong token) code mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestBearerAuthUnaryInterceptor_AuthAndSanitization(t *testing.T) {
	t.Parallel()

	const token = "0123456789abcdef0123456789abcdef"

	unary := bearerAuthUnaryInterceptor(token)
	_, err := unary(context.Background(), nil, &grpc.UnaryServerInfo{}, func(context.Context, any) (any, error) {
		t.Fatal("unary handler must not be called when unauthenticated")
		return nil, nil
	})
	if g, w := status.Code(err), codes.Unauthenticated; g != w {
		t.Errorf("unary unauthenticated code mismatch\nGot:  %v\nWant: %v", g, w)
	}

	authCtx := metadata.NewIncomingContext(
		context.Background(),
		metadata.Pairs("authorization", "Bearer "+token, "x-trace", "abc"),
	)
	resp, err := unary(authCtx, "req", &grpc.UnaryServerInfo{}, func(ctx context.Context, req any) (any, error) {
		md, _ := metadata.FromIncomingContext(ctx)
		if g, w := len(md.Get("authorization")), 0; g != w {
			t.Errorf("unary handler authorization metadata length mismatch\nGot:  %d\nWant: %d", g, w)
		}
		if g, w := md.Get("x-trace"), []string{"abc"}; !reflect.DeepEqual(g, w) {
			t.Errorf("unary handler x-trace mismatch\nGot:  %v\nWant: %v", g, w)
		}
		return "ok", nil
	})
	if err != nil {
		t.Fatalf("unary valid call unexpected error: %v", err)
	}
	if g, w := resp, any("ok"); g != w {
		t.Errorf("unary response mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestBearerAuthStreamInterceptor_AuthAndSanitization(t *testing.T) {
	t.Parallel()

	const token = "0123456789abcdef0123456789abcdef"

	streamInterceptor := bearerAuthStreamInterceptor(token)
	err := streamInterceptor(nil, &fakeServerStream{ctx: context.Background()}, &grpc.StreamServerInfo{}, func(any, grpc.ServerStream) error {
		t.Fatal("stream handler must not be called when unauthenticated")
		return nil
	})
	if g, w := status.Code(err), codes.Unauthenticated; g != w {
		t.Errorf("stream unauthenticated code mismatch\nGot:  %v\nWant: %v", g, w)
	}

	authCtx := metadata.NewIncomingContext(
		context.Background(),
		metadata.Pairs("authorization", "Bearer "+token, "x-trace", "abc"),
	)
	if err := streamInterceptor(nil, &fakeServerStream{ctx: authCtx}, &grpc.StreamServerInfo{}, func(_ any, stream grpc.ServerStream) error {
		md, _ := metadata.FromIncomingContext(stream.Context())
		if g, w := len(md.Get("authorization")), 0; g != w {
			t.Errorf("stream handler authorization metadata length mismatch\nGot:  %d\nWant: %d", g, w)
		}
		if g, w := md.Get("x-trace"), []string{"abc"}; !reflect.DeepEqual(g, w) {
			t.Errorf("stream handler x-trace mismatch\nGot:  %v\nWant: %v", g, w)
		}
		return nil
	}); err != nil {
		t.Fatalf("stream valid call unexpected error: %v", err)
	}
}

func TestPrepareServer_UnknownMethodRejectedWithoutAuth(t *testing.T) {
	t.Parallel()

	const token = "0123456789abcdef0123456789abcdef"
	lis, srv, cleanup, err := prepareServer(
		serverConfig{address: "127.0.0.1:0", network: "tcp", authTokenStdin: true},
		strings.NewReader(token+"\n"),
	)
	if err != nil {
		t.Fatalf("prepareServer failed: %v", err)
	}
	go func() { _ = srv.Serve(lis) }()
	defer func() {
		srv.Stop()
		cleanup()
	}()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient failed: %v", err)
	}
	defer func() { _ = conn.Close() }()

	err = conn.Invoke(context.Background(), "/google.spannerlib.v1.SpannerLib/NonExistentMethod", &pb.InfoRequest{}, &pb.InfoResponse{})
	if g, w := status.Code(err), codes.Unauthenticated; g != w {
		t.Errorf("unknown method without auth code mismatch\nGot:  %v\nWant: %v", g, w)
	}

	authCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs("authorization", "Bearer "+token))
	err = conn.Invoke(authCtx, "/google.spannerlib.v1.SpannerLib/NonExistentMethod", &pb.InfoRequest{}, &pb.InfoResponse{})
	if g, w := status.Code(err), codes.Unimplemented; g != w {
		t.Errorf("unknown method with auth code mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

var (
	testServerBinaryOnce sync.Once
	testServerBinaryDir  string
	testServerBinaryPath string
	testServerBinaryErr  error
)

func TestMain(m *testing.M) {
	code := m.Run()
	if testServerBinaryDir != "" {
		_ = os.RemoveAll(testServerBinaryDir)
	}
	os.Exit(code)
}

func buildTestServerBinary(t *testing.T) string {
	t.Helper()

	testServerBinaryOnce.Do(func() {
		dir, err := os.MkdirTemp("", "spannerlib-grpc-server-test-*")
		if err != nil {
			testServerBinaryErr = fmt.Errorf("os.MkdirTemp failed: %w", err)
			return
		}
		testServerBinaryDir = dir
		binPath := filepath.Join(dir, "spannerlib_grpc_server_test")
		if runtime.GOOS == "windows" {
			binPath += ".exe"
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		buildCmd := exec.CommandContext(ctx, "go", "build", "-o", binPath, ".")
		if out, err := buildCmd.CombinedOutput(); err != nil {
			testServerBinaryErr = fmt.Errorf("go build failed: %w\n%s", err, out)
			return
		}
		testServerBinaryPath = binPath
	})
	if testServerBinaryErr != nil {
		t.Fatalf("%v", testServerBinaryErr)
	}
	return testServerBinaryPath
}

func startTestServerSubprocess(t *testing.T, timeout time.Duration, target, network, token string) (*exec.Cmd, io.WriteCloser, string) {
	t.Helper()

	// Build before starting the subprocess timeout so a cold link does not expire cmd.Start.
	binPath := buildTestServerBinary(t)
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, binPath, "--auth-token-stdin", target, network)
	stdinPipe, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("StdinPipe failed: %v", err)
	}
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		t.Fatalf("StderrPipe failed: %v", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("cmd.Start failed: %v", err)
	}
	t.Cleanup(func() {
		_ = stdinPipe.Close()
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		_ = cmd.Wait()
	})

	if _, err := io.WriteString(stdinPipe, token+"\n"); err != nil {
		t.Fatalf("writing token to subprocess stdin failed: %v", err)
	}

	const startPrefix = "Starting gRPC server on "
	reader := bufio.NewReader(stderrPipe)
	var address string
	for {
		line, readErr := reader.ReadString('\n')
		if readErr != nil {
			t.Fatalf("failed reading startup address from subprocess stderr (line=%q): %v", line, readErr)
		}
		if idx := strings.Index(line, startPrefix); idx >= 0 {
			address = strings.TrimSpace(line[idx+len(startPrefix):])
			break
		}
	}
	if address == "" {
		t.Fatal("subprocess printed empty startup address")
	}
	return cmd, stdinPipe, address
}

func TestMainSubprocess_EndToEndLifecycle(t *testing.T) {
	network := "unix"
	target := "auto"
	prefix := "unix://"
	if runtime.GOOS == "windows" {
		network = "tcp"
		target = "127.0.0.1:0"
		prefix = ""
	}

	const token = "0123456789abcdef0123456789abcdef"
	cmd, stdinPipe, address := startTestServerSubprocess(t, 15*time.Second, target, network, token)

	conn, err := grpc.NewClient(prefix+address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient failed: %v", err)
	}
	defer func() { _ = conn.Close() }()

	client := pb.NewSpannerLibClient(conn)
	_, err = client.Info(context.Background(), &pb.InfoRequest{})
	if g, w := status.Code(err), codes.Unauthenticated; g != w {
		t.Errorf("unauthenticated Info code mismatch\nGot:  %v\nWant: %v", g, w)
	}
	authCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs("authorization", "Bearer "+token))
	if _, err := client.Info(authCtx, &pb.InfoRequest{}); err != nil {
		t.Fatalf("authenticated Info failed: %v", err)
	}

	// Closing stdin must trigger watchStdinEOF, server shutdown, and auto UDS directory cleanup.
	if err := stdinPipe.Close(); err != nil {
		t.Fatalf("closing subprocess stdin failed: %v", err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("subprocess exited with error after stdin EOF: %v", err)
	}
	if network == "unix" {
		if _, err := os.Stat(filepath.Dir(address)); !os.IsNotExist(err) {
			t.Errorf("subprocess did not clean up socket directory %q (err=%v)", filepath.Dir(address), err)
		}
	}
}

func TestMainSubprocess_StopsOnSIGTERM(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("SIGTERM is not supported on Windows")
	}

	const token = "0123456789abcdef0123456789abcdef"
	cmd, _, address := startTestServerSubprocess(t, 15*time.Second, "auto", "unix", token)

	// Keep stdin open and send SIGTERM: the signal goroutine must exit 0 and remove the socket dir.
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("failed to send SIGTERM: %v", err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("subprocess exited with error after SIGTERM: %v", err)
	}
	if _, err := os.Stat(filepath.Dir(address)); !os.IsNotExist(err) {
		t.Errorf("subprocess did not clean up socket directory %q after SIGTERM (err=%v)", filepath.Dir(address), err)
	}
}

func TestMainSubprocess_RejectsInvalidFlagsOrMissingToken(t *testing.T) {
	binPath := buildTestServerBinary(t)
	const validToken = "0123456789abcdef0123456789abcdef\n"
	tests := []struct {
		name          string
		args          []string
		stdin         string
		wantErrSubstr string
	}{
		{
			name:          "auth disabled flag",
			args:          []string{"--auth-token-stdin=false", "127.0.0.1:0", "tcp"},
			stdin:         validToken,
			wantErrSubstr: "authentication token via stdin is required",
		},
		{
			name:          "wildcard tcp host",
			args:          []string{"--auth-token-stdin", "0.0.0.0:0", "tcp"},
			stdin:         validToken,
			wantErrSubstr: "non-loopback",
		},
		{
			name:          "empty stdin eof",
			args:          []string{"--auth-token-stdin", "127.0.0.1:0", "tcp"},
			stdin:         "",
			wantErrSubstr: "unexpected EOF before newline",
		},
		{
			name:          "short token on stdin",
			args:          []string{"--auth-token-stdin", "127.0.0.1:0", "tcp"},
			stdin:         "too-short\n",
			wantErrSubstr: "at least 32 characters",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, binPath, tc.args...)
			cmd.Stdin = strings.NewReader(tc.stdin)
			out, err := cmd.CombinedOutput()
			if err == nil {
				t.Fatalf("subprocess unexpectedly exited 0 for %v (output=%s)", tc.args, out)
			}
			if !strings.Contains(string(out), tc.wantErrSubstr) {
				t.Errorf("subprocess stderr mismatch for %v\nGot:  %s\nWant substring: %q", tc.args, out, tc.wantErrSubstr)
			}
		})
	}
}

func TestCreateServerWithOptions_StripsAuthorizationMetadataEndToEnd(t *testing.T) {
	t.Parallel()

	const token = "0123456789abcdef0123456789abcdef"
	srv, err := createServerWithOptions(serverOptions{authToken: token})
	if err != nil {
		t.Fatalf("createServerWithOptions failed: %v", err)
	}

	type echoResult struct {
		hasAuth bool
		trace   string
	}
	unaryGot := make(chan echoResult, 1)
	streamGot := make(chan echoResult, 1)
	srv.RegisterService(&grpc.ServiceDesc{
		ServiceName: "test.MetadataProbe",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{
			{
				MethodName: "ProbeUnary",
				Handler: func(_ any, ctx context.Context, _ func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
					call := func(innerCtx context.Context, _ any) (any, error) {
						md, _ := metadata.FromIncomingContext(innerCtx)
						trace := ""
						if values := md.Get("x-trace"); len(values) > 0 {
							trace = values[0]
						}
						unaryGot <- echoResult{hasAuth: len(md.Get("authorization")) > 0, trace: trace}
						return &pb.InfoResponse{}, nil
					}
					if interceptor == nil {
						return call(ctx, nil)
					}
					return interceptor(ctx, &pb.InfoRequest{}, &grpc.UnaryServerInfo{FullMethod: "/test.MetadataProbe/ProbeUnary"}, call)
				},
			},
		},
		Streams: []grpc.StreamDesc{
			{
				StreamName:    "ProbeStream",
				ServerStreams: true,
				Handler: func(_ any, stream grpc.ServerStream) error {
					md, _ := metadata.FromIncomingContext(stream.Context())
					trace := ""
					if values := md.Get("x-trace"); len(values) > 0 {
						trace = values[0]
					}
					streamGot <- echoResult{hasAuth: len(md.Get("authorization")) > 0, trace: trace}
					return nil
				},
			},
		},
	}, struct{}{})

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		srv.Stop()
		t.Fatalf("net.Listen failed: %v", err)
	}
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient failed: %v", err)
	}
	defer func() { _ = conn.Close() }()

	authCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs("authorization", "Bearer "+token, "x-trace", "ok"))
	if err := conn.Invoke(authCtx, "/test.MetadataProbe/ProbeUnary", &pb.InfoRequest{}, &pb.InfoResponse{}); err != nil {
		t.Fatalf("ProbeUnary failed: %v", err)
	}
	res := <-unaryGot
	if res.hasAuth {
		t.Error("unary handler still observed authorization metadata after interceptor")
	}
	if g, w := res.trace, "ok"; g != w {
		t.Errorf("unary x-trace mismatch\nGot:  %q\nWant: %q", g, w)
	}

	stream, err := conn.NewStream(authCtx, &grpc.StreamDesc{StreamName: "ProbeStream", ServerStreams: true}, "/test.MetadataProbe/ProbeStream")
	if err != nil {
		t.Fatalf("NewStream failed: %v", err)
	}
	_ = stream.CloseSend()
	_ = stream.RecvMsg(&pb.InfoResponse{})
	streamResult := <-streamGot
	if streamResult.hasAuth {
		t.Error("stream handler still observed authorization metadata after interceptor")
	}
	if g, w := streamResult.trace, "ok"; g != w {
		t.Errorf("stream x-trace mismatch\nGot:  %q\nWant: %q", g, w)
	}
}

func TestPrepareServer_UnixAutoEndToEnd(t *testing.T) {
	t.Parallel()

	if !transport.SupportsPeerCred() {
		t.Skip("Unix peer credential verification is not supported on this platform")
	}

	const token = "0123456789abcdef0123456789abcdef"
	lis, srv, cleanup, err := prepareServer(
		serverConfig{address: "auto", network: "unix", authTokenStdin: true},
		strings.NewReader(token+"\n"),
	)
	if err != nil {
		t.Fatalf("prepareServer failed: %v", err)
	}
	authTypeCh := make(chan string, 1)
	srv.RegisterService(&grpc.ServiceDesc{
		ServiceName: "test.PeerCredProbe",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{
			{
				MethodName: "ProbeAuthType",
				Handler: func(_ any, ctx context.Context, _ func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
					call := func(innerCtx context.Context, _ any) (any, error) {
						authType := ""
						if p, ok := peer.FromContext(innerCtx); ok && p != nil && p.AuthInfo != nil {
							authType = p.AuthInfo.AuthType()
						}
						authTypeCh <- authType
						return &pb.InfoResponse{}, nil
					}
					if interceptor == nil {
						return call(ctx, nil)
					}
					return interceptor(ctx, &pb.InfoRequest{}, &grpc.UnaryServerInfo{FullMethod: "/test.PeerCredProbe/ProbeAuthType"}, call)
				},
			},
		},
	}, struct{}{})
	go func() { _ = srv.Serve(lis) }()
	defer func() {
		srv.Stop()
		cleanup()
	}()

	conn, err := grpc.NewClient("unix://"+lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient failed: %v", err)
	}
	defer func() { _ = conn.Close() }()

	client := pb.NewSpannerLibClient(conn)
	for _, tc := range []struct {
		name     string
		ctx      context.Context
		wantCode codes.Code
	}{
		{name: "rejected without token", ctx: context.Background(), wantCode: codes.Unauthenticated},
		{
			name:     "rejected with wrong token",
			ctx:      metadata.NewOutgoingContext(context.Background(), metadata.Pairs("authorization", "Bearer wrong-token-0123456789abcdef")),
			wantCode: codes.Unauthenticated,
		},
		{
			name:     "accepted with valid token",
			ctx:      metadata.NewOutgoingContext(context.Background(), metadata.Pairs("authorization", "Bearer "+token)),
			wantCode: codes.OK,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := client.Info(tc.ctx, &pb.InfoRequest{})
			if g, w := status.Code(err), tc.wantCode; g != w {
				t.Errorf("Info status code mismatch\nGot:  %v\nWant: %v", g, w)
			}
		})
	}

	authCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs("authorization", "Bearer "+token))
	if err := conn.Invoke(authCtx, "/test.PeerCredProbe/ProbeAuthType", &pb.InfoRequest{}, &pb.InfoResponse{}); err != nil {
		t.Fatalf("ProbeAuthType failed: %v", err)
	}
	if g, w := <-authTypeCh, "unix_peercred"; g != w {
		t.Errorf("peer AuthType mismatch\nGot:  %q\nWant: %q", g, w)
	}
}

func TestReadAuthToken(t *testing.T) {
	t.Parallel()

	validToken := strings.Repeat("a1b2c3d4", 8)
	minLengthToken := strings.Repeat("x", minAuthTokenLength)
	boundaryPrintableToken := strings.Repeat("!~", minAuthTokenLength/2)
	belowMinLengthToken := strings.Repeat("x", minAuthTokenLength-1)
	maxLineLFToken := strings.Repeat("z", maxAuthTokenLineBytes-1)
	maxLineCRLFToken := strings.Repeat("z", maxAuthTokenLineBytes-2)

	tests := []struct {
		name          string
		reader        io.Reader
		wantToken     string
		wantErrSubstr string
	}{
		{name: "valid lf", reader: strings.NewReader(validToken + "\n"), wantToken: validToken},
		{name: "valid crlf", reader: strings.NewReader(validToken + "\r\n"), wantToken: validToken},
		{name: "valid chunked one byte reader", reader: iotest.OneByteReader(strings.NewReader(validToken + "\n")), wantToken: validToken},
		{name: "exact min length", reader: strings.NewReader(minLengthToken + "\n"), wantToken: minLengthToken},
		{name: "boundary visible ascii 0x21 and 0x7e", reader: strings.NewReader(boundaryPrintableToken + "\n"), wantToken: boundaryPrintableToken},
		{name: "exact max line length lf", reader: strings.NewReader(maxLineLFToken + "\n"), wantToken: maxLineLFToken},
		{name: "exact max line length crlf", reader: strings.NewReader(maxLineCRLFToken + "\r\n"), wantToken: maxLineCRLFToken},
		{name: "multi-line reads first line", reader: strings.NewReader(validToken + "\nsecond-line\n"), wantToken: validToken},
		{name: "nil reader rejected", reader: nil, wantErrSubstr: "must not be nil"},
		{name: "eof without newline rejected", reader: strings.NewReader(validToken), wantErrSubstr: "unexpected EOF"},
		{name: "bare cr without newline rejected", reader: strings.NewReader(validToken + "\r"), wantErrSubstr: "unexpected EOF"},
		{name: "empty", reader: strings.NewReader("\n"), wantErrSubstr: "at least 32 characters"},
		{name: "empty eof", reader: strings.NewReader(""), wantErrSubstr: "unexpected EOF"},
		{name: "one below min length", reader: strings.NewReader(belowMinLengthToken + "\n"), wantErrSubstr: "at least 32 characters"},
		{name: "one below min length crlf", reader: strings.NewReader(belowMinLengthToken + "\r\n"), wantErrSubstr: "at least 32 characters"},
		{name: "double cr before lf rejected", reader: strings.NewReader(validToken + "\r\r\n"), wantErrSubstr: "visible non-whitespace ASCII"},
		{name: "bare cr mid token rejected", reader: strings.NewReader(validToken[:16] + "\r" + validToken[16:] + "\n"), wantErrSubstr: "visible non-whitespace ASCII"},
		{name: "leading space rejected", reader: strings.NewReader(" " + validToken + "\n"), wantErrSubstr: "visible non-whitespace ASCII"},
		{name: "leading tab rejected", reader: strings.NewReader("\t" + validToken + "\n"), wantErrSubstr: "visible non-whitespace ASCII"},
		{name: "contains space", reader: strings.NewReader(validToken + " extra\n"), wantErrSubstr: "visible non-whitespace ASCII"},
		{name: "contains tab", reader: strings.NewReader(validToken + "\textra\n"), wantErrSubstr: "visible non-whitespace ASCII"},
		{name: "contains nul control char", reader: strings.NewReader(validToken + "\x00extra\n"), wantErrSubstr: "visible non-whitespace ASCII"},
		{name: "contains unit separator 0x1f", reader: strings.NewReader(validToken + "\x1fextra\n"), wantErrSubstr: "visible non-whitespace ASCII"},
		{name: "contains del 0x7f", reader: strings.NewReader(validToken + "\x7fextra\n"), wantErrSubstr: "visible non-whitespace ASCII"},
		{name: "contains 0x80 byte", reader: strings.NewReader(validToken + "\x80extra\n"), wantErrSubstr: "visible non-whitespace ASCII"},
		{name: "contains non-ascii", reader: strings.NewReader(validToken + "é\n"), wantErrSubstr: "visible non-whitespace ASCII"},
		{name: "exact max line length without newline", reader: strings.NewReader(strings.Repeat("a", maxAuthTokenLineBytes)), wantErrSubstr: "unexpected EOF"},
		{name: "one over max line length lf", reader: strings.NewReader(strings.Repeat("z", maxAuthTokenLineBytes) + "\n"), wantErrSubstr: "exceeds maximum length"},
		{name: "one over max line length crlf", reader: strings.NewReader(strings.Repeat("z", maxAuthTokenLineBytes-1) + "\r\n"), wantErrSubstr: "exceeds maximum length"},
		{name: "exceeds max length without newline", reader: strings.NewReader(strings.Repeat("a", maxAuthTokenLineBytes+10)), wantErrSubstr: "exceeds maximum length"},
		{name: "exceeds max length", reader: strings.NewReader(strings.Repeat("a", maxAuthTokenLineBytes+10) + "\n"), wantErrSubstr: "exceeds maximum length"},
		{name: "reader error", reader: iotest.ErrReader(errors.New("read failed")), wantErrSubstr: "read failed"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			token, err := readAuthToken(tc.reader)
			if tc.wantErrSubstr != "" {
				if err == nil {
					t.Fatalf("readAuthToken unexpectedly succeeded")
				}
				if !strings.Contains(err.Error(), tc.wantErrSubstr) {
					t.Errorf("readAuthToken error mismatch\nGot:  %v\nWant substring: %q", err, tc.wantErrSubstr)
				}
				return
			}
			if err != nil {
				t.Fatalf("readAuthToken returned unexpected error: %v", err)
			}
			if g, w := token, tc.wantToken; g != w {
				t.Errorf("token mismatch\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func startAuthenticatedTestServer(t *testing.T, authToken string) (pb.SpannerLibClient, func()) {
	t.Helper()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen failed: %v", err)
	}
	grpcServer, err := createServerWithOptions(serverOptions{authToken: authToken})
	if err != nil {
		_ = lis.Close()
		t.Fatalf("createServerWithOptions failed: %v", err)
	}
	go func() { _ = grpcServer.Serve(lis) }()

	conn, err := grpc.NewClient(
		lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		grpcServer.Stop()
		t.Fatalf("grpc.NewClient failed: %v", err)
	}
	cleanup := func() {
		_ = conn.Close()
		grpcServer.Stop()
	}
	return pb.NewSpannerLibClient(conn), cleanup
}

func TestCreateServerWithOptions_BearerAuthUnary(t *testing.T) {
	t.Parallel()

	const expectedToken = "0123456789abcdef0123456789abcdef"
	client, cleanup := startAuthenticatedTestServer(t, expectedToken)
	defer cleanup()

	tests := []struct {
		name     string
		md       metadata.MD
		wantCode codes.Code
	}{
		{name: "missing metadata", md: nil, wantCode: codes.Unauthenticated},
		{name: "empty auth header", md: metadata.Pairs("authorization", ""), wantCode: codes.Unauthenticated},
		{name: "bare token without scheme", md: metadata.Pairs("authorization", expectedToken), wantCode: codes.Unauthenticated},
		{name: "bearer prefix without token", md: metadata.Pairs("authorization", "Bearer "), wantCode: codes.Unauthenticated},
		{name: "double space after bearer", md: metadata.Pairs("authorization", "Bearer  "+expectedToken), wantCode: codes.Unauthenticated},
		{name: "leading space before bearer", md: metadata.Pairs("authorization", " Bearer "+expectedToken), wantCode: codes.Unauthenticated},
		{name: "lowercase bearer scheme", md: metadata.Pairs("authorization", "bearer "+expectedToken), wantCode: codes.Unauthenticated},
		{name: "wrong scheme", md: metadata.Pairs("authorization", "Basic "+expectedToken), wantCode: codes.Unauthenticated},
		{name: "truncated token", md: metadata.Pairs("authorization", "Bearer "+expectedToken[:len(expectedToken)-1]), wantCode: codes.Unauthenticated},
		{name: "extended token", md: metadata.Pairs("authorization", "Bearer "+expectedToken+"x"), wantCode: codes.Unauthenticated},
		{name: "single char mutated token", md: metadata.Pairs("authorization", "Bearer 1"+expectedToken[1:]), wantCode: codes.Unauthenticated},
		{name: "trailing space in token", md: metadata.Pairs("authorization", "Bearer "+expectedToken+" "), wantCode: codes.Unauthenticated},
		{name: "multiple auth headers", md: metadata.Pairs("authorization", "Bearer "+expectedToken, "authorization", "Bearer "+expectedToken), wantCode: codes.Unauthenticated},
		{name: "multiple distinct auth headers", md: metadata.Pairs("authorization", "Bearer "+expectedToken, "authorization", "Bearer wrong-token"), wantCode: codes.Unauthenticated},
		{name: "valid bearer token", md: metadata.Pairs("authorization", "Bearer "+expectedToken), wantCode: codes.OK},
		{name: "valid bearer token uppercase key", md: metadata.Pairs("Authorization", "Bearer "+expectedToken), wantCode: codes.OK},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			if tc.md != nil {
				ctx = metadata.NewOutgoingContext(ctx, tc.md)
			}
			_, err := client.Info(ctx, &pb.InfoRequest{})
			if g, w := status.Code(err), tc.wantCode; g != w {
				t.Errorf("Info status code mismatch\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func TestCreateServerWithOptions_BearerAuthBlocksPrivilegedRPCs(t *testing.T) {
	t.Parallel()

	const expectedToken = "0123456789abcdef0123456789abcdef"
	client, cleanup := startAuthenticatedTestServer(t, expectedToken)
	defer cleanup()

	unauthCtx := context.Background()
	wrongCtx := metadata.NewOutgoingContext(unauthCtx, metadata.Pairs("authorization", "Bearer wrong-token-0123456789abcdef"))

	for _, tc := range []struct {
		name string
		call func(context.Context) error
	}{
		{
			name: "CreatePool",
			call: func(ctx context.Context) error {
				_, err := client.CreatePool(ctx, &pb.CreatePoolRequest{ConnectionString: "projects/p/instances/i/databases/d"})
				return err
			},
		},
		{
			name: "CreateConnection",
			call: func(ctx context.Context) error {
				_, err := client.CreateConnection(ctx, &pb.CreateConnectionRequest{Pool: &pb.Pool{Id: 1}})
				return err
			},
		},
		{
			name: "Execute",
			call: func(ctx context.Context) error {
				_, err := client.Execute(ctx, &pb.ExecuteRequest{
					Connection:        &pb.Connection{Pool: &pb.Pool{Id: 1}, Id: 2},
					ExecuteSqlRequest: &sppb.ExecuteSqlRequest{Sql: "SELECT 1"},
				})
				return err
			},
		},
		{
			name: "WriteMutations",
			call: func(ctx context.Context) error {
				_, err := client.WriteMutations(ctx, &pb.WriteMutationsRequest{
					Connection: &pb.Connection{Pool: &pb.Pool{Id: 1}, Id: 2},
					Mutations:  &sppb.BatchWriteRequest_MutationGroup{},
				})
				return err
			},
		},
		{
			name: "ExecuteStreaming",
			call: func(ctx context.Context) error {
				stream, err := client.ExecuteStreaming(ctx, &pb.ExecuteRequest{
					Connection:        &pb.Connection{Pool: &pb.Pool{Id: 1}, Id: 2},
					ExecuteSqlRequest: &sppb.ExecuteSqlRequest{Sql: "SELECT 1"},
				})
				if err != nil {
					return err
				}
				_, err = stream.Recv()
				return err
			},
		},
		{
			name: "ContinueStreaming",
			call: func(ctx context.Context) error {
				stream, err := client.ContinueStreaming(ctx, &pb.ContinueStreamingRequest{
					Rows: &pb.Rows{Connection: &pb.Connection{Pool: &pb.Pool{Id: 1}, Id: 2}, Id: 3},
				})
				if err != nil {
					return err
				}
				_, err = stream.Recv()
				return err
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if g, w := status.Code(tc.call(unauthCtx)), codes.Unauthenticated; g != w {
				t.Errorf("%s without metadata status mismatch\nGot:  %v\nWant: %v", tc.name, g, w)
			}
			if g, w := status.Code(tc.call(wrongCtx)), codes.Unauthenticated; g != w {
				t.Errorf("%s with wrong token status mismatch\nGot:  %v\nWant: %v", tc.name, g, w)
			}
		})
	}
}

func TestCreateServerWithOptions_BearerAuthStream(t *testing.T) {
	t.Parallel()

	const expectedToken = "0123456789abcdef0123456789abcdef"
	client, cleanup := startAuthenticatedTestServer(t, expectedToken)
	defer cleanup()

	tests := []struct {
		name     string
		md       metadata.MD
		wantCode codes.Code
	}{
		{name: "missing metadata", md: nil, wantCode: codes.Unauthenticated},
		{name: "wrong scheme", md: metadata.Pairs("authorization", "Basic "+expectedToken), wantCode: codes.Unauthenticated},
		{name: "wrong token", md: metadata.Pairs("authorization", "Bearer wrong-token-0123456789abcdef"), wantCode: codes.Unauthenticated},
		{name: "valid bearer token", md: metadata.Pairs("authorization", "Bearer "+expectedToken), wantCode: codes.OK},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			if tc.md != nil {
				ctx = metadata.NewOutgoingContext(ctx, tc.md)
			}
			stream, err := client.ConnectionStream(ctx)
			if err != nil {
				if g, w := status.Code(err), tc.wantCode; g != w {
					t.Fatalf("ConnectionStream open status code mismatch\nGot:  %v\nWant: %v", g, w)
				}
				return
			}
			// Send an empty request: if authenticated, the handler returns codes.Unimplemented;
			// if unauthenticated, the stream interceptor rejects with codes.Unauthenticated.
			_ = stream.Send(&pb.ConnectionStreamRequest{})
			_ = stream.CloseSend()
			_, recvErr := stream.Recv()
			wantCode := tc.wantCode
			if wantCode == codes.OK {
				wantCode = codes.Unimplemented
			}
			if g, w := status.Code(recvErr), wantCode; g != w {
				t.Errorf("ConnectionStream status code mismatch\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}
