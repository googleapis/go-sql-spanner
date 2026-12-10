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

func TestBeginTx(t *testing.T) {
	t.Parallel()

	db, server, teardown := setupTestDBConnection(t)
	defer teardown()
	ctx := context.Background()

	tx, _ := db.BeginTx(ctx, &sql.TxOptions{})
	_, _ = tx.ExecContext(ctx, testutil.UpdateBarSetFoo)
	_ = tx.Rollback()

	requests := server.TestSpanner.DrainRequestsFromServer()
	beginRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.BeginTransactionRequest{}))
	if g, w := len(beginRequests), 0; g != w {
		t.Fatalf("begin requests count mismatch\n Got: %v\nWant: %v", g, w)
	}
	executeRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.ExecuteSqlRequest{}))
	if g, w := len(executeRequests), 1; g != w {
		t.Fatalf("execute requests count mismatch\n Got: %v\nWant: %v", g, w)
	}
	request := executeRequests[0].(*spannerpb.ExecuteSqlRequest)
	if request.GetTransaction() == nil || request.GetTransaction().GetBegin() == nil {
		t.Fatal("missing begin transaction on ExecuteSqlRequest")
	}
	if g, w := request.GetTransaction().GetBegin().GetIsolationLevel(), spannerpb.TransactionOptions_ISOLATION_LEVEL_UNSPECIFIED; g != w {
		t.Fatalf("begin isolation level mismatch\n Got: %v\nWant: %v", g, w)
	}
}

func TestTwoTransactionsOnOneConn(t *testing.T) {
	t.Parallel()

	db, _, teardown := setupTestDBConnection(t)
	defer teardown()
	ctx := context.Background()

	c, _ := db.Conn(ctx)
	tx1, err := c.BeginTx(ctx, &sql.TxOptions{})
	defer func() { _ = tx1.Rollback() }()
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.BeginTx(ctx, &sql.TxOptions{})
	if g, w := spanner.ErrCode(err), codes.FailedPrecondition; g != w {
		t.Fatalf("BeginTx error code mismatch\n Got: %v\nWant: %v", g, w)
	}
}

func TestEmptyTransaction(t *testing.T) {
	t.Parallel()

	db, server, teardown := setupTestDBConnection(t)
	defer teardown()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	db.SetMaxOpenConns(1)

	c, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer silentClose(c)
	// Run twice to ensure that there is no connection leak.
	for range 2 {
		tx, err := c.BeginTx(ctx, &sql.TxOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}

		// An empty transaction should be a no-op and not lead to any requests being sent to Spanner.
		requests := server.TestSpanner.DrainRequestsFromServer()
		beginRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.BeginTransactionRequest{}))
		if g, w := len(beginRequests), 0; g != w {
			t.Fatalf("begin requests count mismatch\n Got: %v\nWant: %v", g, w)
		}
		commitRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.CommitRequest{}))
		if g, w := len(commitRequests), 0; g != w {
			t.Fatalf("commit requests count mismatch\n Got: %v\nWant: %v", g, w)
		}
	}
}

func TestEmptyTransactionUsingSql(t *testing.T) {
	t.Parallel()

	db, server, teardown := setupTestDBConnection(t)
	defer teardown()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	db.SetMaxOpenConns(1)

	c, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer silentClose(c)
	// Run twice to ensure that there is no connection leak.
	for range 2 {
		if _, err := c.ExecContext(ctx, "begin"); err != nil {
			t.Fatal(err)
		}
		if _, err := c.ExecContext(ctx, "commit"); err != nil {
			t.Fatal(err)
		}

		// An empty transaction should be a no-op and not lead to any requests being sent to Spanner.
		requests := server.TestSpanner.DrainRequestsFromServer()
		beginRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.BeginTransactionRequest{}))
		if g, w := len(beginRequests), 0; g != w {
			t.Fatalf("begin requests count mismatch\n Got: %v\nWant: %v", g, w)
		}
		commitRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.CommitRequest{}))
		if g, w := len(commitRequests), 0; g != w {
			t.Fatalf("commit requests count mismatch\n Got: %v\nWant: %v", g, w)
		}
	}
}

func TestTwoQueriesOnOneConn(t *testing.T) {
	t.Parallel()

	db, _, teardown := setupTestDBConnection(t)
	defer teardown()
	ctx := context.Background()

	c, _ := db.Conn(ctx)
	defer silentClose(c)

	for range 2 {
		r, err := c.QueryContext(context.Background(), testutil.SelectFooFromBar)
		if err != nil {
			t.Fatal(err)
		}
		_ = r.Next()
		defer silentClose(r)
	}
}

func TestExplicitBeginTx(t *testing.T) {
	t.Parallel()

	db, server, teardown := setupTestDBConnectionWithConnectorConfig(t, ConnectorConfig{
		Project:  "p",
		Instance: "i",
		Database: "d",

		BeginTransactionOption: spanner.ExplicitBeginTransaction,
	})
	defer teardown()
	ctx := context.Background()

	for _, readOnly := range []bool{true, false} {
		tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: readOnly})
		if err != nil {
			t.Fatal(err)
		}
		res, err := tx.QueryContext(ctx, testutil.SelectFooFromBar)
		if err != nil {
			t.Fatal(err)
		}
		for res.Next() {
		}
		if err := res.Err(); err != nil {
			t.Fatal(err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}

		requests := server.TestSpanner.DrainRequestsFromServer()
		beginRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.BeginTransactionRequest{}))
		if g, w := len(beginRequests), 1; g != w {
			t.Fatalf("begin requests count mismatch\n Got: %v\nWant: %v", g, w)
		}
		executeRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.ExecuteSqlRequest{}))
		if g, w := len(executeRequests), 1; g != w {
			t.Fatalf("execute requests count mismatch\n Got: %v\nWant: %v", g, w)
		}
		request := executeRequests[0].(*spannerpb.ExecuteSqlRequest)
		if request.GetTransaction() == nil || request.GetTransaction().GetId() == nil {
			t.Fatal("missing transaction id on ExecuteSqlRequest")
		}
	}
}

func TestExecuteBegin(t *testing.T) {
	t.Parallel()

	db, server, teardown := setupTestDBConnection(t)
	defer teardown()
	ctx := context.Background()

	for _, end := range []string{"rollback", "commit"} {
		c, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.ExecContext(ctx, "begin transaction"); err != nil {
			t.Fatal(err)
		}
		if _, err := c.ExecContext(ctx, testutil.UpdateBarSetFoo); err != nil {
			t.Fatal(err)
		}
		if _, err := c.ExecContext(ctx, end); err != nil {
			t.Fatal(err)
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}

		requests := server.TestSpanner.DrainRequestsFromServer()
		beginRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.BeginTransactionRequest{}))
		if g, w := len(beginRequests), 0; g != w {
			t.Fatalf("begin requests count mismatch\n Got: %v\nWant: %v", g, w)
		}
		executeRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.ExecuteSqlRequest{}))
		if g, w := len(executeRequests), 1; g != w {
			t.Fatalf("execute requests count mismatch\n Got: %v\nWant: %v", g, w)
		}
		request := executeRequests[0].(*spannerpb.ExecuteSqlRequest)
		if request.GetTransaction() == nil || request.GetTransaction().GetBegin() == nil {
			t.Fatal("missing begin transaction on ExecuteSqlRequest")
		}
		commitRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.CommitRequest{}))
		rollbackRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.RollbackRequest{}))
		if end == "commit" {
			if g, w := len(commitRequests), 1; g != w {
				t.Fatalf("commit requests count mismatch\n Got: %v\nWant: %v", g, w)
			}
		} else if end == "rollback" {
			if g, w := len(rollbackRequests), 1; g != w {
				t.Fatalf("rollback requests count mismatch\n Got: %v\nWant: %v", g, w)
			}
		}
	}
}

func TestEndTransactionWithoutBegin(t *testing.T) {
	t.Parallel()

	db, _, teardown := setupTestDBConnection(t)
	defer teardown()
	ctx := context.Background()

	for _, end := range []string{"rollback", "commit"} {
		c, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		_, err = c.ExecContext(ctx, end)
		if g, w := spanner.ErrCode(err), codes.FailedPrecondition; g != w {
			t.Fatalf("error code mismatch\n Got: %v\nWant: %v", g, w)
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestBeginTxWithIsolationLevel(t *testing.T) {
	t.Parallel()

	db, server, teardown := setupTestDBConnection(t)
	defer teardown()
	ctx := context.Background()

	for _, level := range []sql.IsolationLevel{
		sql.LevelDefault,
		sql.LevelSnapshot,
		sql.LevelRepeatableRead,
		sql.LevelSerializable,
	} {
		originalLevel := level
		for _, disableRetryAborts := range []bool{true, false} {
			if disableRetryAborts {
				level = WithDisableRetryAborts(originalLevel)
			} else {
				level = originalLevel
			}
			tx, _ := db.BeginTx(ctx, &sql.TxOptions{
				Isolation: level,
			})
			_, _ = tx.ExecContext(ctx, testutil.UpdateBarSetFoo)
			_ = tx.Rollback()

			requests := server.TestSpanner.DrainRequestsFromServer()
			beginRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.BeginTransactionRequest{}))
			if g, w := len(beginRequests), 0; g != w {
				t.Fatalf("begin requests count mismatch\n Got: %v\nWant: %v", g, w)
			}
			executeRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.ExecuteSqlRequest{}))
			if g, w := len(executeRequests), 1; g != w {
				t.Fatalf("execute requests count mismatch\n Got: %v\nWant: %v", g, w)
			}
			request := executeRequests[0].(*spannerpb.ExecuteSqlRequest)
			if request.GetTransaction() == nil || request.GetTransaction().GetBegin() == nil {
				t.Fatalf("execute request does not have a begin transaction")
			}
			wantIsolationLevel, _ := toProtoIsolationLevel(originalLevel)
			if g, w := request.GetTransaction().GetBegin().GetIsolationLevel(), wantIsolationLevel; g != w {
				t.Fatalf("begin isolation level mismatch\n Got: %v\nWant: %v", g, w)
			}
		}
	}
}

func TestBeginTxWithInvalidIsolationLevel(t *testing.T) {
	t.Parallel()

	db, _, teardown := setupTestDBConnection(t)
	defer teardown()
	ctx := context.Background()

	for _, level := range []sql.IsolationLevel{
		sql.LevelReadUncommitted,
		sql.LevelReadCommitted,
		sql.LevelWriteCommitted,
		sql.LevelLinearizable,
	} {
		originalLevel := level
		for _, disableRetryAborts := range []bool{true, false} {
			if disableRetryAborts {
				level = WithDisableRetryAborts(originalLevel)
			} else {
				level = originalLevel
			}
			_, err := db.BeginTx(ctx, &sql.TxOptions{
				Isolation: level,
			})
			if err == nil {
				t.Fatalf("BeginTx should have failed with invalid isolation level: %v", level)
			}
		}
	}
}

func TestDefaultIsolationLevel(t *testing.T) {
	t.Parallel()

	for _, level := range []sql.IsolationLevel{
		sql.LevelDefault,
		sql.LevelSnapshot,
		sql.LevelRepeatableRead,
		sql.LevelSerializable,
	} {
		db, server, teardown := setupTestDBConnectionWithParams(t, fmt.Sprintf("isolationLevel=%v", level))
		defer teardown()
		ctx := context.Background()

		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := conn.Raw(func(driverConn interface{}) error {
			spannerConn, ok := driverConn.(SpannerConn)
			if !ok {
				return fmt.Errorf("expected spanner conn, got %T", driverConn)
			}
			if spannerConn.IsolationLevel() != level {
				return fmt.Errorf("expected isolation level %v, got %v", level, spannerConn.IsolationLevel())
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}

		originalLevel := level
		for _, disableRetryAborts := range []bool{true, false} {
			if disableRetryAborts {
				level = WithDisableRetryAborts(originalLevel)
			} else {
				level = originalLevel
			}
			// Note: No isolation level is passed in here, so it will use the default.
			tx, _ := db.BeginTx(ctx, &sql.TxOptions{})
			_, _ = tx.ExecContext(ctx, testutil.UpdateBarSetFoo)
			_ = tx.Rollback()

			requests := server.TestSpanner.DrainRequestsFromServer()
			beginRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.BeginTransactionRequest{}))
			if g, w := len(beginRequests), 0; g != w {
				t.Fatalf("begin requests count mismatch\n Got: %v\nWant: %v", g, w)
			}
			executeRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.ExecuteSqlRequest{}))
			if g, w := len(executeRequests), 1; g != w {
				t.Fatalf("execute requests count mismatch\n Got: %v\nWant: %v", g, w)
			}
			request := executeRequests[0].(*spannerpb.ExecuteSqlRequest)
			if request.GetTransaction() == nil || request.GetTransaction().GetBegin() == nil {
				t.Fatalf("ExecuteSqlRequest should have a Begin transaction")
			}
			wantIsolationLevel, _ := toProtoIsolationLevel(originalLevel)
			if g, w := request.GetTransaction().GetBegin().GetIsolationLevel(), wantIsolationLevel; g != w {
				t.Fatalf("begin isolation level mismatch\n Got: %v\nWant: %v", g, w)
			}
		}
	}
}

func TestSetIsolationLevel(t *testing.T) {
	t.Parallel()

	db, _, teardown := setupTestDBConnection(t)
	defer teardown()
	ctx := context.Background()

	// Repeat twice to ensure that the state is reset after closing the connection.
	for i := 0; i < 2; i++ {
		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var level sql.IsolationLevel
		_ = conn.Raw(func(driverConn interface{}) error {
			level = driverConn.(SpannerConn).IsolationLevel()
			return nil
		})
		if g, w := level, sql.LevelDefault; g != w {
			t.Fatalf("isolation level mismatch\n Got: %v\nWant: %v", g, w)
		}
		_ = conn.Raw(func(driverConn interface{}) error {
			return driverConn.(SpannerConn).SetIsolationLevel(sql.LevelSnapshot)
		})
		_ = conn.Raw(func(driverConn interface{}) error {
			level = driverConn.(SpannerConn).IsolationLevel()
			return nil
		})
		if g, w := level, sql.LevelSnapshot; g != w {
			t.Fatalf("isolation level mismatch\n Got: %v\nWant: %v", g, w)
		}
		_ = conn.Close()
	}
}

func TestIsolationLevelAutoCommit(t *testing.T) {
	t.Parallel()

	db, server, teardown := setupTestDBConnection(t)
	defer teardown()
	ctx := context.Background()

	for _, level := range []sql.IsolationLevel{
		sql.LevelDefault,
		sql.LevelSnapshot,
		sql.LevelRepeatableRead,
		sql.LevelSerializable,
	} {
		spannerLevel, _ := toProtoIsolationLevel(level)
		_, _ = db.ExecContext(ctx, testutil.UpdateBarSetFoo, ExecOptions{TransactionOptions: spanner.TransactionOptions{
			IsolationLevel: spannerLevel,
		}})

		requests := server.TestSpanner.DrainRequestsFromServer()
		executeRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.ExecuteSqlRequest{}))
		if g, w := len(executeRequests), 1; g != w {
			t.Fatalf("execute requests count mismatch\n Got: %v\nWant: %v", g, w)
		}
		request := executeRequests[0].(*spannerpb.ExecuteSqlRequest)
		wantIsolationLevel, _ := toProtoIsolationLevel(level)
		if g, w := request.Transaction.GetBegin().GetIsolationLevel(), wantIsolationLevel; g != w {
			t.Fatalf("begin isolation level mismatch\n Got: %v\nWant: %v", g, w)
		}
	}
}

func TestDefaultReadLockMode(t *testing.T) {
	t.Parallel()

	for mode, name := range spannerpb.TransactionOptions_ReadWrite_ReadLockMode_name {
		readLockMode := spannerpb.TransactionOptions_ReadWrite_ReadLockMode(mode)
		db, server, teardown := setupTestDBConnectionWithParams(t, fmt.Sprintf("read_lock_mode=%v", name))
		defer teardown()
		ctx := context.Background()

		c, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Raw(func(driverConn interface{}) error {
			spannerConn, ok := driverConn.(*conn)
			if !ok {
				return fmt.Errorf("expected spanner conn, got %T", driverConn)
			}
			if spannerConn.ReadLockMode() != readLockMode {
				return fmt.Errorf("expected read lock mode %v, got %v", readLockMode, spannerConn.ReadLockMode())
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}

		tx, _ := db.BeginTx(ctx, &sql.TxOptions{})
		_, _ = tx.ExecContext(ctx, testutil.UpdateBarSetFoo)
		_ = tx.Rollback()

		requests := server.TestSpanner.DrainRequestsFromServer()
		beginRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.BeginTransactionRequest{}))
		if g, w := len(beginRequests), 0; g != w {
			t.Fatalf("begin requests count mismatch\n Got: %v\nWant: %v", g, w)
		}
		executeRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.ExecuteSqlRequest{}))
		if g, w := len(executeRequests), 1; g != w {
			t.Fatalf("execute requests count mismatch\n Got: %v\nWant: %v", g, w)
		}
		request := executeRequests[0].(*spannerpb.ExecuteSqlRequest)
		if request.GetTransaction() == nil || request.GetTransaction().GetBegin() == nil {
			t.Fatalf("ExecuteSqlRequest should have a Begin transaction")
		}
		if g, w := request.GetTransaction().GetBegin().GetReadWrite().GetReadLockMode(), readLockMode; g != w {
			t.Fatalf("begin read lock mode mismatch\n Got: %v\nWant: %v", g, w)
		}
	}
}

func TestSetReadLockMode(t *testing.T) {
	t.Parallel()

	db, _, teardown := setupTestDBConnection(t)
	defer teardown()
	ctx := context.Background()

	// Repeat twice to ensure that the state is reset after closing the connection.
	for i := 0; i < 2; i++ {
		c, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var readLockMode spannerpb.TransactionOptions_ReadWrite_ReadLockMode
		_ = c.Raw(func(driverConn interface{}) error {
			readLockMode = driverConn.(*conn).ReadLockMode()
			return nil
		})
		if g, w := readLockMode, spannerpb.TransactionOptions_ReadWrite_READ_LOCK_MODE_UNSPECIFIED; g != w {
			t.Fatalf("read lock mode mismatch\n Got: %v\nWant: %v", g, w)
		}
		_ = c.Raw(func(driverConn interface{}) error {
			return driverConn.(SpannerConn).SetReadLockMode(spannerpb.TransactionOptions_ReadWrite_OPTIMISTIC)
		})
		_ = c.Raw(func(driverConn interface{}) error {
			readLockMode = driverConn.(SpannerConn).ReadLockMode()
			return nil
		})
		if g, w := readLockMode, spannerpb.TransactionOptions_ReadWrite_OPTIMISTIC; g != w {
			t.Fatalf("read lock mode mismatch\n Got: %v\nWant: %v", g, w)
		}
		_ = c.Close()
	}
}

func TestReadLockModeAutoCommit(t *testing.T) {
	t.Parallel()

	db, server, teardown := setupTestDBConnection(t)
	defer teardown()
	ctx := context.Background()

	for mode := range spannerpb.TransactionOptions_ReadWrite_ReadLockMode_name {
		readLockMode := spannerpb.TransactionOptions_ReadWrite_ReadLockMode(mode)
		_, _ = db.ExecContext(ctx, testutil.UpdateBarSetFoo, ExecOptions{TransactionOptions: spanner.TransactionOptions{
			ReadLockMode: readLockMode,
		}})

		requests := server.TestSpanner.DrainRequestsFromServer()
		executeRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.ExecuteSqlRequest{}))
		if g, w := len(executeRequests), 1; g != w {
			t.Fatalf("execute requests count mismatch\n Got: %v\nWant: %v", g, w)
		}
		request := executeRequests[0].(*spannerpb.ExecuteSqlRequest)
		if g, w := request.Transaction.GetBegin().GetReadWrite().GetReadLockMode(), readLockMode; g != w {
			t.Fatalf("begin read lock mode mismatch\n Got: %v\nWant: %v", g, w)
		}
	}
}

func TestSetLocalReadLockMode(t *testing.T) {
	t.Parallel()

	db, server, teardown := setupTestDBConnection(t)
	// Make sure we only have one connection in the pool.
	db.SetMaxOpenConns(1)
	defer teardown()
	ctx := context.Background()

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, "set local read_lock_mode='optimistic'"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, testutil.UpdateBarSetFoo); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	requests := server.TestSpanner.DrainRequestsFromServer()
	beginRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.BeginTransactionRequest{}))
	if g, w := len(beginRequests), 0; g != w {
		t.Fatalf("begin requests count mismatch\n Got: %v\nWant: %v", g, w)
	}
	executeRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.ExecuteSqlRequest{}))
	if g, w := len(executeRequests), 1; g != w {
		t.Fatalf("execute requests count mismatch\n Got: %v\nWant: %v", g, w)
	}
	request := executeRequests[0].(*spannerpb.ExecuteSqlRequest)
	if request.GetTransaction() == nil || request.GetTransaction().GetBegin() == nil {
		t.Fatalf("ExecuteSqlRequest should have a Begin transaction")
	}
	if g, w := request.GetTransaction().GetBegin().GetReadWrite().GetReadLockMode(), spannerpb.TransactionOptions_ReadWrite_OPTIMISTIC; g != w {
		t.Fatalf("begin read lock mode mismatch\n Got: %v\nWant: %v", g, w)
	}

	// Execute another transaction without a specific read lock mode. This should then use the default.
	tx, err = db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, testutil.UpdateBarSetFoo); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	requests = server.TestSpanner.DrainRequestsFromServer()
	beginRequests = testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.BeginTransactionRequest{}))
	if g, w := len(beginRequests), 0; g != w {
		t.Fatalf("begin requests count mismatch\n Got: %v\nWant: %v", g, w)
	}
	executeRequests = testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.ExecuteSqlRequest{}))
	if g, w := len(executeRequests), 1; g != w {
		t.Fatalf("execute requests count mismatch\n Got: %v\nWant: %v", g, w)
	}
	request = executeRequests[0].(*spannerpb.ExecuteSqlRequest)
	if request.GetTransaction() == nil || request.GetTransaction().GetBegin() == nil {
		t.Fatalf("ExecuteSqlRequest should have a Begin transaction")
	}
	if g, w := request.GetTransaction().GetBegin().GetReadWrite().GetReadLockMode(), spannerpb.TransactionOptions_ReadWrite_READ_LOCK_MODE_UNSPECIFIED; g != w {
		t.Fatalf("begin read lock mode mismatch\n Got: %v\nWant: %v", g, w)
	}
}

func TestTimestampBound(t *testing.T) {
	t.Parallel()

	db, server, teardown := setupTestDBConnection(t)
	defer teardown()
	ctx := context.Background()

	staleness := spanner.MaxStaleness(10 * time.Second)
	row := db.QueryRowContext(ctx, testutil.SelectFooFromBar, ExecOptions{TimestampBound: &staleness})
	if row.Err() != nil {
		t.Fatal(row.Err())
	}
	var val int64
	if err := row.Scan(&val); err != nil {
		t.Fatal(err)
	}

	requests := server.TestSpanner.DrainRequestsFromServer()
	executeRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.ExecuteSqlRequest{}))
	if g, w := len(executeRequests), 1; g != w {
		t.Fatalf("execute requests count mismatch\n Got: %v\nWant: %v", g, w)
	}
	request := executeRequests[0].(*spannerpb.ExecuteSqlRequest)
	if g, w := request.Transaction.GetSingleUse().GetReadOnly().GetMaxStaleness().GetSeconds(), int64(10); g != w {
		t.Fatalf("read staleness mismatch\n Got: %v\nWant: %v", g, w)
	}
}

func TestCreateDatabase(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, server, teardown := setupTestDBConnection(t)
	defer teardown()

	var expectedResponse = &databasepb.Database{}
	anyMsg, _ := anypb.New(expectedResponse)
	server.TestDatabaseAdmin.SetResps([]proto.Message{
		&longrunningpb.Operation{
			Done:   true,
			Result: &longrunningpb.Operation_Response{Response: anyMsg},
			Name:   "test-operation",
		},
	})

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer silentClose(conn)

	if _, err = conn.ExecContext(ctx, "create database `foo`"); err != nil {
		t.Fatalf("failed to execute CREATE DATABASE: %v", err)
	}

	requests := server.TestDatabaseAdmin.Reqs()
	if g, w := len(requests), 1; g != w {
		t.Fatalf("requests count mismatch\nGot: %v\nWant: %v", g, w)
	}
	if req, ok := requests[0].(*databasepb.CreateDatabaseRequest); ok {
		if g, w := req.Parent, "projects/p/instances/i"; g != w {
			t.Fatalf("parent mismatch\n Got: %v\nWant: %v", g, w)
		}
	} else {
		t.Fatalf("request type mismatch, got %v", requests[0])
	}
}

func TestCreateDatabaseWithDialect(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, server, teardown := setupTestDBConnection(t)
	defer teardown()

	var expectedResponse = &databasepb.Database{}
	anyMsg, _ := anypb.New(expectedResponse)
	server.TestDatabaseAdmin.SetResps([]proto.Message{
		&longrunningpb.Operation{
			Done:   true,
			Result: &longrunningpb.Operation_Response{Response: anyMsg},
			Name:   "test-operation",
		},
	})

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer silentClose(conn)

	if _, err := conn.ExecContext(ctx, "set dialect = 'postgresql'"); err != nil {
		t.Fatalf("failed to set dialect: %v", err)
	}
	if _, err = conn.ExecContext(ctx, `create database "foo"`); err != nil {
		t.Fatalf("failed to execute CREATE DATABASE: %v", err)
	}

	requests := server.TestDatabaseAdmin.Reqs()
	if g, w := len(requests), 1; g != w {
		t.Fatalf("requests count mismatch\nGot: %v\nWant: %v", g, w)
	}
	if req, ok := requests[0].(*databasepb.CreateDatabaseRequest); ok {
		if g, w := req.Parent, "projects/p/instances/i"; g != w {
			t.Fatalf("parent mismatch\n Got: %v\nWant: %v", g, w)
		}
		if g, w := req.CreateStatement, `create database "foo"`; g != w {
			t.Fatalf("CREATE statement mismatch\n Got: %v\nWant: %v", g, w)
		}
		if g, w := req.DatabaseDialect, databasepb.DatabaseDialect_POSTGRESQL; g != w {
			t.Fatalf("dialect mismatch\n Got: %v\nWant: %v", g, w)
		}
	} else {
		t.Fatalf("request type mismatch, got %v", requests[0])
	}
}

func TestCreateDatabaseWithExtraStatements(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, server, teardown := setupTestDBConnection(t)
	defer teardown()

	var expectedResponse = &databasepb.Database{}
	anyMsg, _ := anypb.New(expectedResponse)
	server.TestDatabaseAdmin.SetResps([]proto.Message{
		&longrunningpb.Operation{
			Done:   true,
			Result: &longrunningpb.Operation_Response{Response: anyMsg},
			Name:   "test-operation",
		},
	})

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer silentClose(conn)

	statements := []string{
		"start batch ddl",
		"create database `foo`",
		"create table my_table (id int64 primary key, value string(max))",
		"create index my_index on my_table (value)",
		"run batch",
	}
	for _, stmt := range statements {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("failed to execute %q: %v", stmt, err)
		}
	}

	requests := server.TestDatabaseAdmin.Reqs()
	if g, w := len(requests), 1; g != w {
		t.Fatalf("requests count mismatch\nGot: %v\nWant: %v", g, w)
	}
	if req, ok := requests[0].(*databasepb.CreateDatabaseRequest); ok {
		if g, w := req.Parent, "projects/p/instances/i"; g != w {
			t.Fatalf("parent mismatch\n Got: %v\nWant: %v", g, w)
		}
		if g, w := len(req.ExtraStatements), 2; g != w {
			t.Fatalf("extra statements count mismatch\n Got: %v\nWant: %v", g, w)
		} else {
			wantExtraStatements := []string{
				"create table my_table (id int64 primary key, value string(max))",
				"create index my_index on my_table (value)",
			}
			if !reflect.DeepEqual(req.ExtraStatements, wantExtraStatements) {
				t.Fatalf("extra statements mismatch\n Got: %v\nWant: %v", req.ExtraStatements, wantExtraStatements)
			}
		}
	} else {
		t.Fatalf("request type mismatch, got %v", requests[0])
	}
}

func TestDropDatabase(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, server, teardown := setupTestDBConnection(t)
	defer teardown()

	server.TestDatabaseAdmin.SetResps([]proto.Message{&emptypb.Empty{}})

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer silentClose(conn)

	if _, err = conn.ExecContext(ctx, "drop database foo"); err != nil {
		t.Fatalf("failed to execute DROP DATABASE: %v", err)
	}

	requests := server.TestDatabaseAdmin.Reqs()
	if g, w := len(requests), 1; g != w {
		t.Fatalf("requests count mismatch\nGot: %v\nWant: %v", g, w)
	}
	if req, ok := requests[0].(*databasepb.DropDatabaseRequest); ok {
		if g, w := req.Database, "projects/p/instances/i/databases/foo"; g != w {
			t.Fatalf("database name mismatch\n Got: %v\nWant: %v", g, w)
		}
	} else {
		t.Fatalf("request type mismatch, got %v", requests[0])
	}
}

func TestDDLUsingQueryContext(t *testing.T) {
	t.Parallel()

	db, server, teardown := setupTestDBConnection(t)
	defer teardown()
	var expectedResponse = &emptypb.Empty{}
	anyMsg, _ := anypb.New(expectedResponse)
	server.TestDatabaseAdmin.SetResps([]proto.Message{
		&longrunningpb.Operation{
			Done:   true,
			Result: &longrunningpb.Operation_Response{Response: anyMsg},
			Name:   "test-operation",
		},
	})
	ctx := context.Background()

	// DDL statements should be able to use QueryContext.
	if it, err := db.QueryContext(ctx, "CREATE TABLE Foo (Bar STRING(100))"); err != nil {
		t.Fatal(err)
	} else {
		if it.Next() {
			t.Fatalf("DDL should not return any rows")
		}
	}
}

func TestDDLUsingQueryContextInReadOnlyTx(t *testing.T) {
	t.Parallel()

	db, _, teardown := setupTestDBConnection(t)
	defer teardown()
	ctx := context.Background()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()

	// DDL statements should not use the query context in a read-only transaction.
	_, err = tx.QueryContext(ctx, "CREATE TABLE Foo (Bar STRING(100))")
	if err == nil {
		t.Fatal("expected error for DDL statement using QueryContext in read-only transaction, got nil")
	}
	if g, w := err.Error(), `spanner: code = "FailedPrecondition", desc = "cannot execute DDL as part of a transaction"`; g != w {
		t.Fatalf("error mismatch\n Got: %v\nWant: %v", g, w)
	}
}

func TestDDLUsingQueryContextInReadWriteTransaction(t *testing.T) {
	t.Parallel()

	db, _, teardown := setupTestDBConnection(t)
	defer teardown()
	ctx := context.Background()

	tx, err := db.BeginTx(ctx, &sql.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()

	// DDL statements should not use the query context in a read-write transaction.
	_, err = tx.QueryContext(ctx, "CREATE TABLE Foo (Bar STRING(100))")
	if err == nil {
		t.Fatal("expected error for DDL statement using QueryContext in read-write transaction, got nil")
	}
	if g, w := err.Error(), `spanner: code = "FailedPrecondition", desc = "cannot execute DDL as part of a transaction"`; g != w {
		t.Fatalf("error mismatch\n Got: %v\nWant: %v", g, w)
	}
}

func TestRunDmlBatch(t *testing.T) {
	t.Parallel()

	db, _, teardown := setupTestDBConnection(t)
	defer teardown()
	ctx := context.Background()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer silentClose(conn)
	if err := conn.Raw(func(driverConn interface{}) error {
		spannerConn, _ := driverConn.(SpannerConn)
		return spannerConn.StartBatchDML()
	}); err != nil {
		t.Fatal(err)
	}
	// Buffer two DML statements.
	for range 2 {
		if _, err := conn.ExecContext(ctx, testutil.UpdateBarSetFoo); err != nil {
			t.Fatal(err)
		}
	}
	var res SpannerResult
	if err := conn.Raw(func(driverConn interface{}) (err error) {
		spannerConn, _ := driverConn.(SpannerConn)
		res, err = spannerConn.RunDmlBatch(ctx)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	affected, err := res.BatchRowsAffected()
	if err != nil {
		t.Fatal(err)
	}
	if g, w := affected, []int64{testutil.UpdateBarSetFooRowCount, testutil.UpdateBarSetFooRowCount}; !reflect.DeepEqual(g, w) {
		t.Fatalf("affected mismatch\n Got: %v\nWant: %v", g, w)
	}
}

func TestSetRetryAbortsInternallyInInactiveTransaction(t *testing.T) {
	t.Parallel()

	db, _, teardown := setupTestDBConnection(t)
	defer teardown()
	ctx := context.Background()

	tx, err := db.BeginTx(ctx, &sql.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, "set retry_aborts_internally = false"); err != nil {
		t.Fatal(err)
	}
	_ = tx.Rollback()
}

func TestSetRetryAbortsInternallyInActiveTransaction(t *testing.T) {
	t.Parallel()

	db, _, teardown := setupTestDBConnection(t)
	defer teardown()
	ctx := context.Background()

	tx, err := db.BeginTx(ctx, &sql.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, testutil.UpdateBarSetFoo); err != nil {
		t.Fatal(err)
	}
	// It is (now) allowed to change this value during a transaction, but it won't have an effect on the
	// running transaction.
	if _, err := tx.ExecContext(ctx, "set retry_aborts_internally = false"); err != nil {
		t.Fatal(err)
	}
	_ = tx.Rollback()
}

func TestSetLocalRetryAbortsInternally(t *testing.T) {
	t.Parallel()

	db, server, teardown := setupTestDBConnection(t)
	defer teardown()
	ctx := context.Background()

	tx, err := db.BeginTx(ctx, &sql.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, "set local retry_aborts_internally = false"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, testutil.UpdateBarSetFoo); err != nil {
		t.Fatal(err)
	}
	// Instruct the mock server to return Aborted when Commit is called.
	// This should cause the transaction to fail, and as internal retries have been
	// disabled, it should not be retried.
	server.TestSpanner.PutExecutionTime(testutil.MethodCommitTransaction, testutil.SimulatedExecutionTime{
		Errors: []error{status.Error(codes.Aborted, "Aborted")},
	})
	err = tx.Commit()
	if g, w := spanner.ErrCode(err), codes.Aborted; g != w {
		t.Fatalf("error mismatch\n Got: %v\nWant: %v", g, w)
	}
}

func TestSetAutocommitDMLMode(t *testing.T) {
	t.Parallel()

	for _, tp := range []connectionstate.Type{connectionstate.TypeTransactional, connectionstate.TypeNonTransactional} {
		db, _, teardown := setupTestDBConnectionWithConnectorConfig(t, ConnectorConfig{
			Project:             "p",
			Instance:            "i",
			Database:            "d",
			ConnectionStateType: tp,
		})
		defer teardown()

		conn, err := db.Conn(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }()

		_ = conn.Raw(func(driverConn interface{}) error {
			c, _ := driverConn.(SpannerConn)
			if g, w := c.AutocommitDMLMode(), Transactional; g != w {
				t.Fatalf("initial value mismatch\n Got: %v\nWant: %v", g, w)
			}
			if err := c.SetAutocommitDMLMode(PartitionedNonAtomic); err != nil {
				t.Fatal(err)
			}
			if g, w := c.AutocommitDMLMode(), PartitionedNonAtomic; g != w {
				t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
			}
			return nil
		})

		// Set the value in a transaction and commit.
		tx, err := conn.BeginTx(context.Background(), &sql.TxOptions{})
		if err != nil {
			t.Fatal(err)
		}
		_ = conn.Raw(func(driverConn interface{}) error {
			c, _ := driverConn.(SpannerConn)
			// The value should be the same as before the transaction started.
			if g, w := c.AutocommitDMLMode(), PartitionedNonAtomic; g != w {
				t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
			}
			// Changes in a transaction should be visible in the transaction.
			if err := c.SetAutocommitDMLMode(Transactional); err != nil {
				t.Fatal(err)
			}
			if g, w := c.AutocommitDMLMode(), Transactional; g != w {
				t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
			}
			return nil
		})
		// Committing the transaction should make the change durable (and is a no-op if the connection state type is
		// non-transactional).
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		_ = conn.Raw(func(driverConn interface{}) error {
			c, _ := driverConn.(SpannerConn)
			if g, w := c.AutocommitDMLMode(), Transactional; g != w {
				t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
			}
			return nil
		})

		// Set the value in a transaction and rollback.
		tx, err = conn.BeginTx(context.Background(), &sql.TxOptions{})
		if err != nil {
			t.Fatal(err)
		}
		_ = conn.Raw(func(driverConn interface{}) error {
			c, _ := driverConn.(SpannerConn)
			if err := c.SetAutocommitDMLMode(PartitionedNonAtomic); err != nil {
				t.Fatal(err)
			}
			if g, w := c.AutocommitDMLMode(), PartitionedNonAtomic; g != w {
				t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
			}
			return nil
		})
		// Rolling back the transaction will undo the change if the connection state is transactional.
		// In case of non-transactional state, the rollback does not have an effect, as the state change was persisted
		// directly when SetAutocommitDMLMode was called.
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		_ = conn.Raw(func(driverConn interface{}) error {
			c, _ := driverConn.(SpannerConn)
			var expected AutocommitDMLMode
			if tp == connectionstate.TypeTransactional {
				expected = Transactional
			} else {
				expected = PartitionedNonAtomic
			}
			if g, w := c.AutocommitDMLMode(), expected; g != w {
				t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
			}
			return nil
		})
	}
}

func TestConfigureConnectionProperty(t *testing.T) {
	t.Parallel()

	type config int
	const (
		configConnString config = iota
		configConnectorConfig
		configConnectorConfigAndParams
	)

	for _, cfg := range []config{configConnString, configConnectorConfig, configConnectorConfigAndParams} {
		var db *sql.DB
		var teardown func()
		switch cfg {
		case configConnString:
			db, _, teardown = setupTestDBConnectionWithParams(t, "isolationLevel=repeatable_read")
		case configConnectorConfig:
			db, _, teardown = setupTestDBConnectionWithConnectorConfig(t, ConnectorConfig{
				Project:        "p",
				Instance:       "i",
				Database:       "d",
				IsolationLevel: sql.LevelRepeatableRead,
			})
		case configConnectorConfigAndParams:
			db, _, teardown = setupTestDBConnectionWithConnectorConfig(t, ConnectorConfig{
				Project:        "p",
				Instance:       "i",
				Database:       "d",
				IsolationLevel: sql.LevelSerializable,
				// The configuration in the params (which come from the connection string)
				// take precedence over the configuration in the ConnectorConfig.
				Params: map[string]string{
					"isolation_level": "repeatable_read",
				},
			})
		default:
			t.Fatalf("invalid config: %v", cfg)
		}
		defer teardown()
		// Limit the number of open connections to 1 to ensure that the test re-uses the same connection.
		db.SetMaxOpenConns(1)

		// Repeat twice to ensure that we get a connection that has been reset
		// when getting a fresh connection from the pool
		for range 2 {
			sqlConn, err := db.Conn(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			_ = sqlConn.Raw(func(driverConn interface{}) error {
				c, _ := driverConn.(SpannerConn)
				if g, w := c.IsolationLevel(), sql.LevelRepeatableRead; g != w {
					t.Fatalf("isolation level mismatch\n Got: %v\nWant: %v", g, w)
				}
				if err := c.SetIsolationLevel(sql.LevelSerializable); err != nil {
					t.Fatal(err)
				}
				if g, w := c.IsolationLevel(), sql.LevelSerializable; g != w {
					t.Fatalf("isolation level mismatch\n Got: %v\nWant: %v", g, w)
				}
				// Reset the connection manually (this should also happen automatically when the connection is closed).
				sc := c.(*conn)
				if err := sc.ResetSession(context.Background()); err != nil {
					t.Fatal(err)
				}
				// Verify that the isolation level is reset to the value it had when the connection was created.
				if g, w := c.IsolationLevel(), sql.LevelRepeatableRead; g != w {
					t.Fatalf("isolation level mismatch\n Got: %v\nWant: %v", g, w)
				}
				// Set the isolation level back to serializable in order to ensure that it is also correctly reset
				// when the connection is closed.
				if err := c.SetIsolationLevel(sql.LevelSerializable); err != nil {
					t.Fatal(err)
				}
				return nil
			})
			if err := sqlConn.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestSetAndShowWithExtension(t *testing.T) {
	t.Parallel()

	db, _, teardown := setupTestDBConnection(t)
	defer teardown()
	ctx := context.Background()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()

	// Getting an unknown variable fails, even if it is a variable with an extension.
	if _, err := conn.QueryContext(ctx, "show variable my_extension.my_property"); err == nil {
		t.Fatal("missing expected error")
	}

	// Setting an unknown variable with an extension is allowed.
	if _, err := conn.ExecContext(context.Background(), "set my_extension.my_property='my-value'"); err != nil {
		t.Fatal(err)
	}
	it, err := conn.QueryContext(ctx, "show variable my_extension.my_property")
	if err != nil {
		t.Fatal(err)
	}
	if !it.Next() {
		t.Fatal("expected it.Next to return true")
	}
	var val string
	if err := it.Scan(&val); err != nil {
		t.Fatal(err)
	}
	if g, w := val, "my-value"; g != w {
		t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
	}
	if it.Next() {
		t.Fatal("expected it.Next to return false")
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSetAndShowIsolationLevel(t *testing.T) {
	t.Parallel()

	db, server, teardown := setupTestDBConnection(t)
	defer teardown()
	ctx := context.Background()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()

	// Isolation level should start with 'Serializable' (the resolved database default) when queried via SHOW,
	// while the connection's configured IsolationLevel() remains LevelDefault (ISOLATION_LEVEL_UNSPECIFIED on the wire).
	row := conn.QueryRowContext(ctx, "show variable isolation_level")
	var val string
	if err := row.Scan(&val); err != nil {
		t.Fatal(err)
	}
	if g, w := val, sql.LevelSerializable.String(); g != w {
		t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
	}
	if err := conn.Raw(func(driverConn any) error {
		c := driverConn.(SpannerConn)
		if g, w := c.IsolationLevel(), sql.LevelDefault; g != w {
			return fmt.Errorf("isolation level mismatch\n Got: %v\nWant: %v", g, w)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// We can set the isolation level using a SET statement.
	if _, err := conn.ExecContext(context.Background(), "set isolation_level = 'repeatable_read'"); err != nil {
		t.Fatal(err)
	}
	// The isolation level should now be 'RepeatableRead'.
	row = conn.QueryRowContext(ctx, "show variable isolation_level")
	if err := row.Scan(&val); err != nil {
		t.Fatal(err)
	}
	if g, w := val, sql.LevelRepeatableRead.String(); g != w {
		t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
	}
	// Verify that this is also the value that the connection uses.
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, testutil.UpdateBarSetFoo); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	requests := server.TestSpanner.DrainRequestsFromServer()
	executeRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.ExecuteSqlRequest{}))
	if g, w := len(executeRequests), 1; g != w {
		t.Fatalf("execute requests count mismatch\n Got: %v\nWant: %v", g, w)
	}
	request := executeRequests[0].(*spannerpb.ExecuteSqlRequest)
	wantIsolationLevel, _ := toProtoIsolationLevel(sql.LevelRepeatableRead)
	if g, w := request.Transaction.GetBegin().GetIsolationLevel(), wantIsolationLevel; g != w {
		t.Fatalf("begin isolation level mismatch\n Got: %v\nWant: %v", g, w)
	}
}

func TestSetLocalIsolationLevel(t *testing.T) {
	t.Parallel()

	db, server, teardown := setupTestDBConnection(t)
	defer teardown()
	ctx := context.Background()

	// Start a transaction without specifying the isolation level.
	tx, err := db.BeginTx(ctx, &sql.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	// We can set the isolation level only for this transaction using a SET LOCAL statement.
	if _, err := tx.ExecContext(context.Background(), "set local isolation_level = 'repeatable_read'"); err != nil {
		t.Fatal(err)
	}
	// The isolation level should now be 'RepeatableRead'.
	var val string
	row := tx.QueryRowContext(ctx, "show variable isolation_level")
	if err := row.Scan(&val); err != nil {
		t.Fatal(err)
	}
	if g, w := val, sql.LevelRepeatableRead.String(); g != w {
		t.Fatalf("value mismatch\n Got: %v\nWant: %v", g, w)
	}
	// Verify that the transaction actually uses the isolation level.
	if _, err := tx.ExecContext(ctx, testutil.UpdateBarSetFoo); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	requests := server.TestSpanner.DrainRequestsFromServer()
	executeRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.ExecuteSqlRequest{}))
	if g, w := len(executeRequests), 1; g != w {
		t.Fatalf("execute requests count mismatch\n Got: %v\nWant: %v", g, w)
	}
	request := executeRequests[0].(*spannerpb.ExecuteSqlRequest)
	wantIsolationLevel, _ := toProtoIsolationLevel(sql.LevelRepeatableRead)
	if g, w := request.Transaction.GetBegin().GetIsolationLevel(), wantIsolationLevel; g != w {
		t.Fatalf("begin isolation level mismatch\n Got: %v\nWant: %v", g, w)
	}
}

func TestGenericConnectionState_GoogleSQL(t *testing.T) {
	t.Parallel()

	// Create an initial connection state with an initial value for max_commit_delay.
	db, _, teardown := setupTestDBConnectionWithParamsAndDialect(t, "max_commit_delay=100ms", databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL)
	defer teardown()
	ctx := context.Background()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// Verify that the initial value of max_commit_delay is used.
	verifyConnectionPropertyValue(t, conn, "max_commit_delay", "100ms")
	// Verify that other connection variables have a default value.
	verifyConnectionPropertyValue(t, conn, "auto_batch_dml", false)
	verifyConnectionPropertyValue(t, conn, propertyTransactionDeferrable.Key(), false)

	// Verify that changing a connection variable value outside a transaction works.
	setConnectionPropertyValue(t, conn, "max_commit_delay", "50ms")
	verifyConnectionPropertyValue(t, conn, "max_commit_delay", "50ms")

	// Verify that changing a connection variable in a transaction works and is visible both in the transaction and
	// after the transaction, regardless whether the transaction committed or not. GoogleSQL databases use
	// non-transactional connection state by default.
	for _, commit := range []bool{true, false} {
		tx, err := conn.BeginTx(ctx, &sql.TxOptions{})
		if err != nil {
			t.Fatal(err)
		}
		verifyConnectionPropertyValue(t, conn, "max_commit_delay", "50ms")
		setConnectionPropertyValue(t, conn, "max_commit_delay", "'20ms'")
		verifyConnectionPropertyValue(t, conn, "max_commit_delay", "20ms")
		if commit {
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		} else {
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
		}
		verifyConnectionPropertyValue(t, conn, "max_commit_delay", "20ms")
		// Set the value back to 50ms before the next test.
		setConnectionPropertyValue(t, conn, "max_commit_delay", "50ms")
	}
	// Verify that resetting a connection variable in a transaction works and is visible both in the transaction and
	// after the transaction, regardless whether the transaction committed or not. GoogleSQL databases use
	// non-transactional connection state by default.
	for _, commit := range []bool{true, false} {
		tx, err := conn.BeginTx(ctx, &sql.TxOptions{})
		if err != nil {
			t.Fatal(err)
		}
		verifyConnectionPropertyValue(t, conn, "max_commit_delay", "50ms")
		resetConnectionPropertyValue(t, conn, "max_commit_delay")
		verifyConnectionPropertyValue(t, conn, "max_commit_delay", "100ms")
		if commit {
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		} else {
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
		}
		verifyConnectionPropertyValue(t, conn, "max_commit_delay", "100ms")
		// Set the value back to 50ms before the next test.
		setConnectionPropertyValue(t, conn, "max_commit_delay", "50ms")
	}
	// Verify that setting a connection variable to NULL in a transaction works and is visible both
	// in the transaction and after the transaction, regardless whether the transaction committed or not.
	// GoogleSQL databases use non-transactional connection state by default.
	for _, commit := range []bool{true, false} {
		tx, err := conn.BeginTx(ctx, &sql.TxOptions{})
		if err != nil {
			t.Fatal(err)
		}
		verifyConnectionPropertyValue(t, conn, "max_commit_delay", "50ms")
		setConnectionPropertyValue(t, conn, "max_commit_delay", "null")
		verifyConnectionPropertyValue(t, conn, "max_commit_delay", "")
		if commit {
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		} else {
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
		}
		verifyConnectionPropertyValue(t, conn, "max_commit_delay", "")
		// Set the value back to 50ms before the next test.
		setConnectionPropertyValue(t, conn, "max_commit_delay", "50ms")
	}

	// Verify that RESET sets the value to the original value.
	resetConnectionPropertyValue(t, conn, "max_commit_delay")
	verifyConnectionPropertyValue(t, conn, "max_commit_delay", "100ms")

	// Verify that SET ... = DEFAULT sets the value to the original value.
	setConnectionPropertyValue(t, conn, "max_commit_delay", "50ms")
	setConnectionPropertyValue(t, conn, "max_commit_delay", "default")
	verifyConnectionPropertyValue(t, conn, "max_commit_delay", "100ms")

	// Verify that SET ... = NULL sets the value to the default value for the property.
	setConnectionPropertyValue(t, conn, "max_commit_delay", "null")
	verifyConnectionPropertyValue(t, conn, "max_commit_delay", "")

	// Verify that RESET after setting the value to null sets it back to its original value.
	resetConnectionPropertyValue(t, conn, "max_commit_delay")
	verifyConnectionPropertyValue(t, conn, "max_commit_delay", "100ms")

	// Verify that SET LOCAL is only visible inside the transaction.
	for _, commit := range []bool{true, false} {
		tx, err := conn.BeginTx(ctx, &sql.TxOptions{})
		if err != nil {
			t.Fatal(err)
		}
		setLocalConnectionPropertyValue(t, conn, "max_commit_delay", "'20ms'")
		verifyConnectionPropertyValue(t, conn, "max_commit_delay", "20ms")
		if commit {
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		} else {
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
		}
		verifyConnectionPropertyValue(t, conn, "max_commit_delay", "100ms")
	}

	// Verify that SET LOCAL ... = DEFAULT is only visible inside the transaction.
	for _, commit := range []bool{true, false} {
		setConnectionPropertyValue(t, conn, "max_commit_delay", "10ms")
		tx, err := conn.BeginTx(ctx, &sql.TxOptions{})
		if err != nil {
			t.Fatal(err)
		}
		setLocalConnectionPropertyValue(t, conn, "max_commit_delay", "default")
		verifyConnectionPropertyValue(t, conn, "max_commit_delay", "100ms")
		if commit {
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		} else {
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
		}
		verifyConnectionPropertyValue(t, conn, "max_commit_delay", "10ms")
	}

	// Verify that SET LOCAL ... = NULL is only visible inside the transaction.
	for _, commit := range []bool{true, false} {
		setConnectionPropertyValue(t, conn, "max_commit_delay", "10ms")
		tx, err := conn.BeginTx(ctx, &sql.TxOptions{})
		if err != nil {
			t.Fatal(err)
		}
		setLocalConnectionPropertyValue(t, conn, "max_commit_delay", "null")
		verifyConnectionPropertyValue(t, conn, "max_commit_delay", "")
		if commit {
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		} else {
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
		}
		verifyConnectionPropertyValue(t, conn, "max_commit_delay", "10ms")
	}

	// Verify that showing a non-existing variable always fails.
	verifyShowFails[string](t, conn, "my_property")
	verifyShowFails[string](t, conn, "my_extension.my_property")

	// Verify that setting a non-existing variable is only possible if it has an extension.
	verifySetFails(t, conn, "my_property", "some-value")
	setConnectionPropertyValue(t, conn, "my_extension.my_property", "'some-value'")
	verifyConnectionPropertyValue(t, conn, "my_extension.my_property", "some-value")

	// Resetting a variable that did not exist at startup, removes it from the connection.
	resetConnectionPropertyValue(t, conn, "my_extension.my_property")
	verifyShowFails[string](t, conn, "my_extension.my_property")

	// Verify that SET LOCAL my_extension.my_property = 'some-value' is only visible inside the transaction.
	for _, commit := range []bool{true, false} {
		verifyShowFails[string](t, conn, "my_extension.my_property")
		tx, err := conn.BeginTx(ctx, &sql.TxOptions{})
		if err != nil {
			t.Fatal(err)
		}
		setLocalConnectionPropertyValue(t, conn, "my_extension.my_property", "'some-value'")
		verifyConnectionPropertyValue(t, conn, "my_extension.my_property", "some-value")
		if commit {
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		} else {
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
		}
		verifyShowFails[string](t, conn, "my_extension.my_property")
	}

	// Verify that SET LOCAL my_extension.my_property = default temporarily removes the property from the connection.
	for _, commit := range []bool{true, false} {
		setConnectionPropertyValue(t, conn, "my_extension.my_property", "'some-value'")
		verifyConnectionPropertyValue(t, conn, "my_extension.my_property", "some-value")
		tx, err := conn.BeginTx(ctx, &sql.TxOptions{})
		if err != nil {
			t.Fatal(err)
		}
		// This is the equivalent of RESET my_extension.my_property, however RESET LOCAL ... is not valid syntax.
		// This removes the property from the current transaction.
		setLocalConnectionPropertyValue(t, conn, "my_extension.my_property", "default")
		verifyShowFails[string](t, conn, "my_extension.my_property")
		if commit {
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		} else {
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
		}
		// The connection property should be visible again after the transaction.
		verifyConnectionPropertyValue(t, conn, "my_extension.my_property", "some-value")
	}

	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestGenericConnectionState_PostgreSQL(t *testing.T) {
	t.Parallel()

	// Create an initial connection state with an initial value for max_commit_delay.
	db, _, teardown := setupTestDBConnectionWithParamsAndDialect(t, "max_commit_delay=100ms", databasepb.DatabaseDialect_POSTGRESQL)
	defer teardown()
	ctx := context.Background()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// Verify that the initial value of max_commit_delay is used.
	verifyConnectionPropertyValue(t, conn, "max_commit_delay", "100ms")
	// Verify that other connection variables have a default value.
	verifyConnectionPropertyValue(t, conn, "auto_batch_dml", false)

	// Verify that changing a connection variable value outside a transaction works.
	setConnectionPropertyValue(t, conn, "max_commit_delay", "50ms")
	verifyConnectionPropertyValue(t, conn, "max_commit_delay", "50ms")

	// Verify that changing a connection variable in a transaction works and is visible in the transaction.
	// The change should only be visible after the transaction if the transaction committed,
	// as PostgreSQL uses transactional connection state by default.
	for _, commit := range []bool{true, false} {
		tx, err := conn.BeginTx(ctx, &sql.TxOptions{})
		if err != nil {
			t.Fatal(err)
		}
		verifyConnectionPropertyValue(t, conn, "max_commit_delay", "50ms")
		setConnectionPropertyValue(t, conn, "max_commit_delay", "'20ms'")
		verifyConnectionPropertyValue(t, conn, "max_commit_delay", "20ms")
		if commit {
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		} else {
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
		}
		if commit {
			verifyConnectionPropertyValue(t, conn, "max_commit_delay", "20ms")
			// Set the value back to 50ms before the next test.
			setConnectionPropertyValue(t, conn, "max_commit_delay", "50ms")
		} else {
			verifyConnectionPropertyValue(t, conn, "max_commit_delay", "50ms")
		}
	}
	// Verify that resetting a connection variable in a transaction works and is visible in the transaction.
	// The change should only be visible after the transaction if the transaction committed,
	// as PostgreSQL uses transactional connection state by default.
	for _, commit := range []bool{true, false} {
		tx, err := conn.BeginTx(ctx, &sql.TxOptions{})
		if err != nil {
			t.Fatal(err)
		}
		verifyConnectionPropertyValue(t, conn, "max_commit_delay", "50ms")
		resetConnectionPropertyValue(t, conn, "max_commit_delay")
		verifyConnectionPropertyValue(t, conn, "max_commit_delay", "100ms")
		if commit {
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		} else {
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
		}
		if commit {
			verifyConnectionPropertyValue(t, conn, "max_commit_delay", "100ms")
			// Set the value back to 50ms before the next test.
			setConnectionPropertyValue(t, conn, "max_commit_delay", "50ms")
		} else {
			verifyConnectionPropertyValue(t, conn, "max_commit_delay", "50ms")
		}
	}
	// Verify that setting a connection variable to NULL in a transaction works and is visible in the transaction.
	// The change should only be visible after the transaction if the transaction committed,
	// as PostgreSQL uses transactional connection state by default.
	for _, commit := range []bool{true, false} {
		tx, err := conn.BeginTx(ctx, &sql.TxOptions{})
		if err != nil {
			t.Fatal(err)
		}
		verifyConnectionPropertyValue(t, conn, "max_commit_delay", "50ms")
		setConnectionPropertyValue(t, conn, "max_commit_delay", "null")
		verifyConnectionPropertyValue(t, conn, "max_commit_delay", "")
		if commit {
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		} else {
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
		}
		if commit {
			verifyConnectionPropertyValue(t, conn, "max_commit_delay", "")
			// Set the value back to 50ms before the next test.
			setConnectionPropertyValue(t, conn, "max_commit_delay", "50ms")
		} else {
			verifyConnectionPropertyValue(t, conn, "max_commit_delay", "50ms")
		}
	}

	// Verify that RESET sets the value to the original value.
	resetConnectionPropertyValue(t, conn, "max_commit_delay")
	verifyConnectionPropertyValue(t, conn, "max_commit_delay", "100ms")

	// Verify that SET ... = DEFAULT sets the value to the original value.
	setConnectionPropertyValue(t, conn, "max_commit_delay", "50ms")
	setConnectionPropertyValue(t, conn, "max_commit_delay", "default")
	verifyConnectionPropertyValue(t, conn, "max_commit_delay", "100ms")

	// Verify that SET ... = NULL sets the value to the default value for the property.
	setConnectionPropertyValue(t, conn, "max_commit_delay", "null")
	verifyConnectionPropertyValue(t, conn, "max_commit_delay", "")

	// Verify that RESET after setting the value to null sets it back to its original value.
	resetConnectionPropertyValue(t, conn, "max_commit_delay")
	verifyConnectionPropertyValue(t, conn, "max_commit_delay", "100ms")

	// Verify that SET LOCAL is only visible inside the transaction.
	for _, commit := range []bool{true, false} {
		tx, err := conn.BeginTx(ctx, &sql.TxOptions{})
		if err != nil {
			t.Fatal(err)
		}
		setLocalConnectionPropertyValue(t, conn, "max_commit_delay", "'20ms'")
		verifyConnectionPropertyValue(t, conn, "max_commit_delay", "20ms")
		if commit {
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		} else {
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
		}
		verifyConnectionPropertyValue(t, conn, "max_commit_delay", "100ms")
	}

	// Verify that SET LOCAL ... = DEFAULT is only visible inside the transaction.
	for _, commit := range []bool{true, false} {
		setConnectionPropertyValue(t, conn, "max_commit_delay", "10ms")
		tx, err := conn.BeginTx(ctx, &sql.TxOptions{})
		if err != nil {
			t.Fatal(err)
		}
		setLocalConnectionPropertyValue(t, conn, "max_commit_delay", "default")
		verifyConnectionPropertyValue(t, conn, "max_commit_delay", "100ms")
		if commit {
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		} else {
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
		}
		verifyConnectionPropertyValue(t, conn, "max_commit_delay", "10ms")
	}

	// Verify that SET LOCAL ... = NULL is only visible inside the transaction.
	for _, commit := range []bool{true, false} {
		setConnectionPropertyValue(t, conn, "max_commit_delay", "10ms")
		tx, err := conn.BeginTx(ctx, &sql.TxOptions{})
		if err != nil {
			t.Fatal(err)
		}
		setLocalConnectionPropertyValue(t, conn, "max_commit_delay", "null")
		verifyConnectionPropertyValue(t, conn, "max_commit_delay", "")
		if commit {
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		} else {
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
		}
		verifyConnectionPropertyValue(t, conn, "max_commit_delay", "10ms")
	}

	// Verify that showing a non-existing variable always fails.
	verifyShowFails[string](t, conn, "my_property")
	verifyShowFails[string](t, conn, "my_extension.my_property")

	// Verify that setting a non-existing variable is only possible if it has an extension.
	verifySetFails(t, conn, "my_property", "some-value")
	setConnectionPropertyValue(t, conn, "my_extension.my_property", "'some-value'")
	verifyConnectionPropertyValue(t, conn, "my_extension.my_property", "some-value")

	// Resetting a variable that did not exist at startup, removes it from the connection.
	resetConnectionPropertyValue(t, conn, "my_extension.my_property")
	verifyShowFails[string](t, conn, "my_extension.my_property")

	// Verify that SET LOCAL my_extension.my_property = 'some-value' is only visible inside the transaction.
	for _, commit := range []bool{true, false} {
		verifyShowFails[string](t, conn, "my_extension.my_property")
		tx, err := conn.BeginTx(ctx, &sql.TxOptions{})
		if err != nil {
			t.Fatal(err)
		}
		setLocalConnectionPropertyValue(t, conn, "my_extension.my_property", "'some-value'")
		verifyConnectionPropertyValue(t, conn, "my_extension.my_property", "some-value")
		if commit {
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		} else {
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
		}
		verifyShowFails[string](t, conn, "my_extension.my_property")
	}

	// Verify that SET LOCAL my_extension.my_property = default temporarily removes the property from the connection.
	for _, commit := range []bool{true, false} {
		setConnectionPropertyValue(t, conn, "my_extension.my_property", "'some-value'")
		verifyConnectionPropertyValue(t, conn, "my_extension.my_property", "some-value")
		tx, err := conn.BeginTx(ctx, &sql.TxOptions{})
		if err != nil {
			t.Fatal(err)
		}
		// This is the equivalent of RESET my_extension.my_property, however RESET LOCAL ... is not valid syntax.
		// This removes the property from the current transaction.
		setLocalConnectionPropertyValue(t, conn, "my_extension.my_property", "default")
		verifyShowFails[string](t, conn, "my_extension.my_property")
		if commit {
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		} else {
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
		}
		// The connection property should be visible again after the transaction.
		verifyConnectionPropertyValue(t, conn, "my_extension.my_property", "some-value")
	}

	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestDmlBatchReturnsBatchUpdateCountsOutsideTransaction(t *testing.T) {
	t.Parallel()
	db, _, teardown := setupTestDBConnection(t)
	defer teardown()
	ctx := context.Background()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer silentClose(conn)

	if _, err := conn.ExecContext(ctx, "start batch dml"); err != nil {
		t.Fatal(err)
	}
	_, _ = conn.ExecContext(ctx, testutil.UpdateBarSetFoo)
	_, _ = conn.ExecContext(ctx, testutil.UpdateSingersSetLastName)
	var res SpannerResult
	if err := conn.Raw(func(driverConn interface{}) error {
		spannerConn, _ := driverConn.(SpannerConn)
		res, err = spannerConn.RunDmlBatch(ctx)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	results, err := res.BatchRowsAffected()
	if err != nil {
		t.Fatal(err)
	}
	if g, w := results, []int64{testutil.UpdateBarSetFooRowCount, testutil.UpdateSingersSetLastNameRowCount}; !reflect.DeepEqual(g, w) {
		t.Fatalf("batch affected mismatch\n Got: %v\nWant: %v", g, w)
	}
}

func TestDatabaseDialectProperty_PostgreSQL(t *testing.T) {
	t.Parallel()

	db, _, teardown := setupTestDBConnectionWithParamsAndDialect(t, "", databasepb.DatabaseDialect_POSTGRESQL)
	defer teardown()
	ctx := context.Background()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()

	verifyConnectionPropertyValue(t, conn, "database_dialect", "POSTGRESQL")
	// Verify that 'dialect' property is NOT updated and remains empty/unspecified.
	verifyConnectionPropertyValue(t, conn, "dialect", "")
	verifySetFails(t, conn, "database_dialect", "'GOOGLE_STANDARD_SQL'")
}

func TestDatabaseDialectProperty_GoogleSQL(t *testing.T) {
	t.Parallel()

	db, _, teardown := setupTestDBConnectionWithParamsAndDialect(t, "", databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL)
	defer teardown()
	ctx := context.Background()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()

	verifyConnectionPropertyValue(t, conn, "database_dialect", "GOOGLE_STANDARD_SQL")
	verifySetFails(t, conn, "database_dialect", "'POSTGRESQL'")
}

func verifyConnectionPropertyValue[T comparable](t *testing.T, c *sql.Conn, name string, value T) {
	ctx := context.Background()
	row := c.QueryRowContext(ctx, getShowStatement(c)+name)
	var val T
	if err := row.Scan(&val); err != nil {
		t.Fatal(err)
	}
	if g, w := val, value; g != w {
		t.Fatalf("value mismatch for connection property %q\n Got: %v\nWant: %v", name, g, w)
	}
}

func verifyShowFails[T comparable](t *testing.T, c *sql.Conn, name string) {
	ctx := context.Background()
	row := c.QueryRowContext(ctx, getShowStatement(c)+name)
	var val T
	if err := row.Scan(&val); err == nil {
		t.Fatal("missing expected error")
	}
}

func setConnectionPropertyValue(t *testing.T, conn *sql.Conn, name string, value any) {
	ctx := context.Background()
	if _, err := conn.ExecContext(ctx, fmt.Sprintf("set %s = %s", name, value)); err != nil {
		t.Fatal(err)
	}
}

func verifySetFails(t *testing.T, conn *sql.Conn, name string, value any) {
	ctx := context.Background()
	if _, err := conn.ExecContext(ctx, fmt.Sprintf("set %s = %s", name, value)); err == nil {
		t.Fatal("missing expected error")
	}
}

func setLocalConnectionPropertyValue(t *testing.T, conn *sql.Conn, name string, value any) {
	ctx := context.Background()
	if _, err := conn.ExecContext(ctx, fmt.Sprintf("set local %s = %s", name, value)); err != nil {
		t.Fatal(err)
	}
}

func resetConnectionPropertyValue(t *testing.T, conn *sql.Conn, name string) {
	ctx := context.Background()
	if _, err := conn.ExecContext(ctx, fmt.Sprintf("reset %s", name)); err != nil {
		t.Fatal(err)
	}
}

func getShowStatement(c *sql.Conn) string {
	if getDialect(c) == databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL {
		return "show variable "
	}
	return "show "
}

func getDialect(c *sql.Conn) (dialect databasepb.DatabaseDialect) {
	_ = c.Raw(func(driverConn any) error {
		if sc, ok := driverConn.(SpannerConn); ok {
			dialect = sc.DatabaseDialect()
		}
		return nil
	})
	return
}

func TestPostgreSQLCompatibilityGUCs(t *testing.T) {
	t.Parallel()

	db, _, teardown := setupTestDBConnectionWithParamsAndDialect(t, "", databasepb.DatabaseDialect_POSTGRESQL)
	defer teardown()
	ctx := context.Background()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer silentClose(conn)

	// 1. Verify default values of the PG GUCs can be read
	t.Run("DefaultValues", func(t *testing.T) {
		verifyConnectionPropertyValue(t, conn, "application_name", "")
		verifyConnectionPropertyValue(t, conn, "client_min_messages", "notice")
		verifyConnectionPropertyValue(t, conn, "client_encoding", "UTF8")
		verifyConnectionPropertyValue(t, conn, "timezone", "UTC")
		verifyConnectionPropertyValue(t, conn, "default_transaction_isolation", "serializable")
		verifyConnectionPropertyValue(t, conn, "server_version_num", "140001")
		verifyConnectionPropertyValue(t, conn, "server_version", "14.1")
	})

	// 2. Verify read-write variables can be set
	t.Run("SetReadWrite", func(t *testing.T) {
		setConnectionPropertyValue(t, conn, "application_name", "'my-awesome-app'")
		verifyConnectionPropertyValue(t, conn, "application_name", "my-awesome-app")

		setConnectionPropertyValue(t, conn, "timezone", "'Asia/Kolkata'")
		verifyConnectionPropertyValue(t, conn, "timezone", "Asia/Kolkata")

		setConnectionPropertyValue(t, conn, "client_min_messages", "'warning'")
		verifyConnectionPropertyValue(t, conn, "client_min_messages", "warning")

		setConnectionPropertyValue(t, conn, "default_transaction_isolation", "'serializable'")
		verifyConnectionPropertyValue(t, conn, "default_transaction_isolation", "serializable")

		setConnectionPropertyValue(t, conn, "default_transaction_isolation", "'repeatable_read'")
		verifyConnectionPropertyValue(t, conn, "default_transaction_isolation", "repeatable read")

		setConnectionPropertyValue(t, conn, "default_transaction_isolation", "'repeatable read'")
		verifyConnectionPropertyValue(t, conn, "default_transaction_isolation", "repeatable read")
	})

	// 3. Verify read-only or invalid variables fail to set
	t.Run("SetReadOnlyOrInvalidFails", func(t *testing.T) {
		verifySetFails(t, conn, "default_transaction_isolation", "'read committed'")
		verifySetFails(t, conn, "server_version_num", "'150000'")
	})
}

func TestDatabaseDefaultTransactionIsolation(t *testing.T) {
	t.Parallel()

	for _, dialect := range []databasepb.DatabaseDialect{
		databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL,
		databasepb.DatabaseDialect_POSTGRESQL,
	} {
		for _, dbOption := range []struct {
			name        string
			optionValue string
			want        sql.IsolationLevel
		}{
			{name: "unset", optionValue: "", want: sql.LevelSerializable},
			{name: "serializable", optionValue: "serializable", want: sql.LevelSerializable},
			{name: "repeatable_read", optionValue: "repeatable read", want: sql.LevelRepeatableRead},
		} {
			t.Run(fmt.Sprintf("%s_%s", dialect.String(), dbOption.name), func(t *testing.T) {
				t.Parallel()
				ctx := context.Background()
				server, _, serverTeardown := testutil.NewMockedSpannerInMemTestServer(t)
				defer serverTeardown()
				server.SetupSelectDialectAndIsolationResult(dialect, dbOption.optionValue)
				db, err := sql.Open(
					"spanner",
					fmt.Sprintf("%s/projects/p/instances/i/databases/d?useplaintext=true", server.Address))
				if err != nil {
					t.Fatal(err)
				}
				defer silentClose(db)
				conn, err := db.Conn(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer silentClose(conn)

				// format returns the value that SHOW returns for the given isolation level in this dialect.
				format := func(level sql.IsolationLevel) string {
					if dialect != databasepb.DatabaseDialect_POSTGRESQL {
						return level.String()
					}
					if level == sql.LevelRepeatableRead {
						return "repeatable read"
					}
					return "serializable"
				}
				verifyShow := func(q interface {
					QueryRowContext(context.Context, string, ...any) *sql.Row
				}, statement, want string) {
					t.Helper()
					var val string
					if err := q.QueryRowContext(ctx, statement).Scan(&val); err != nil {
						t.Fatal(err)
					}
					if val != want {
						t.Fatalf("%s mismatch\n Got: %v\nWant: %v", statement, val, want)
					}
				}
				wantDefault := format(dbOption.want)

				// The connection itself keeps LevelDefault, so transactions without an explicit
				// isolation level send ISOLATION_LEVEL_UNSPECIFIED.
				if err := conn.Raw(func(driverConn any) error {
					if g, w := driverConn.(SpannerConn).IsolationLevel(), sql.LevelDefault; g != w {
						return fmt.Errorf("IsolationLevel() mismatch\n Got: %v\nWant: %v", g, w)
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}

				// SHOW returns the database default isolation level.
				verifyShow(conn, "show transaction isolation level", wantDefault)
				verifyShow(conn, getShowStatement(conn)+"isolation_level", wantDefault)
				if dialect == databasepb.DatabaseDialect_POSTGRESQL {
					verifyShow(conn, "show transaction_isolation", wantDefault)
					verifyShow(conn, "show default_transaction_isolation", wantDefault)
				}

				// A read/write transaction without an isolation level sends ISOLATION_LEVEL_UNSPECIFIED.
				tx, err := conn.BeginTx(ctx, &sql.TxOptions{})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := tx.ExecContext(ctx, testutil.UpdateBarSetFoo); err != nil {
					t.Fatal(err)
				}
				if err := tx.Commit(); err != nil {
					t.Fatal(err)
				}
				assertBeginIsolation(t, server, spannerpb.TransactionOptions_ISOLATION_LEVEL_UNSPECIFIED)

				// SET TRANSACTION ISOLATION LEVEL changes the isolation level of the current transaction,
				// but not the default isolation level.
				tx, err = conn.BeginTx(ctx, &sql.TxOptions{})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := tx.ExecContext(ctx, "set transaction isolation level repeatable read"); err != nil {
					t.Fatal(err)
				}
				verifyShow(tx, "show transaction isolation level", format(sql.LevelRepeatableRead))
				if dialect == databasepb.DatabaseDialect_POSTGRESQL {
					verifyShow(tx, "show transaction_isolation", format(sql.LevelRepeatableRead))
					verifyShow(tx, "show default_transaction_isolation", wantDefault)
				}
				if _, err := tx.ExecContext(ctx, testutil.UpdateBarSetFoo); err != nil {
					t.Fatal(err)
				}
				if err := tx.Commit(); err != nil {
					t.Fatal(err)
				}
				assertBeginIsolation(t, server, spannerpb.TransactionOptions_REPEATABLE_READ)
				verifyShow(conn, "show transaction isolation level", wantDefault)
			})
		}
	}
}

func TestDefaultTransactionIsolationReportsConfiguredIsolationLevel(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db, server, teardown := setupTestDBConnectionWithParamsAndDialect(t, "isolationLevel=serializable", databasepb.DatabaseDialect_POSTGRESQL)
	defer teardown()
	// The database options are read when the first connection is opened.
	server.SetupSelectDialectAndIsolationResult(databasepb.DatabaseDialect_POSTGRESQL, "repeatable read")
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer silentClose(conn)

	// The isolation level in the connection string overrides the database default.
	verifyConnectionPropertyValue(t, conn, "transaction_isolation", "serializable")
	verifyConnectionPropertyValue(t, conn, "default_transaction_isolation", "serializable")
	verifyConnectionPropertyValue(t, conn, "isolation_level", "serializable")
	if _, err := conn.ExecContext(ctx, "begin"); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, testutil.UpdateBarSetFoo); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, "commit"); err != nil {
		t.Fatal(err)
	}
	assertBeginIsolation(t, server, spannerpb.TransactionOptions_SERIALIZABLE)

	// An isolation level for one transaction does not change default_transaction_isolation.
	if _, err := conn.ExecContext(ctx, "begin isolation level repeatable read"); err != nil {
		t.Fatal(err)
	}
	verifyConnectionPropertyValue(t, conn, "transaction_isolation", "repeatable read")
	verifyConnectionPropertyValue(t, conn, "default_transaction_isolation", "serializable")
	if _, err := conn.ExecContext(ctx, testutil.UpdateBarSetFoo); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, "commit"); err != nil {
		t.Fatal(err)
	}
	assertBeginIsolation(t, server, spannerpb.TransactionOptions_REPEATABLE_READ)
	verifyConnectionPropertyValue(t, conn, "transaction_isolation", "serializable")
}

// assertBeginIsolation verifies that the server received exactly one ExecuteSqlRequest since the
// last time the requests were drained, and that this request started a transaction with the given
// isolation level.
func assertBeginIsolation(t *testing.T, server *testutil.MockedSpannerInMemTestServer, want spannerpb.TransactionOptions_IsolationLevel) {
	t.Helper()
	requests := server.TestSpanner.DrainRequestsFromServer()
	executeRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.ExecuteSqlRequest{}))
	if g, w := len(executeRequests), 1; g != w {
		t.Fatalf("execute requests count mismatch\n Got: %v\nWant: %v", g, w)
	}
	req := executeRequests[0].(*spannerpb.ExecuteSqlRequest)
	if g := req.GetTransaction().GetBegin().GetIsolationLevel(); g != want {
		t.Fatalf("begin isolation level mismatch\n Got: %v\nWant: %v", g, want)
	}
}

func TestPostgreSQLCompatibilityGUCs_GoogleSQL(t *testing.T) {
	t.Parallel()

	db, _, teardown := setupTestDBConnectionWithParamsAndDialect(t, "", databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL)
	defer teardown()
	ctx := context.Background()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer silentClose(conn)

	// Verify that setting/showing PG GUCs fails on GoogleSQL connection
	verifySetFails(t, conn, "application_name", "'my-awesome-app'")
	verifySetFails(t, conn, "timezone", "'Asia/Kolkata'")
	verifyShowFails[string](t, conn, "application_name")
	verifyShowFails[string](t, conn, "timezone")
}

func getPGTransactionState(t *testing.T, conn *sql.Conn) connectionstate.TransactionState {
	var txState connectionstate.TransactionState
	err := conn.Raw(func(driverConn any) error {
		if sc, ok := driverConn.(interface {
			TransactionState() connectionstate.TransactionState
		}); ok {
			txState = sc.TransactionState()
			return nil
		}
		return fmt.Errorf("driverConn does not implement TransactionState()")
	})
	if err != nil {
		t.Fatalf("failed to get TransactionState: %v", err)
	}
	return txState
}

func setPGInErrorTxBehavior(t *testing.T, conn *sql.Conn, b connectionstate.InErrorTxBehavior) {
	err := conn.Raw(func(driverConn any) error {
		if sc, ok := driverConn.(interface {
			SetInErrorTxBehavior(connectionstate.InErrorTxBehavior) error
		}); ok {
			return sc.SetInErrorTxBehavior(b)
		}
		return fmt.Errorf("driverConn does not implement SetInErrorTxBehavior")
	})
	if err != nil {
		t.Fatalf("failed to SetInErrorTxBehavior: %v", err)
	}
}

func executeQueryAndConsume(ctx context.Context, tx *sql.Tx, query string) error {
	rows, err := tx.QueryContext(ctx, query)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
	}
	return rows.Err()
}

func TestPGTransactionState_ServerAndClientErrors(t *testing.T) {
	t.Parallel()

	t.Run("ServerSideStatementError", func(t *testing.T) {
		db, server, teardown := setupTestDBConnectionWithParamsAndDialect(t, "", databasepb.DatabaseDialect_POSTGRESQL)
		defer teardown()
		ctx := context.Background()

		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer silentClose(conn)
		setPGInErrorTxBehavior(t, conn, connectionstate.InErrorTxBehaviorEnforceInErrorState)

		if g, w := getPGTransactionState(t, conn), connectionstate.TransactionStateIdle; g != w {
			t.Fatalf("initial state mismatch\nGot:  %v\nWant: %v", g, w)
		}

		tx, err := conn.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if g, w := getPGTransactionState(t, conn), connectionstate.TransactionStateTransaction; g != w {
			t.Fatalf("state after begin mismatch\nGot:  %v\nWant: %v", g, w)
		}

		_ = server.TestSpanner.PutStatementResult(testutil.UpdateBarSetFoo, &testutil.StatementResult{Err: status.Error(codes.InvalidArgument, "server side error")})
		_, err = tx.ExecContext(ctx, testutil.UpdateBarSetFoo)
		if err == nil {
			t.Fatal("expected server error, got nil")
		}
		if g, w := getPGTransactionState(t, conn), connectionstate.TransactionStateFailed; g != w {
			t.Fatalf("state after error mismatch\nGot:  %v\nWant: %v", g, w)
		}

		_, err = tx.QueryContext(ctx, testutil.SelectFooFromBar)
		if err == nil {
			t.Fatal("expected error in failed transaction, got nil")
		}
		if g, w := spanner.ErrCode(err), codes.FailedPrecondition; g != w {
			t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
		}

		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		if g, w := getPGTransactionState(t, conn), connectionstate.TransactionStateIdle; g != w {
			t.Fatalf("state after rollback mismatch\nGot:  %v\nWant: %v", g, w)
		}
	})

	t.Run("ClientSideStatementError", func(t *testing.T) {
		db, _, teardown := setupTestDBConnectionWithParamsAndDialect(t, "", databasepb.DatabaseDialect_POSTGRESQL)
		defer teardown()
		ctx := context.Background()

		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer silentClose(conn)
		setPGInErrorTxBehavior(t, conn, connectionstate.InErrorTxBehaviorEnforceInErrorState)

		tx, err := conn.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if g, w := getPGTransactionState(t, conn), connectionstate.TransactionStateTransaction; g != w {
			t.Fatalf("state after begin mismatch\nGot:  %v\nWant: %v", g, w)
		}

		_, err = tx.ExecContext(ctx, "SET database_dialect = 'foo'")
		if err == nil {
			t.Fatal("expected error for invalid SET in transaction, got nil")
		}
		if g, w := getPGTransactionState(t, conn), connectionstate.TransactionStateFailed; g != w {
			t.Fatalf("state after client error mismatch\nGot:  %v\nWant: %v", g, w)
		}

		_, err = tx.QueryContext(ctx, testutil.SelectFooFromBar)
		if err == nil {
			t.Fatal("expected error in failed transaction, got nil")
		}
		if g, w := spanner.ErrCode(err), codes.FailedPrecondition; g != w {
			t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
		}

		// Commit on a failed transaction should locally reset state and return nil
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		if g, w := getPGTransactionState(t, conn), connectionstate.TransactionStateIdle; g != w {
			t.Fatalf("state after commit mismatch\nGot:  %v\nWant: %v", g, w)
		}
	})

	t.Run("ReadOnlyTransactionError", func(t *testing.T) {
		db, server, teardown := setupTestDBConnectionWithParamsAndDialect(t, "", databasepb.DatabaseDialect_POSTGRESQL)
		defer teardown()
		ctx := context.Background()

		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer silentClose(conn)
		setPGInErrorTxBehavior(t, conn, connectionstate.InErrorTxBehaviorEnforceInErrorState)

		tx, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
		if err != nil {
			t.Fatal(err)
		}
		if g, w := getPGTransactionState(t, conn), connectionstate.TransactionStateTransaction; g != w {
			t.Fatalf("state after begin mismatch\nGot:  %v\nWant: %v", g, w)
		}

		_ = server.TestSpanner.PutStatementResult("SELECT * FROM non_existent_table", &testutil.StatementResult{Err: status.Error(codes.InvalidArgument, "read-only query error")})
		err = executeQueryAndConsume(ctx, tx, "SELECT * FROM non_existent_table")
		if err == nil {
			t.Fatal("expected error in read-only query, got nil")
		}
		if g, w := getPGTransactionState(t, conn), connectionstate.TransactionStateFailed; g != w {
			t.Fatalf("state after read-only error mismatch\nGot:  %v\nWant: %v", g, w)
		}

		_, err = tx.QueryContext(ctx, testutil.SelectFooFromBar)
		if err == nil {
			t.Fatal("expected error in failed read-only transaction, got nil")
		}
		if g, w := spanner.ErrCode(err), codes.FailedPrecondition; g != w {
			t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
		}

		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		if g, w := getPGTransactionState(t, conn), connectionstate.TransactionStateIdle; g != w {
			t.Fatalf("state after rollback mismatch\nGot:  %v\nWant: %v", g, w)
		}
	})

	t.Run("InErrorTxBehaviorAllowCommands", func(t *testing.T) {
		db, server, teardown := setupTestDBConnectionWithParamsAndDialect(t, "", databasepb.DatabaseDialect_POSTGRESQL)
		defer teardown()
		ctx := context.Background()

		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer silentClose(conn)

		setPGInErrorTxBehavior(t, conn, connectionstate.InErrorTxBehaviorAllowCommands)

		tx, err := conn.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}

		_ = server.TestSpanner.PutStatementResult(testutil.UpdateBarSetFoo, &testutil.StatementResult{Err: status.Error(codes.InvalidArgument, "error")})
		_, err = tx.ExecContext(ctx, testutil.UpdateBarSetFoo)
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		if g, w := getPGTransactionState(t, conn), connectionstate.TransactionStateFailed; g != w {
			t.Fatalf("state after error mismatch\nGot:  %v\nWant: %v", g, w)
		}

		// Subsequent query should be allowed when in_error_tx_behavior=allow_commands
		rows, err := tx.QueryContext(ctx, testutil.SelectFooFromBar)
		if err != nil {
			t.Fatalf("expected allowed command to succeed, got: %v", err)
		}
		_ = rows.Close()

		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("ParseErrorInTransaction", func(t *testing.T) {
		db, _, teardown := setupTestDBConnectionWithParamsAndDialect(t, "", databasepb.DatabaseDialect_POSTGRESQL)
		defer teardown()
		ctx := context.Background()

		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer silentClose(conn)
		setPGInErrorTxBehavior(t, conn, connectionstate.InErrorTxBehaviorEnforceInErrorState)

		tx, err := conn.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}

		if g, w := getPGTransactionState(t, conn), connectionstate.TransactionStateTransaction; g != w {
			t.Fatalf("state after begin mismatch\nGot:  %v\nWant: %v", g, w)
		}

		// A syntax/parse error in a SET statement (missing value / invalid syntax) prior to execParsed
		_, err = tx.ExecContext(ctx, "SET foo bar")
		if err == nil {
			t.Fatal("expected parse error, got nil")
		}

		if g, w := getPGTransactionState(t, conn), connectionstate.TransactionStateFailed; g != w {
			t.Fatalf("state after parse error mismatch\nGot:  %v\nWant: %v", g, w)
		}

		_ = tx.Rollback()
	})

	t.Run("MultiStatementDmlError", func(t *testing.T) {
		db, server, teardown := setupTestDBConnectionWithParamsAndDialect(t, "", databasepb.DatabaseDialect_POSTGRESQL)
		defer teardown()
		ctx := context.Background()

		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer silentClose(conn)
		setPGInErrorTxBehavior(t, conn, connectionstate.InErrorTxBehaviorEnforceInErrorState)

		tx, err := conn.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if g, w := getPGTransactionState(t, conn), connectionstate.TransactionStateTransaction; g != w {
			t.Fatalf("state after begin mismatch\nGot:  %v\nWant: %v", g, w)
		}

		_ = server.TestSpanner.PutStatementResult(testutil.UpdateBarSetFoo, &testutil.StatementResult{
			Err: status.Error(codes.InvalidArgument, "server side error"),
		})

		// Executing consecutive DML statements in a multi-statement string triggers queryDmlBatch.
		rows, err := tx.QueryContext(ctx, testutil.UpdateBarSetFoo+"; "+testutil.UpdateBarSetFoo)
		if err == nil {
			_ = rows.Close()
			t.Fatal("expected server error, got nil")
		}
		if g, w := getPGTransactionState(t, conn), connectionstate.TransactionStateFailed; g != w {
			t.Fatalf("state after error mismatch\nGot:  %v\nWant: %v", g, w)
		}

		_ = tx.Rollback()
	})

	t.Run("MultiStatementDdlInTransactionError", func(t *testing.T) {
		db, _, teardown := setupTestDBConnectionWithParamsAndDialect(t, "", databasepb.DatabaseDialect_POSTGRESQL)
		defer teardown()
		ctx := context.Background()

		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer silentClose(conn)
		setPGInErrorTxBehavior(t, conn, connectionstate.InErrorTxBehaviorEnforceInErrorState)

		tx, err := conn.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if g, w := getPGTransactionState(t, conn), connectionstate.TransactionStateTransaction; g != w {
			t.Fatalf("state after begin mismatch\nGot:  %v\nWant: %v", g, w)
		}

		// Executing DDL statements in a multi-statement string triggers queryDdlBatch.
		// Since Spanner does not support DDL inside explicit transactions, this should fail and set txState to 'E'.
		rows, err := tx.QueryContext(ctx, "CREATE TABLE Foo (ID bigint PRIMARY KEY); CREATE TABLE Bar (ID bigint PRIMARY KEY)")
		if err == nil {
			_ = rows.Close()
			t.Fatal("expected error for DDL in transaction, got nil")
		}
		if g, w := getPGTransactionState(t, conn), connectionstate.TransactionStateFailed; g != w {
			t.Fatalf("state after DDL error mismatch\nGot:  %v\nWant: %v", g, w)
		}

		_ = tx.Rollback()
	})
}

func runBatchDMLWithOptions(t *testing.T, ctx context.Context, sqlConn *sql.Conn, tx *sql.Tx, options *ExecOptions, statements ...string) {
	t.Helper()
	if err := sqlConn.Raw(func(driverConn any) error {
		c, ok := driverConn.(*conn)
		if !ok {
			return fmt.Errorf("unexpected driver connection type %T", driverConn)
		}
		return c.StartBatchDMLWithOptions(options)
	}); err != nil {
		t.Fatalf("StartBatchDMLWithOptions failed: %v", err)
	}
	for _, query := range statements {
		if tx != nil {
			if _, err := tx.ExecContext(ctx, query); err != nil {
				t.Fatalf("tx ExecContext failed: %v", err)
			}
		} else {
			if _, err := sqlConn.ExecContext(ctx, query); err != nil {
				t.Fatalf("ExecContext failed: %v", err)
			}
		}
	}
	if err := sqlConn.Raw(func(driverConn any) error {
		c, ok := driverConn.(*conn)
		if !ok {
			return fmt.Errorf("unexpected driver connection type %T", driverConn)
		}
		_, err := c.RunDmlBatch(ctx)
		return err
	}); err != nil {
		t.Fatalf("RunDmlBatch failed: %v", err)
	}
}

func assertSubsequentExecRequestOptions(t *testing.T, ctx context.Context, sqlConn *sql.Conn, server *testutil.MockedSpannerInMemTestServer, wantReqTag, wantTxTag string, wantPriority spannerpb.RequestOptions_Priority) {
	t.Helper()
	if _, err := sqlConn.ExecContext(ctx, testutil.UpdateBarSetFoo); err != nil {
		t.Fatalf("subsequent ExecContext failed: %v", err)
	}
	requests := server.TestSpanner.DrainRequestsFromServer()
	execRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.ExecuteSqlRequest{}))
	if g, w := len(execRequests), 1; g != w {
		t.Fatalf("subsequent ExecuteSqlRequest count mismatch\nGot:  %v\nWant: %v", g, w)
	}
	execRequest := execRequests[0].(*spannerpb.ExecuteSqlRequest)
	if g, w := execRequest.RequestOptions.GetRequestTag(), wantReqTag; g != w {
		t.Errorf("leaked request tag\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := execRequest.RequestOptions.GetTransactionTag(), wantTxTag; g != w {
		t.Errorf("leaked transaction tag\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := execRequest.RequestOptions.GetPriority(), wantPriority; g != w {
		t.Errorf("priority mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConn_StartBatchDMLWithOptions_OutsideTransaction(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, server, teardown := setupTestDBConnection(t)
	defer teardown()

	sqlConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("failed to get connection: %v", err)
	}
	defer silentClose(sqlConn)

	runBatchDMLWithOptions(t, ctx, sqlConn, nil, &ExecOptions{
		QueryOptions: spanner.QueryOptions{
			RequestTag: "batch_req_tag';--",
			Priority:   spannerpb.RequestOptions_PRIORITY_MEDIUM,
		},
		TransactionOptions: spanner.TransactionOptions{
			TransactionTag: "batch_tx_tag';--",
			CommitPriority: spannerpb.RequestOptions_PRIORITY_HIGH,
		},
	}, testutil.UpdateBarSetFoo)

	requests := server.TestSpanner.DrainRequestsFromServer()
	batchRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.ExecuteBatchDmlRequest{}))
	if g, w := len(batchRequests), 1; g != w {
		t.Fatalf("ExecuteBatchDmlRequest count mismatch\nGot:  %v\nWant: %v", g, w)
	}
	batchRequest := batchRequests[0].(*spannerpb.ExecuteBatchDmlRequest)
	if g, w := batchRequest.RequestOptions.GetRequestTag(), "batch_req_tag';--"; g != w {
		t.Errorf("request tag mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := batchRequest.RequestOptions.GetTransactionTag(), "batch_tx_tag';--"; g != w {
		t.Errorf("transaction tag mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := batchRequest.RequestOptions.GetPriority(), spannerpb.RequestOptions_PRIORITY_MEDIUM; g != w {
		t.Errorf("priority mismatch\nGot:  %v\nWant: %v", g, w)
	}
	commitRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.CommitRequest{}))
	if g, w := len(commitRequests), 1; g != w {
		t.Fatalf("CommitRequest count mismatch\nGot:  %v\nWant: %v", g, w)
	}
	commitRequest := commitRequests[0].(*spannerpb.CommitRequest)
	if g, w := commitRequest.RequestOptions.GetTransactionTag(), "batch_tx_tag';--"; g != w {
		t.Errorf("commit transaction tag mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := commitRequest.RequestOptions.GetPriority(), spannerpb.RequestOptions_PRIORITY_HIGH; g != w {
		t.Errorf("commit priority mismatch\nGot:  %v\nWant: %v", g, w)
	}

	assertSubsequentExecRequestOptions(t, ctx, sqlConn, server, "", "", spannerpb.RequestOptions_PRIORITY_UNSPECIFIED)
}

func TestConn_StartBatchDMLWithOptions_InTransaction(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, server, teardown := setupTestDBConnection(t)
	defer teardown()

	sqlConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("failed to get connection: %v", err)
	}
	defer silentClose(sqlConn)

	tx, err := sqlConn.BeginTx(ctx, &sql.TxOptions{})
	if err != nil {
		t.Fatalf("BeginTx failed: %v", err)
	}
	runBatchDMLWithOptions(t, ctx, sqlConn, tx, &ExecOptions{
		QueryOptions: spanner.QueryOptions{
			RequestTag: "tx_batch_req_tag",
			Priority:   spannerpb.RequestOptions_PRIORITY_LOW,
		},
		TransactionOptions: spanner.TransactionOptions{
			TransactionTag: "tx_batch_tx_tag",
			CommitPriority: spannerpb.RequestOptions_PRIORITY_MEDIUM,
		},
	}, testutil.UpdateBarSetFoo)
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}

	requests := server.TestSpanner.DrainRequestsFromServer()
	batchRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.ExecuteBatchDmlRequest{}))
	if g, w := len(batchRequests), 1; g != w {
		t.Fatalf("ExecuteBatchDmlRequest count mismatch\nGot:  %v\nWant: %v", g, w)
	}
	batchRequest := batchRequests[0].(*spannerpb.ExecuteBatchDmlRequest)
	if g, w := batchRequest.RequestOptions.GetRequestTag(), "tx_batch_req_tag"; g != w {
		t.Errorf("request tag mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := batchRequest.RequestOptions.GetTransactionTag(), "tx_batch_tx_tag"; g != w {
		t.Errorf("transaction tag mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := batchRequest.RequestOptions.GetPriority(), spannerpb.RequestOptions_PRIORITY_LOW; g != w {
		t.Errorf("priority mismatch\nGot:  %v\nWant: %v", g, w)
	}
	commitRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.CommitRequest{}))
	if g, w := len(commitRequests), 1; g != w {
		t.Fatalf("CommitRequest count mismatch\nGot:  %v\nWant: %v", g, w)
	}
	commitRequest := commitRequests[0].(*spannerpb.CommitRequest)
	if g, w := commitRequest.RequestOptions.GetTransactionTag(), "tx_batch_tx_tag"; g != w {
		t.Errorf("commit transaction tag mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := commitRequest.RequestOptions.GetPriority(), spannerpb.RequestOptions_PRIORITY_MEDIUM; g != w {
		t.Errorf("commit priority mismatch\nGot:  %v\nWant: %v", g, w)
	}

	assertSubsequentExecRequestOptions(t, ctx, sqlConn, server, "", "", spannerpb.RequestOptions_PRIORITY_UNSPECIFIED)
}

func TestConn_StartBatchDMLWithOptions_InTransaction_ExplicitBegin(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, server, teardown := setupTestDBConnection(t)
	defer teardown()

	sqlConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("failed to get connection: %v", err)
	}
	defer silentClose(sqlConn)

	if _, err := sqlConn.ExecContext(ctx, "SET BEGIN_TRANSACTION_OPTION = 'ExplicitBeginTransaction'"); err != nil {
		t.Fatalf("SET BEGIN_TRANSACTION_OPTION failed: %v", err)
	}
	tx, err := sqlConn.BeginTx(ctx, &sql.TxOptions{})
	if err != nil {
		t.Fatalf("BeginTx failed: %v", err)
	}
	runBatchDMLWithOptions(t, ctx, sqlConn, tx, &ExecOptions{
		QueryOptions: spanner.QueryOptions{
			RequestTag: "explicit_batch_req",
		},
		TransactionOptions: spanner.TransactionOptions{
			TransactionTag: "explicit_batch_tx",
		},
	}, testutil.UpdateBarSetFoo)
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}

	requests := server.TestSpanner.DrainRequestsFromServer()
	beginRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.BeginTransactionRequest{}))
	if g, w := len(beginRequests), 1; g != w {
		t.Fatalf("BeginTransactionRequest count mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := beginRequests[0].(*spannerpb.BeginTransactionRequest).RequestOptions.GetTransactionTag(), "explicit_batch_tx"; g != w {
		t.Errorf("begin transaction tag mismatch\nGot:  %v\nWant: %v", g, w)
	}
	batchRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.ExecuteBatchDmlRequest{}))
	if g, w := len(batchRequests), 1; g != w {
		t.Fatalf("ExecuteBatchDmlRequest count mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := batchRequests[0].(*spannerpb.ExecuteBatchDmlRequest).RequestOptions.GetRequestTag(), "explicit_batch_req"; g != w {
		t.Errorf("batch request tag mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := batchRequests[0].(*spannerpb.ExecuteBatchDmlRequest).RequestOptions.GetTransactionTag(), "explicit_batch_tx"; g != w {
		t.Errorf("batch transaction tag mismatch\nGot:  %v\nWant: %v", g, w)
	}
	commitRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.CommitRequest{}))
	if g, w := len(commitRequests), 1; g != w {
		t.Fatalf("CommitRequest count mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := commitRequests[0].(*spannerpb.CommitRequest).RequestOptions.GetTransactionTag(), "explicit_batch_tx"; g != w {
		t.Errorf("commit transaction tag mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConn_StartBatchDMLWithOptions_TagPrecedence(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name               string
		inTransaction      bool
		setStatementTag    string
		setTransactionTag  string
		setRpcPriority     string
		execOptions        *ExecOptions
		wantReqTag         string
		wantTxTag          string
		wantPriority       spannerpb.RequestOptions_Priority
		wantCommitPriority spannerpb.RequestOptions_Priority
		wantNextPriority   spannerpb.RequestOptions_Priority
	}{
		{
			name:              "outside transaction overrides SET tags and RPC_PRIORITY",
			inTransaction:     false,
			setStatementTag:   "set_stmt_tag",
			setTransactionTag: "set_tx_tag",
			setRpcPriority:    "PRIORITY_LOW",
			execOptions: &ExecOptions{
				QueryOptions: spanner.QueryOptions{
					RequestTag: "batch_req_override",
					Priority:   spannerpb.RequestOptions_PRIORITY_HIGH,
				},
				TransactionOptions: spanner.TransactionOptions{
					TransactionTag: "batch_tx_override",
					CommitPriority: spannerpb.RequestOptions_PRIORITY_MEDIUM,
				},
			},
			wantReqTag:         "batch_req_override",
			wantTxTag:          "batch_tx_override",
			wantPriority:       spannerpb.RequestOptions_PRIORITY_HIGH,
			wantCommitPriority: spannerpb.RequestOptions_PRIORITY_MEDIUM,
			wantNextPriority:   spannerpb.RequestOptions_PRIORITY_LOW,
		},
		{
			name:               "outside transaction preserves SET tags and RPC_PRIORITY when ExecOptions is nil",
			inTransaction:      false,
			setStatementTag:    "set_stmt_tag",
			setTransactionTag:  "set_tx_tag",
			setRpcPriority:     "PRIORITY_MEDIUM",
			execOptions:        nil,
			wantReqTag:         "set_stmt_tag",
			wantTxTag:          "set_tx_tag",
			wantPriority:       spannerpb.RequestOptions_PRIORITY_MEDIUM,
			wantCommitPriority: spannerpb.RequestOptions_PRIORITY_UNSPECIFIED,
			wantNextPriority:   spannerpb.RequestOptions_PRIORITY_MEDIUM,
		},
		{
			name:              "inside transaction overrides SET tags and RPC_PRIORITY",
			inTransaction:     true,
			setStatementTag:   "set_stmt_tag",
			setTransactionTag: "set_tx_tag",
			setRpcPriority:    "PRIORITY_HIGH",
			execOptions: &ExecOptions{
				QueryOptions: spanner.QueryOptions{
					RequestTag: "batch_req_override",
					Priority:   spannerpb.RequestOptions_PRIORITY_LOW,
				},
				TransactionOptions: spanner.TransactionOptions{
					TransactionTag: "batch_tx_override",
					CommitPriority: spannerpb.RequestOptions_PRIORITY_HIGH,
				},
			},
			wantReqTag:         "batch_req_override",
			wantTxTag:          "batch_tx_override",
			wantPriority:       spannerpb.RequestOptions_PRIORITY_LOW,
			wantCommitPriority: spannerpb.RequestOptions_PRIORITY_HIGH,
			wantNextPriority:   spannerpb.RequestOptions_PRIORITY_HIGH,
		},
		{
			name:               "inside transaction preserves SET tags when ExecOptions is empty",
			inTransaction:      true,
			setStatementTag:    "set_stmt_tag",
			setTransactionTag:  "set_tx_tag",
			execOptions:        &ExecOptions{},
			wantReqTag:         "set_stmt_tag",
			wantTxTag:          "set_tx_tag",
			wantPriority:       spannerpb.RequestOptions_PRIORITY_UNSPECIFIED,
			wantCommitPriority: spannerpb.RequestOptions_PRIORITY_UNSPECIFIED,
			wantNextPriority:   spannerpb.RequestOptions_PRIORITY_UNSPECIFIED,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()
			db, server, teardown := setupTestDBConnection(t)
			defer teardown()

			sqlConn, err := db.Conn(ctx)
			if err != nil {
				t.Fatalf("failed to get connection: %v", err)
			}
			defer silentClose(sqlConn)

			var tx *sql.Tx
			if tc.inTransaction {
				tx, err = sqlConn.BeginTx(ctx, &sql.TxOptions{})
				if err != nil {
					t.Fatalf("BeginTx failed: %v", err)
				}
			}
			if _, err := sqlConn.ExecContext(ctx, fmt.Sprintf("SET STATEMENT_TAG = '%s'", tc.setStatementTag)); err != nil {
				t.Fatalf("SET STATEMENT_TAG failed: %v", err)
			}
			if _, err := sqlConn.ExecContext(ctx, fmt.Sprintf("SET TRANSACTION_TAG = '%s'", tc.setTransactionTag)); err != nil {
				t.Fatalf("SET TRANSACTION_TAG failed: %v", err)
			}
			if tc.setRpcPriority != "" {
				if _, err := sqlConn.ExecContext(ctx, fmt.Sprintf("SET RPC_PRIORITY = '%s'", tc.setRpcPriority)); err != nil {
					t.Fatalf("SET RPC_PRIORITY failed: %v", err)
				}
			}

			runBatchDMLWithOptions(t, ctx, sqlConn, tx, tc.execOptions, testutil.UpdateBarSetFoo)
			if tc.inTransaction {
				if err := tx.Commit(); err != nil {
					t.Fatalf("Commit failed: %v", err)
				}
			}

			requests := server.TestSpanner.DrainRequestsFromServer()
			batchRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.ExecuteBatchDmlRequest{}))
			if g, w := len(batchRequests), 1; g != w {
				t.Fatalf("ExecuteBatchDmlRequest count mismatch\nGot:  %v\nWant: %v", g, w)
			}
			batchReq := batchRequests[0].(*spannerpb.ExecuteBatchDmlRequest)
			if g, w := batchReq.RequestOptions.GetRequestTag(), tc.wantReqTag; g != w {
				t.Errorf("request tag mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := batchReq.RequestOptions.GetTransactionTag(), tc.wantTxTag; g != w {
				t.Errorf("transaction tag mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := batchReq.RequestOptions.GetPriority(), tc.wantPriority; g != w {
				t.Errorf("priority mismatch\nGot:  %v\nWant: %v", g, w)
			}
			commitRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.CommitRequest{}))
			if g, w := len(commitRequests), 1; g != w {
				t.Fatalf("CommitRequest count mismatch\nGot:  %v\nWant: %v", g, w)
			}
			commitReq := commitRequests[0].(*spannerpb.CommitRequest)
			if g, w := commitReq.RequestOptions.GetTransactionTag(), tc.wantTxTag; g != w {
				t.Errorf("commit transaction tag mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := commitReq.RequestOptions.GetPriority(), tc.wantCommitPriority; g != w {
				t.Errorf("commit priority mismatch\nGot:  %v\nWant: %v", g, w)
			}

			assertSubsequentExecRequestOptions(t, ctx, sqlConn, server, "", "", tc.wantNextPriority)
		})
	}
}

func TestConn_StartBatchDMLWithOptions_FailedPreconditionsPreserveTags(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, _, teardown := setupTestDBConnection(t)
	defer teardown()

	cases := []struct {
		name  string
		setup func(t *testing.T, sqlConn *sql.Conn) (cleanup func())
	}{
		{
			name: "active DML batch outside transaction",
			setup: func(t *testing.T, sqlConn *sql.Conn) func() {
				if err := sqlConn.Raw(func(driverConn any) error {
					c, ok := driverConn.(*conn)
					if !ok {
						return fmt.Errorf("unexpected driver connection type %T", driverConn)
					}
					return c.StartBatchDML()
				}); err != nil {
					t.Fatalf("StartBatchDML failed: %v", err)
				}
				return func() {
					_ = sqlConn.Raw(func(driverConn any) error {
						if c, ok := driverConn.(*conn); ok {
							return c.AbortBatch()
						}
						return nil
					})
				}
			},
		},
		{
			name: "active DDL batch outside transaction",
			setup: func(t *testing.T, sqlConn *sql.Conn) func() {
				if err := sqlConn.Raw(func(driverConn any) error {
					c, ok := driverConn.(*conn)
					if !ok {
						return fmt.Errorf("unexpected driver connection type %T", driverConn)
					}
					return c.StartBatchDDL()
				}); err != nil {
					t.Fatalf("StartBatchDDL failed: %v", err)
				}
				return func() {
					_ = sqlConn.Raw(func(driverConn any) error {
						if c, ok := driverConn.(*conn); ok {
							return c.AbortBatch()
						}
						return nil
					})
				}
			},
		},
		{
			name: "active DML batch inside transaction",
			setup: func(t *testing.T, sqlConn *sql.Conn) func() {
				tx, err := sqlConn.BeginTx(ctx, &sql.TxOptions{})
				if err != nil {
					t.Fatalf("BeginTx failed: %v", err)
				}
				if err := sqlConn.Raw(func(driverConn any) error {
					c, ok := driverConn.(*conn)
					if !ok {
						return fmt.Errorf("unexpected driver connection type %T", driverConn)
					}
					return c.StartBatchDML()
				}); err != nil {
					t.Fatalf("StartBatchDML failed: %v", err)
				}
				return func() {
					_ = tx.Rollback()
				}
			},
		},
		{
			name: "read-only transaction",
			setup: func(t *testing.T, sqlConn *sql.Conn) func() {
				tx, err := sqlConn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
				if err != nil {
					t.Fatalf("BeginTx failed: %v", err)
				}
				return func() {
					_ = tx.Rollback()
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sqlConn, err := db.Conn(ctx)
			if err != nil {
				t.Fatalf("failed to get connection: %v", err)
			}
			defer silentClose(sqlConn)

			cleanup := tc.setup(t, sqlConn)
			defer cleanup()

			if _, err := sqlConn.ExecContext(ctx, "SET STATEMENT_TAG = 'preserved_stmt'"); err != nil {
				t.Fatalf("SET STATEMENT_TAG failed: %v", err)
			}
			if _, err := sqlConn.ExecContext(ctx, "SET TRANSACTION_TAG = 'preserved_tx'"); err != nil {
				t.Fatalf("SET TRANSACTION_TAG failed: %v", err)
			}

			if err := sqlConn.Raw(func(driverConn any) error {
				c, ok := driverConn.(*conn)
				if !ok {
					return fmt.Errorf("unexpected driver connection type %T", driverConn)
				}
				return c.StartBatchDMLWithOptions(&ExecOptions{
					QueryOptions:       spanner.QueryOptions{RequestTag: "ignored_req"},
					TransactionOptions: spanner.TransactionOptions{TransactionTag: "ignored_tx"},
				})
			}); err == nil {
				t.Fatal("expected StartBatchDMLWithOptions error, got nil")
			}

			var stmtTag string
			if err := sqlConn.QueryRowContext(ctx, "SHOW VARIABLE STATEMENT_TAG").Scan(&stmtTag); err != nil {
				t.Fatalf("SHOW STATEMENT_TAG failed: %v", err)
			}
			if g, w := stmtTag, "preserved_stmt"; g != w {
				t.Errorf("statement_tag mismatch\nGot:  %v\nWant: %v", g, w)
			}
			var txTag string
			if err := sqlConn.QueryRowContext(ctx, "SHOW VARIABLE TRANSACTION_TAG").Scan(&txTag); err != nil {
				t.Fatalf("SHOW TRANSACTION_TAG failed: %v", err)
			}
			if g, w := txTag, "preserved_tx"; g != w {
				t.Errorf("transaction_tag mismatch\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func TestConn_StartBatchDMLWithOptions_PostgresFailedTransactionStateE(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, server, teardown := setupTestDBConnection(t)
	defer teardown()

	sqlConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("failed to get connection: %v", err)
	}
	defer silentClose(sqlConn)

	if err := sqlConn.Raw(func(driverConn any) error {
		c, ok := driverConn.(*conn)
		if !ok {
			return fmt.Errorf("unexpected driver connection type %T", driverConn)
		}
		return c.SetInErrorTxBehavior(connectionstate.InErrorTxBehaviorEnforceInErrorState)
	}); err != nil {
		t.Fatalf("SetInErrorTxBehavior failed: %v", err)
	}
	tx, err := sqlConn.BeginTx(ctx, &sql.TxOptions{})
	if err != nil {
		t.Fatalf("BeginTx failed: %v", err)
	}
	if _, err := tx.ExecContext(ctx, "SELECT * FROM NonExistentTable"); err == nil {
		t.Fatal("expected query error to put transaction in state E")
	}
	err = sqlConn.Raw(func(driverConn any) error {
		c, ok := driverConn.(*conn)
		if !ok {
			return fmt.Errorf("unexpected driver connection type %T", driverConn)
		}
		return c.StartBatchDMLWithOptions(&ExecOptions{
			QueryOptions:       spanner.QueryOptions{RequestTag: "ignored_req", Priority: spannerpb.RequestOptions_PRIORITY_HIGH},
			TransactionOptions: spanner.TransactionOptions{TransactionTag: "ignored_tx"},
		})
	})
	if err == nil {
		t.Fatal("expected StartBatchDMLWithOptions error in state E, got nil")
	}
	if g, w := status.Code(err), codes.FailedPrecondition; g != w {
		t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("Rollback failed: %v", err)
	}
	_ = server.TestSpanner.DrainRequestsFromServer()

	assertSubsequentExecRequestOptions(t, ctx, sqlConn, server, "", "", spannerpb.RequestOptions_PRIORITY_UNSPECIFIED)
}

func TestConn_StartBatchDMLWithOptions_AbortBatchInTransaction(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, server, teardown := setupTestDBConnection(t)
	defer teardown()

	sqlConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("failed to get connection: %v", err)
	}
	defer silentClose(sqlConn)

	tx, err := sqlConn.BeginTx(ctx, &sql.TxOptions{})
	if err != nil {
		t.Fatalf("BeginTx failed: %v", err)
	}
	if _, err := sqlConn.ExecContext(ctx, "SET TRANSACTION_TAG = 'kept_set_tx'"); err != nil {
		t.Fatalf("SET TRANSACTION_TAG failed: %v", err)
	}
	if err := sqlConn.Raw(func(driverConn any) error {
		c, ok := driverConn.(*conn)
		if !ok {
			return fmt.Errorf("unexpected driver connection type %T", driverConn)
		}
		if err := c.StartBatchDMLWithOptions(&ExecOptions{
			QueryOptions: spanner.QueryOptions{RequestTag: "aborted_req"},
			TransactionOptions: spanner.TransactionOptions{
				TransactionTag: "aborted_tx",
				CommitPriority: spannerpb.RequestOptions_PRIORITY_LOW,
			},
		}); err != nil {
			return err
		}
		return c.AbortBatch()
	}); err != nil {
		t.Fatalf("StartBatchDMLWithOptions/AbortBatch failed: %v", err)
	}

	if _, err := tx.ExecContext(ctx, testutil.UpdateBarSetFoo); err != nil {
		t.Fatalf("tx ExecContext failed: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}

	requests := server.TestSpanner.DrainRequestsFromServer()
	execRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.ExecuteSqlRequest{}))
	if g, w := len(execRequests), 1; g != w {
		t.Fatalf("ExecuteSqlRequest count mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := execRequests[0].(*spannerpb.ExecuteSqlRequest).RequestOptions.GetTransactionTag(), "kept_set_tx"; g != w {
		t.Errorf("transaction tag mismatch after AbortBatch\nGot:  %v\nWant: %v", g, w)
	}
	commitRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.CommitRequest{}))
	if g, w := len(commitRequests), 1; g != w {
		t.Fatalf("CommitRequest count mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := commitRequests[0].(*spannerpb.CommitRequest).RequestOptions.GetPriority(), spannerpb.RequestOptions_PRIORITY_UNSPECIFIED; g != w {
		t.Errorf("leaked commit priority after AbortBatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConn_StartBatchDMLWithOptions_AbortBatchOutsideTransaction(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, server, teardown := setupTestDBConnection(t)
	defer teardown()

	sqlConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("failed to get connection: %v", err)
	}
	defer silentClose(sqlConn)

	if err := sqlConn.Raw(func(driverConn any) error {
		c, ok := driverConn.(*conn)
		if !ok {
			return fmt.Errorf("unexpected driver connection type %T", driverConn)
		}
		if err := c.StartBatchDMLWithOptions(&ExecOptions{
			QueryOptions: spanner.QueryOptions{
				RequestTag: "aborted_req",
				Priority:   spannerpb.RequestOptions_PRIORITY_HIGH,
			},
			TransactionOptions: spanner.TransactionOptions{
				TransactionTag: "aborted_tx",
				CommitPriority: spannerpb.RequestOptions_PRIORITY_HIGH,
			},
		}); err != nil {
			return err
		}
		return c.AbortBatch()
	}); err != nil {
		t.Fatalf("StartBatchDMLWithOptions/AbortBatch failed: %v", err)
	}

	assertSubsequentExecRequestOptions(t, ctx, sqlConn, server, "", "", spannerpb.RequestOptions_PRIORITY_UNSPECIFIED)
}

func TestConn_StartBatchDMLWithOptions_AlreadyActivatedTransaction(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, server, teardown := setupTestDBConnection(t)
	defer teardown()

	sqlConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("failed to get connection: %v", err)
	}
	defer silentClose(sqlConn)

	tx, err := sqlConn.BeginTx(ctx, &sql.TxOptions{})
	if err != nil {
		t.Fatalf("BeginTx failed: %v", err)
	}
	if _, err := tx.ExecContext(ctx, testutil.UpdateBarSetFoo, ExecOptions{
		TransactionOptions: spanner.TransactionOptions{TransactionTag: "initial_tx"},
	}); err != nil {
		t.Fatalf("initial ExecContext failed: %v", err)
	}
	if err := sqlConn.Raw(func(driverConn any) error {
		c, ok := driverConn.(*conn)
		if !ok {
			return fmt.Errorf("unexpected driver connection type %T", driverConn)
		}
		return c.StartBatchDMLWithOptions(&ExecOptions{
			TransactionOptions: spanner.TransactionOptions{TransactionTag: "ignored_batch_tx"},
		})
	}); err != nil {
		t.Fatalf("StartBatchDMLWithOptions failed: %v", err)
	}
	var txTag string
	if err := sqlConn.QueryRowContext(ctx, "SHOW VARIABLE TRANSACTION_TAG").Scan(&txTag); err != nil {
		t.Fatalf("SHOW TRANSACTION_TAG failed: %v", err)
	}
	if g, w := txTag, ""; g != w {
		t.Errorf("SHOW TRANSACTION_TAG mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if _, err := tx.ExecContext(ctx, testutil.UpdateBarSetFoo); err != nil {
		t.Fatalf("batch statement failed: %v", err)
	}
	if err := sqlConn.Raw(func(driverConn any) error {
		c, ok := driverConn.(*conn)
		if !ok {
			return fmt.Errorf("unexpected driver connection type %T", driverConn)
		}
		_, err := c.RunDmlBatch(ctx)
		return err
	}); err != nil {
		t.Fatalf("RunDmlBatch failed: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}

	requests := server.TestSpanner.DrainRequestsFromServer()
	batchRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.ExecuteBatchDmlRequest{}))
	if g, w := len(batchRequests), 1; g != w {
		t.Fatalf("ExecuteBatchDmlRequest count mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := batchRequests[0].(*spannerpb.ExecuteBatchDmlRequest).RequestOptions.GetTransactionTag(), "initial_tx"; g != w {
		t.Errorf("batch transaction tag mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConn_StartBatchDMLWithOptions_InvalidPropertyValues(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, server, teardown := setupTestDBConnection(t)
	defer teardown()

	sqlConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("failed to get connection: %v", err)
	}
	defer silentClose(sqlConn)

	if err := sqlConn.Raw(func(driverConn any) error {
		c, ok := driverConn.(*conn)
		if !ok {
			return fmt.Errorf("unexpected driver connection type %T", driverConn)
		}
		return c.StartBatchDMLWithOptions(&ExecOptions{
			QueryOptions:   spanner.QueryOptions{RequestTag: "should_not_leak"},
			PropertyValues: []PropertyValue{CreatePropertyValue("non_existent_property", "val")},
		})
	}); err == nil {
		t.Fatal("expected error for invalid property value, got nil")
	}

	assertSubsequentExecRequestOptions(t, ctx, sqlConn, server, "", "", spannerpb.RequestOptions_PRIORITY_UNSPECIFIED)
}

func TestConn_StartBatchDMLWithOptions_EmptyBatch(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, server, teardown := setupTestDBConnection(t)
	defer teardown()

	sqlConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("failed to get connection: %v", err)
	}
	defer silentClose(sqlConn)

	runBatchDMLWithOptions(t, ctx, sqlConn, nil, &ExecOptions{
		QueryOptions: spanner.QueryOptions{
			RequestTag: "empty_req",
			Priority:   spannerpb.RequestOptions_PRIORITY_HIGH,
		},
		TransactionOptions: spanner.TransactionOptions{
			TransactionTag: "empty_tx",
		},
	})

	assertSubsequentExecRequestOptions(t, ctx, sqlConn, server, "", "", spannerpb.RequestOptions_PRIORITY_UNSPECIFIED)
}

func TestConn_StartBatchDMLWithOptions_RetryAbortsDisabled(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, server, teardown := setupTestDBConnection(t)
	defer teardown()

	sqlConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("failed to get connection: %v", err)
	}
	defer silentClose(sqlConn)

	if _, err := sqlConn.ExecContext(ctx, "SET RETRY_ABORTS_INTERNALLY = FALSE"); err != nil {
		t.Fatalf("SET RETRY_ABORTS_INTERNALLY failed: %v", err)
	}
	tx, err := sqlConn.BeginTx(ctx, &sql.TxOptions{})
	if err != nil {
		t.Fatalf("BeginTx failed: %v", err)
	}
	runBatchDMLWithOptions(t, ctx, sqlConn, tx, &ExecOptions{
		QueryOptions: spanner.QueryOptions{
			RequestTag: "no_retry_req",
			Priority:   spannerpb.RequestOptions_PRIORITY_MEDIUM,
		},
		TransactionOptions: spanner.TransactionOptions{
			TransactionTag: "no_retry_tx",
			CommitPriority: spannerpb.RequestOptions_PRIORITY_LOW,
		},
	}, testutil.UpdateBarSetFoo)
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}

	requests := server.TestSpanner.DrainRequestsFromServer()
	batchRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.ExecuteBatchDmlRequest{}))
	if g, w := len(batchRequests), 1; g != w {
		t.Fatalf("ExecuteBatchDmlRequest count mismatch\nGot:  %v\nWant: %v", g, w)
	}
	batchReq := batchRequests[0].(*spannerpb.ExecuteBatchDmlRequest)
	if g, w := batchReq.RequestOptions.GetRequestTag(), "no_retry_req"; g != w {
		t.Errorf("request tag mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := batchReq.RequestOptions.GetTransactionTag(), "no_retry_tx"; g != w {
		t.Errorf("transaction tag mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := batchReq.RequestOptions.GetPriority(), spannerpb.RequestOptions_PRIORITY_MEDIUM; g != w {
		t.Errorf("priority mismatch\nGot:  %v\nWant: %v", g, w)
	}
	commitRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.CommitRequest{}))
	if g, w := len(commitRequests), 1; g != w {
		t.Fatalf("CommitRequest count mismatch\nGot:  %v\nWant: %v", g, w)
	}
	commitReq := commitRequests[0].(*spannerpb.CommitRequest)
	if g, w := commitReq.RequestOptions.GetTransactionTag(), "no_retry_tx"; g != w {
		t.Errorf("commit transaction tag mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := commitReq.RequestOptions.GetPriority(), spannerpb.RequestOptions_PRIORITY_LOW; g != w {
		t.Errorf("commit priority mismatch\nGot:  %v\nWant: %v", g, w)
	}

	assertSubsequentExecRequestOptions(t, ctx, sqlConn, server, "", "", spannerpb.RequestOptions_PRIORITY_UNSPECIFIED)
}

func TestConn_StartBatchDMLWithOptions_StripsDirectedReadOptions(t *testing.T) {
	t.Parallel()

	for _, inTransaction := range []bool{false, true} {
		name := "outside transaction"
		if inTransaction {
			name = "inside transaction"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()
			db, server, teardown := setupTestDBConnection(t)
			defer teardown()

			sqlConn, err := db.Conn(ctx)
			if err != nil {
				t.Fatalf("failed to get connection: %v", err)
			}
			defer silentClose(sqlConn)

			var tx *sql.Tx
			if inTransaction {
				tx, err = sqlConn.BeginTx(ctx, &sql.TxOptions{})
				if err != nil {
					t.Fatalf("BeginTx failed: %v", err)
				}
			}
			directedRead := &spannerpb.DirectedReadOptions{
				Replicas: &spannerpb.DirectedReadOptions_IncludeReplicas_{
					IncludeReplicas: &spannerpb.DirectedReadOptions_IncludeReplicas{
						ReplicaSelections: []*spannerpb.DirectedReadOptions_ReplicaSelection{
							{Location: "us-east1"},
						},
					},
				},
			}
			if err := sqlConn.Raw(func(driverConn any) error {
				c, ok := driverConn.(*conn)
				if !ok {
					return fmt.Errorf("unexpected driver connection type %T", driverConn)
				}
				if err := c.StartBatchDMLWithOptions(&ExecOptions{
					QueryOptions: spanner.QueryOptions{
						RequestTag:          "directed_req",
						DirectedReadOptions: directedRead,
					},
				}); err != nil {
					return err
				}
				if inTransaction {
					rwTx := c.tx.contextTransaction.(*readWriteTransaction)
					if rwTx.batch.options.QueryOptions.DirectedReadOptions != nil {
						return fmt.Errorf("expected DirectedReadOptions to be nil on tx batch")
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("StartBatchDMLWithOptions check failed: %v", err)
			}
			if inTransaction {
				if _, err := tx.ExecContext(ctx, testutil.UpdateBarSetFoo); err != nil {
					t.Fatalf("tx ExecContext failed: %v", err)
				}
			} else {
				if _, err := sqlConn.ExecContext(ctx, testutil.UpdateBarSetFoo); err != nil {
					t.Fatalf("ExecContext failed: %v", err)
				}
			}
			if err := sqlConn.Raw(func(driverConn any) error {
				c, ok := driverConn.(*conn)
				if !ok {
					return fmt.Errorf("unexpected driver connection type %T", driverConn)
				}
				_, err := c.RunDmlBatch(ctx)
				return err
			}); err != nil {
				t.Fatalf("RunDmlBatch failed: %v", err)
			}
			if inTransaction {
				if err := tx.Commit(); err != nil {
					t.Fatalf("Commit failed: %v", err)
				}
			}
			requests := server.TestSpanner.DrainRequestsFromServer()
			batchRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.ExecuteBatchDmlRequest{}))
			if g, w := len(batchRequests), 1; g != w {
				t.Fatalf("ExecuteBatchDmlRequest count mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := batchRequests[0].(*spannerpb.ExecuteBatchDmlRequest).RequestOptions.GetRequestTag(), "directed_req"; g != w {
				t.Errorf("request tag mismatch\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func TestConn_StartBatchDMLWithOptions_AfterSavepointRollback(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, server, teardown := setupTestDBConnection(t)
	defer teardown()

	sqlConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("failed to get connection: %v", err)
	}
	defer silentClose(sqlConn)

	tx, err := sqlConn.BeginTx(ctx, &sql.TxOptions{})
	if err != nil {
		t.Fatalf("BeginTx failed: %v", err)
	}
	if _, err := tx.ExecContext(ctx, testutil.UpdateBarSetFoo, ExecOptions{
		TransactionOptions: spanner.TransactionOptions{TransactionTag: "savepoint_tx_tag"},
	}); err != nil {
		t.Fatalf("initial ExecContext failed: %v", err)
	}
	if _, err := tx.ExecContext(ctx, "SAVEPOINT s1"); err != nil {
		t.Fatalf("SAVEPOINT failed: %v", err)
	}
	if _, err := tx.ExecContext(ctx, testutil.UpdateBarSetFoo); err != nil {
		t.Fatalf("second ExecContext failed: %v", err)
	}
	if _, err := tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT s1"); err != nil {
		t.Fatalf("ROLLBACK TO SAVEPOINT failed: %v", err)
	}

	_ = server.TestSpanner.DrainRequestsFromServer()
	runBatchDMLWithOptions(t, ctx, sqlConn, tx, &ExecOptions{
		QueryOptions: spanner.QueryOptions{
			RequestTag: "after_sp_req",
			Priority:   spannerpb.RequestOptions_PRIORITY_HIGH,
		},
	}, testutil.UpdateBarSetFoo)
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}

	requests := server.TestSpanner.DrainRequestsFromServer()
	batchRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.ExecuteBatchDmlRequest{}))
	if g, w := len(batchRequests), 1; g != w {
		t.Fatalf("ExecuteBatchDmlRequest count mismatch\nGot:  %v\nWant: %v", g, w)
	}
	batchReq := batchRequests[0].(*spannerpb.ExecuteBatchDmlRequest)
	if g, w := batchReq.RequestOptions.GetRequestTag(), "after_sp_req"; g != w {
		t.Errorf("request tag mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := batchReq.RequestOptions.GetTransactionTag(), "savepoint_tx_tag"; g != w {
		t.Errorf("transaction tag mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := batchReq.RequestOptions.GetPriority(), spannerpb.RequestOptions_PRIORITY_HIGH; g != w {
		t.Errorf("priority mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConn_StartBatchDMLWithOptions_ExecuteBatchDmlAbortedRetry(t *testing.T) {
	t.Parallel()

	for _, inTransaction := range []bool{false, true} {
		name := "outside transaction"
		if inTransaction {
			name = "inside transaction"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()
			db, server, teardown := setupTestDBConnection(t)
			defer teardown()

			sqlConn, err := db.Conn(ctx)
			if err != nil {
				t.Fatalf("failed to get connection: %v", err)
			}
			defer silentClose(sqlConn)

			server.TestSpanner.PutExecutionTime(testutil.MethodExecuteBatchDml, testutil.SimulatedExecutionTime{
				Errors: []error{status.Error(codes.Aborted, "Aborted")},
			})

			var tx *sql.Tx
			if inTransaction {
				tx, err = sqlConn.BeginTx(ctx, &sql.TxOptions{})
				if err != nil {
					t.Fatalf("BeginTx failed: %v", err)
				}
			}
			runBatchDMLWithOptions(t, ctx, sqlConn, tx, &ExecOptions{
				QueryOptions: spanner.QueryOptions{
					RequestTag: "batch_abort_req",
					Priority:   spannerpb.RequestOptions_PRIORITY_HIGH,
				},
				TransactionOptions: spanner.TransactionOptions{
					TransactionTag: "batch_abort_tx",
				},
			}, testutil.UpdateBarSetFoo)
			if inTransaction {
				if err := tx.Commit(); err != nil {
					t.Fatalf("Commit failed: %v", err)
				}
			}

			requests := server.TestSpanner.DrainRequestsFromServer()
			batchRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.ExecuteBatchDmlRequest{}))
			if g, w := len(batchRequests), 2; g != w {
				t.Fatalf("ExecuteBatchDmlRequest count mismatch\nGot:  %v\nWant: %v", g, w)
			}
			for i, req := range batchRequests {
				batchReq := req.(*spannerpb.ExecuteBatchDmlRequest)
				if g, w := batchReq.RequestOptions.GetRequestTag(), "batch_abort_req"; g != w {
					t.Errorf("attempt %d request tag mismatch\nGot:  %v\nWant: %v", i, g, w)
				}
				if g, w := batchReq.RequestOptions.GetTransactionTag(), "batch_abort_tx"; g != w {
					t.Errorf("attempt %d transaction tag mismatch\nGot:  %v\nWant: %v", i, g, w)
				}
				if g, w := batchReq.RequestOptions.GetPriority(), spannerpb.RequestOptions_PRIORITY_HIGH; g != w {
					t.Errorf("attempt %d priority mismatch\nGot:  %v\nWant: %v", i, g, w)
				}
			}
			commitRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.CommitRequest{}))
			if g, w := len(commitRequests), 1; g != w {
				t.Fatalf("CommitRequest count mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := commitRequests[0].(*spannerpb.CommitRequest).RequestOptions.GetTransactionTag(), "batch_abort_tx"; g != w {
				t.Errorf("commit transaction tag mismatch\nGot:  %v\nWant: %v", g, w)
			}

			assertSubsequentExecRequestOptions(t, ctx, sqlConn, server, "", "", spannerpb.RequestOptions_PRIORITY_UNSPECIFIED)
		})
	}
}

func TestConn_StartBatchDMLWithOptions_InTransaction_AbortedRetry(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, server, teardown := setupTestDBConnection(t)
	defer teardown()

	sqlConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("failed to get connection: %v", err)
	}
	defer silentClose(sqlConn)

	server.TestSpanner.PutExecutionTime(testutil.MethodCommitTransaction, testutil.SimulatedExecutionTime{
		Errors: []error{status.Error(codes.Aborted, "Aborted")},
	})

	tx, err := sqlConn.BeginTx(ctx, &sql.TxOptions{})
	if err != nil {
		t.Fatalf("BeginTx failed: %v", err)
	}
	if err := sqlConn.Raw(func(driverConn any) error {
		c, ok := driverConn.(*conn)
		if !ok {
			return fmt.Errorf("unexpected driver connection type %T", driverConn)
		}
		return c.StartBatchDMLWithOptions(&ExecOptions{
			QueryOptions: spanner.QueryOptions{
				RequestTag: "retry_batch_req",
				Priority:   spannerpb.RequestOptions_PRIORITY_HIGH,
			},
			TransactionOptions: spanner.TransactionOptions{
				TransactionTag: "retry_batch_tx",
			},
		})
	}); err != nil {
		t.Fatalf("StartBatchDMLWithOptions failed: %v", err)
	}
	if _, err := tx.ExecContext(ctx, testutil.UpdateBarSetFoo); err != nil {
		t.Fatalf("ExecContext failed: %v", err)
	}
	if err := sqlConn.Raw(func(driverConn any) error {
		c, ok := driverConn.(*conn)
		if !ok {
			return fmt.Errorf("unexpected driver connection type %T", driverConn)
		}
		_, err := c.RunDmlBatch(ctx)
		return err
	}); err != nil {
		t.Fatalf("RunDmlBatch failed: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}

	requests := server.TestSpanner.DrainRequestsFromServer()
	batchRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.ExecuteBatchDmlRequest{}))
	if g, w := len(batchRequests), 2; g != w {
		t.Fatalf("ExecuteBatchDmlRequest count mismatch\nGot:  %v\nWant: %v", g, w)
	}
	for i, req := range batchRequests {
		batchReq := req.(*spannerpb.ExecuteBatchDmlRequest)
		if g, w := batchReq.RequestOptions.GetRequestTag(), "retry_batch_req"; g != w {
			t.Errorf("attempt %d request tag mismatch\nGot:  %v\nWant: %v", i, g, w)
		}
		if g, w := batchReq.RequestOptions.GetTransactionTag(), "retry_batch_tx"; g != w {
			t.Errorf("attempt %d transaction tag mismatch\nGot:  %v\nWant: %v", i, g, w)
		}
		if g, w := batchReq.RequestOptions.GetPriority(), spannerpb.RequestOptions_PRIORITY_HIGH; g != w {
			t.Errorf("attempt %d priority mismatch\nGot:  %v\nWant: %v", i, g, w)
		}
	}
	commitRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.CommitRequest{}))
	if g, w := len(commitRequests), 2; g != w {
		t.Fatalf("CommitRequest count mismatch\nGot:  %v\nWant: %v", g, w)
	}
	finalCommit := commitRequests[1].(*spannerpb.CommitRequest)
	if g, w := finalCommit.RequestOptions.GetTransactionTag(), "retry_batch_tx"; g != w {
		t.Errorf("final commit transaction tag mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConn_WriteMutationsWithOptions_OutsideTransaction(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, server, teardown := setupTestDBConnection(t)
	defer teardown()

	sqlConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("failed to get connection: %v", err)
	}
	defer silentClose(sqlConn)

	mutation := spanner.Insert("my_table", []string{"id", "value"}, []any{"1", "One"})
	var commitResp *spanner.CommitResponse
	if err := sqlConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		var writeErr error
		commitResp, writeErr = c.WriteMutationsWithOptions(ctx, []*spanner.Mutation{mutation}, &spannerpb.RequestOptions{
			TransactionTag: "mut_tx_tag",
			Priority:       spannerpb.RequestOptions_PRIORITY_LOW,
		})
		return writeErr
	}); err != nil {
		t.Fatalf("WriteMutationsWithOptions failed: %v", err)
	}
	if commitResp == nil || commitResp.CommitTs.IsZero() {
		t.Fatalf("expected non-zero commit timestamp, got: %v", commitResp)
	}

	requests := server.TestSpanner.DrainRequestsFromServer()
	commitRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.CommitRequest{}))
	if g, w := len(commitRequests), 1; g != w {
		t.Fatalf("CommitRequest count mismatch\nGot:  %v\nWant: %v", g, w)
	}
	commitRequest := commitRequests[0].(*spannerpb.CommitRequest)
	if g, w := commitRequest.RequestOptions.GetTransactionTag(), "mut_tx_tag"; g != w {
		t.Errorf("commit transaction tag mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := commitRequest.RequestOptions.GetPriority(), spannerpb.RequestOptions_PRIORITY_LOW; g != w {
		t.Errorf("commit priority mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := len(commitRequest.Mutations), 1; g != w {
		t.Errorf("mutation count mismatch\nGot:  %v\nWant: %v", g, w)
	}

	// Verify transaction_tag did not leak onto the connection.
	if _, err := sqlConn.ExecContext(ctx, testutil.UpdateBarSetFoo); err != nil {
		t.Fatalf("subsequent ExecContext failed: %v", err)
	}
	requests = server.TestSpanner.DrainRequestsFromServer()
	execRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.ExecuteSqlRequest{}))
	if g, w := len(execRequests), 1; g != w {
		t.Fatalf("ExecuteSqlRequest count mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := execRequests[0].(*spannerpb.ExecuteSqlRequest).RequestOptions.GetTransactionTag(), ""; g != w {
		t.Errorf("leaked transaction tag\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := execRequests[0].(*spannerpb.ExecuteSqlRequest).RequestOptions.GetPriority(), spannerpb.RequestOptions_PRIORITY_UNSPECIFIED; g != w {
		t.Errorf("leaked priority\nGot:  %v\nWant: %v", g, w)
	}
	for i, req := range testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.CommitRequest{})) {
		if g, w := req.(*spannerpb.CommitRequest).RequestOptions.GetPriority(), spannerpb.RequestOptions_PRIORITY_UNSPECIFIED; g != w {
			t.Errorf("commit %d leaked priority\nGot:  %v\nWant: %v", i, g, w)
		}
	}
}

func TestConn_WriteMutationsWithOptions_InTransaction_AbortedRetry(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, server, teardown := setupTestDBConnection(t)
	defer teardown()

	sqlConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("failed to get connection: %v", err)
	}
	defer silentClose(sqlConn)

	abortedSt, _ := status.New(codes.Aborted, "Aborted").WithDetails(&errdetails.RetryInfo{RetryDelay: durationpb.New(time.Nanosecond)})
	server.TestSpanner.PutExecutionTime(testutil.MethodCommitTransaction, testutil.SimulatedExecutionTime{
		Errors: []error{abortedSt.Err()},
	})

	tx, err := sqlConn.BeginTx(ctx, &sql.TxOptions{})
	if err != nil {
		t.Fatalf("BeginTx failed: %v", err)
	}
	mutation := spanner.Insert("my_table", []string{"id", "value"}, []any{"1", "One"})
	if err := sqlConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		_, writeErr := c.WriteMutationsWithOptions(ctx, []*spanner.Mutation{mutation}, &spannerpb.RequestOptions{
			TransactionTag: "tx_mut_tag",
			Priority:       spannerpb.RequestOptions_PRIORITY_MEDIUM,
		})
		return writeErr
	}); err != nil {
		t.Fatalf("WriteMutationsWithOptions failed: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}

	requests := server.TestSpanner.DrainRequestsFromServer()
	commitRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.CommitRequest{}))
	if g, w := len(commitRequests), 2; g != w {
		t.Fatalf("CommitRequest count mismatch\nGot:  %v\nWant: %v", g, w)
	}
	finalCommit := commitRequests[1].(*spannerpb.CommitRequest)
	if g, w := finalCommit.RequestOptions.GetTransactionTag(), "tx_mut_tag"; g != w {
		t.Errorf("final commit transaction tag mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := finalCommit.RequestOptions.GetPriority(), spannerpb.RequestOptions_PRIORITY_MEDIUM; g != w {
		t.Errorf("final commit priority mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := len(finalCommit.Mutations), 1; g != w {
		t.Errorf("final commit mutation count mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConn_WriteMutationsWithOptions_PrecedenceOutsideTransaction(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, server, teardown := setupTestDBConnection(t)
	defer teardown()

	sqlConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("failed to get connection: %v", err)
	}
	defer silentClose(sqlConn)

	mutation := spanner.Insert("my_table", []string{"id", "value"}, []any{"1", "One"})

	// SET COMMIT_PRIORITY + SET TRANSACTION_TAG are used when RequestOptions fields are unset.
	if _, err := sqlConn.ExecContext(ctx, "SET COMMIT_PRIORITY = 'HIGH'"); err != nil {
		t.Fatalf("SET COMMIT_PRIORITY failed: %v", err)
	}
	if _, err := sqlConn.ExecContext(ctx, "SET TRANSACTION_TAG = 'set_mut_tag'"); err != nil {
		t.Fatalf("SET TRANSACTION_TAG failed: %v", err)
	}
	if err := sqlConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		_, writeErr := c.WriteMutationsWithOptions(ctx, []*spanner.Mutation{mutation}, &spannerpb.RequestOptions{})
		return writeErr
	}); err != nil {
		t.Fatalf("WriteMutationsWithOptions fallback failed: %v", err)
	}

	// Explicit RequestOptions override SET TRANSACTION_TAG and SET COMMIT_PRIORITY.
	if _, err := sqlConn.ExecContext(ctx, "SET TRANSACTION_TAG = 'set_overridden'"); err != nil {
		t.Fatalf("SET TRANSACTION_TAG failed: %v", err)
	}
	if err := sqlConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		_, writeErr := c.WriteMutationsWithOptions(ctx, []*spanner.Mutation{mutation}, &spannerpb.RequestOptions{
			TransactionTag: "explicit_mut_tag",
			Priority:       spannerpb.RequestOptions_PRIORITY_LOW,
		})
		return writeErr
	}); err != nil {
		t.Fatalf("WriteMutationsWithOptions override failed: %v", err)
	}

	// Empty RequestOptions resets explicit override and keeps connection SET COMMIT_PRIORITY without leaking SET TRANSACTION_TAG.
	if err := sqlConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		_, writeErr := c.WriteMutationsWithOptions(ctx, []*spanner.Mutation{mutation}, nil)
		return writeErr
	}); err != nil {
		t.Fatalf("WriteMutationsWithOptions nil options failed: %v", err)
	}

	requests := server.TestSpanner.DrainRequestsFromServer()
	commitRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.CommitRequest{}))
	if g, w := len(commitRequests), 3; g != w {
		t.Fatalf("CommitRequest count mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := commitRequests[0].(*spannerpb.CommitRequest).RequestOptions.GetTransactionTag(), "set_mut_tag"; g != w {
		t.Errorf("first commit transaction tag mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := commitRequests[0].(*spannerpb.CommitRequest).RequestOptions.GetPriority(), spannerpb.RequestOptions_PRIORITY_HIGH; g != w {
		t.Errorf("first commit priority mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := commitRequests[1].(*spannerpb.CommitRequest).RequestOptions.GetTransactionTag(), "explicit_mut_tag"; g != w {
		t.Errorf("second commit transaction tag mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := commitRequests[1].(*spannerpb.CommitRequest).RequestOptions.GetPriority(), spannerpb.RequestOptions_PRIORITY_LOW; g != w {
		t.Errorf("second commit priority mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := commitRequests[2].(*spannerpb.CommitRequest).RequestOptions.GetTransactionTag(), ""; g != w {
		t.Errorf("third commit leaked transaction tag\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := commitRequests[2].(*spannerpb.CommitRequest).RequestOptions.GetPriority(), spannerpb.RequestOptions_PRIORITY_HIGH; g != w {
		t.Errorf("third commit priority mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConn_WriteMutationsWithOptions_ReadOnlyTransactionRejected(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, server, teardown := setupTestDBConnection(t)
	defer teardown()

	sqlConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("failed to get connection: %v", err)
	}
	defer silentClose(sqlConn)

	tx, err := sqlConn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("BeginTx(ReadOnly) failed: %v", err)
	}
	mutation := spanner.Insert("my_table", []string{"id", "value"}, []any{"1", "One"})
	if err := sqlConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		_, writeErr := c.WriteMutationsWithOptions(ctx, []*spanner.Mutation{mutation}, &spannerpb.RequestOptions{
			TransactionTag: "ro_mut_tag",
			Priority:       spannerpb.RequestOptions_PRIORITY_HIGH,
		})
		return writeErr
	}); err == nil {
		t.Fatal("expected error calling WriteMutationsWithOptions in read-only transaction, got nil")
	} else if g, w := spanner.ErrCode(err), codes.FailedPrecondition; g != w {
		t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}
	_ = server.TestSpanner.DrainRequestsFromServer()

	// Next statement must not inherit ro_mut_tag or priority.
	if _, err := sqlConn.ExecContext(ctx, testutil.UpdateBarSetFoo); err != nil {
		t.Fatalf("subsequent ExecContext failed: %v", err)
	}
	requests := server.TestSpanner.DrainRequestsFromServer()
	execRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.ExecuteSqlRequest{}))
	if g, w := len(execRequests), 1; g != w {
		t.Fatalf("ExecuteSqlRequest count mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := execRequests[0].(*spannerpb.ExecuteSqlRequest).RequestOptions.GetTransactionTag(), ""; g != w {
		t.Errorf("leaked transaction tag\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := execRequests[0].(*spannerpb.ExecuteSqlRequest).RequestOptions.GetPriority(), spannerpb.RequestOptions_PRIORITY_UNSPECIFIED; g != w {
		t.Errorf("leaked priority\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConn_BeginReadWriteTransaction_FailedDoesNotMutateState(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, server, teardown := setupTestDBConnection(t)
	defer teardown()

	sqlConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("failed to get connection: %v", err)
	}
	defer silentClose(sqlConn)

	// Start a read-write transaction with an initial tag and priority.
	if err := sqlConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		_, beginErr := c.BeginReadWriteTransaction(ctx, &ReadWriteTransactionOptions{
			TransactionOptions: spanner.TransactionOptions{
				TransactionTag: "orig_tx_tag",
				CommitPriority: spannerpb.RequestOptions_PRIORITY_LOW,
			},
		}, func() {})
		return beginErr
	}); err != nil {
		t.Fatalf("initial BeginReadWriteTransaction failed: %v", err)
	}

	// Attempting a nested BeginReadWriteTransaction must fail without overwriting the active transaction's options.
	if err := sqlConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		_, beginErr := c.BeginReadWriteTransaction(ctx, &ReadWriteTransactionOptions{
			TransactionOptions: spanner.TransactionOptions{
				TransactionTag: "overwrite_tx_tag",
				CommitPriority: spannerpb.RequestOptions_PRIORITY_HIGH,
			},
		}, func() {})
		return beginErr
	}); err == nil {
		t.Fatal("expected error on nested BeginReadWriteTransaction, got nil")
	}

	if _, err := sqlConn.ExecContext(ctx, testutil.UpdateBarSetFoo); err != nil {
		t.Fatalf("ExecContext failed: %v", err)
	}
	if err := sqlConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		_, commitErr := c.Commit(ctx)
		return commitErr
	}); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}

	requests := server.TestSpanner.DrainRequestsFromServer()
	commitRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.CommitRequest{}))
	if g, w := len(commitRequests), 1; g != w {
		t.Fatalf("CommitRequest count mismatch\nGot:  %v\nWant: %v", g, w)
	}
	commitReq := commitRequests[0].(*spannerpb.CommitRequest)
	if g, w := commitReq.RequestOptions.GetTransactionTag(), "orig_tx_tag"; g != w {
		t.Errorf("commit transaction tag mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := commitReq.RequestOptions.GetPriority(), spannerpb.RequestOptions_PRIORITY_LOW; g != w {
		t.Errorf("commit priority mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConn_WriteMutationsWithOptions_DoesNotClearStatementTag(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, server, teardown := setupTestDBConnection(t)
	defer teardown()

	sqlConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("failed to get connection: %v", err)
	}
	defer silentClose(sqlConn)

	if _, err := sqlConn.ExecContext(ctx, "SET STATEMENT_TAG = 'preserved_stmt_tag'"); err != nil {
		t.Fatalf("SET STATEMENT_TAG failed: %v", err)
	}
	mutation := spanner.Insert("my_table", []string{"id", "value"}, []any{"1", "One"})
	if err := sqlConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		_, writeErr := c.WriteMutationsWithOptions(ctx, []*spanner.Mutation{mutation}, &spannerpb.RequestOptions{
			TransactionTag: "mut_tx_tag",
			Priority:       spannerpb.RequestOptions_PRIORITY_LOW,
		})
		return writeErr
	}); err != nil {
		t.Fatalf("WriteMutationsWithOptions failed: %v", err)
	}
	if _, err := sqlConn.ExecContext(ctx, testutil.UpdateBarSetFoo); err != nil {
		t.Fatalf("ExecContext failed: %v", err)
	}

	requests := server.TestSpanner.DrainRequestsFromServer()
	execRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.ExecuteSqlRequest{}))
	if g, w := len(execRequests), 1; g != w {
		t.Fatalf("ExecuteSqlRequest count mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := execRequests[0].(*spannerpb.ExecuteSqlRequest).RequestOptions.GetRequestTag(), "preserved_stmt_tag"; g != w {
		t.Errorf("statement tag mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := execRequests[0].(*spannerpb.ExecuteSqlRequest).RequestOptions.GetTransactionTag(), ""; g != w {
		t.Errorf("leaked transaction tag\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConn_WriteMutationsWithOptions_AlreadyActivatedTransaction(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, server, teardown := setupTestDBConnection(t)
	defer teardown()

	sqlConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("failed to get connection: %v", err)
	}
	defer silentClose(sqlConn)

	if _, err := sqlConn.ExecContext(ctx, "SET TRANSACTION_TAG = 'initial_tx_tag'"); err != nil {
		t.Fatalf("SET TRANSACTION_TAG failed: %v", err)
	}
	tx, err := sqlConn.BeginTx(ctx, &sql.TxOptions{})
	if err != nil {
		t.Fatalf("BeginTx failed: %v", err)
	}
	// First statement activates the transaction on Spanner with 'initial_tx_tag'.
	if _, err := tx.ExecContext(ctx, testutil.UpdateBarSetFoo); err != nil {
		t.Fatalf("ExecContext failed: %v", err)
	}
	mutation := spanner.Insert("my_table", []string{"id", "value"}, []any{"1", "One"})
	if err := sqlConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		_, writeErr := c.WriteMutationsWithOptions(ctx, []*spanner.Mutation{mutation}, &spannerpb.RequestOptions{
			TransactionTag: "later_mut_tag",
			Priority:       spannerpb.RequestOptions_PRIORITY_HIGH,
		})
		return writeErr
	}); err != nil {
		t.Fatalf("WriteMutationsWithOptions failed: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}

	requests := server.TestSpanner.DrainRequestsFromServer()
	commitRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.CommitRequest{}))
	if g, w := len(commitRequests), 1; g != w {
		t.Fatalf("CommitRequest count mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := commitRequests[0].(*spannerpb.CommitRequest).RequestOptions.GetTransactionTag(), "initial_tx_tag"; g != w {
		t.Errorf("commit transaction tag mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConn_WriteMutationsWithOptions_BufferWriteErrorRestoresState(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, server, teardown := setupTestDBConnection(t)
	defer teardown()

	sqlConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("failed to get connection: %v", err)
	}
	defer silentClose(sqlConn)

	if err := sqlConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		_, beginErr := c.BeginReadWriteTransaction(ctx, &ReadWriteTransactionOptions{
			TransactionOptions: spanner.TransactionOptions{
				TransactionTag: "orig_sp_tag",
				CommitPriority: spannerpb.RequestOptions_PRIORITY_LOW,
			},
		}, func() {})
		return beginErr
	}); err != nil {
		t.Fatalf("BeginReadWriteTransaction failed: %v", err)
	}
	if _, err := sqlConn.ExecContext(ctx, "SAVEPOINT sp1"); err != nil {
		t.Fatalf("SAVEPOINT sp1 failed: %v", err)
	}
	// Put rwTx into ReplayFailed state so BufferWrite fails while a savepoint recovery is still possible.
	if err := sqlConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		rwTx := c.tx.contextTransaction.(*readWriteTransaction)
		rwTx.state = readWriteTxStateReplayFailed
		rwTx.rwTx = nil
		_, writeErr := c.WriteMutationsWithOptions(ctx, []*spanner.Mutation{
			spanner.Insert("my_table", []string{"id", "value"}, []any{"1", "One"}),
		}, &spannerpb.RequestOptions{
			TransactionTag: "failed_mut_tag",
			Priority:       spannerpb.RequestOptions_PRIORITY_HIGH,
		})
		return writeErr
	}); err == nil {
		t.Fatal("expected BufferWrite error in ReplayFailed state, got nil")
	}
	if _, err := sqlConn.ExecContext(ctx, "ROLLBACK TO SAVEPOINT sp1"); err != nil {
		t.Fatalf("ROLLBACK TO SAVEPOINT sp1 failed: %v", err)
	}
	if err := sqlConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		_, commitErr := c.Commit(ctx)
		return commitErr
	}); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}

	requests := server.TestSpanner.DrainRequestsFromServer()
	commitRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.CommitRequest{}))
	if g, w := len(commitRequests), 1; g != w {
		t.Fatalf("CommitRequest count mismatch\nGot:  %v\nWant: %v", g, w)
	}
	commitReq := commitRequests[0].(*spannerpb.CommitRequest)
	if g, w := commitReq.RequestOptions.GetTransactionTag(), "orig_sp_tag"; g != w {
		t.Errorf("commit transaction tag mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := commitReq.RequestOptions.GetPriority(), spannerpb.RequestOptions_PRIORITY_LOW; g != w {
		t.Errorf("commit priority mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConn_WriteMutationsWithOptions_PostgresFailedTxStateE(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, server, teardown := setupTestDBConnectionWithDialect(t, databasepb.DatabaseDialect_POSTGRESQL)
	defer teardown()

	sqlConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("failed to get connection: %v", err)
	}
	defer silentClose(sqlConn)

	if err := sqlConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		c.state.SetInErrorTxBehavior(connectionstate.InErrorTxBehaviorEnforceInErrorState)
		_, beginErr := c.BeginReadWriteTransaction(ctx, &ReadWriteTransactionOptions{}, func() {})
		return beginErr
	}); err != nil {
		t.Fatalf("BeginReadWriteTransaction failed: %v", err)
	}

	server.TestSpanner.PutStatementResult("UPDATE invalid SET x = 1", &testutil.StatementResult{
		Type: testutil.StatementResultError,
		Err:  status.Error(codes.InvalidArgument, "syntax error"),
	})
	if _, err := sqlConn.ExecContext(ctx, "UPDATE invalid SET x = 1"); err == nil {
		t.Fatal("expected error from invalid SQL, got nil")
	}

	if err := sqlConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		_, writeErr := c.WriteMutationsWithOptions(ctx, []*spanner.Mutation{
			spanner.Insert("my_table", []string{"id", "value"}, []any{"1", "One"}),
		}, &spannerpb.RequestOptions{
			TransactionTag: "pg_err_tag",
			Priority:       spannerpb.RequestOptions_PRIORITY_HIGH,
		})
		return writeErr
	}); err == nil {
		t.Fatal("expected error calling WriteMutationsWithOptions in PG error state, got nil")
	} else if g, w := spanner.ErrCode(err), codes.FailedPrecondition; g != w {
		t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
	}

	if err := sqlConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		return c.Rollback(ctx)
	}); err != nil {
		t.Fatalf("Rollback failed: %v", err)
	}
	_ = server.TestSpanner.DrainRequestsFromServer()

	if _, err := sqlConn.ExecContext(ctx, testutil.UpdateBarSetFoo); err != nil {
		t.Fatalf("subsequent ExecContext failed: %v", err)
	}
	requests := server.TestSpanner.DrainRequestsFromServer()
	execRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.ExecuteSqlRequest{}))
	if g, w := len(execRequests), 1; g != w {
		t.Fatalf("ExecuteSqlRequest count mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := execRequests[0].(*spannerpb.ExecuteSqlRequest).RequestOptions.GetTransactionTag(), ""; g != w {
		t.Errorf("leaked transaction tag\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := execRequests[0].(*spannerpb.ExecuteSqlRequest).RequestOptions.GetPriority(), spannerpb.RequestOptions_PRIORITY_UNSPECIFIED; g != w {
		t.Errorf("leaked priority\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConn_BeginReadOnlyTransaction_NilAndFailedDoesNotMutateState(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, _, teardown := setupTestDBConnection(t)
	defer teardown()

	sqlConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("failed to get connection: %v", err)
	}
	defer silentClose(sqlConn)

	// Calling BeginReadOnlyTransaction(nil) succeeds and commits cleanly.
	if err := sqlConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		if _, err := c.BeginReadOnlyTransaction(ctx, nil, func() {}); err != nil {
			return err
		}
		_, err := c.Commit(ctx)
		return err
	}); err != nil {
		t.Fatalf("BeginReadOnlyTransaction(nil) failed: %v", err)
	}

	// Failed nested BeginReadOnlyTransaction must not mutate BeginTransactionOption or staleness.
	if err := sqlConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		if _, err := c.BeginReadWriteTransaction(ctx, nil, func() {}); err != nil {
			return err
		}
		_, roErr := c.BeginReadOnlyTransaction(ctx, &ReadOnlyTransactionOptions{
			BeginTransactionOption: spanner.ExplicitBeginTransaction,
		}, func() {})
		if roErr == nil {
			return fmt.Errorf("expected error for nested BeginReadOnlyTransaction")
		}
		if g, w := propertyBeginTransactionOption.GetValueOrDefault(c.state), spanner.InlinedBeginTransaction; g != w {
			return fmt.Errorf("begin_transaction_option mutated on failed BeginReadOnlyTransaction\nGot:  %v\nWant: %v", g, w)
		}
		return c.Rollback(ctx)
	}); err != nil {
		t.Fatalf("nested BeginReadOnlyTransaction check failed: %v", err)
	}
}

func TestConn_ExplicitBeginTransaction_WithMutationAndBeginOptions(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, server, teardown := setupTestDBConnection(t)
	defer teardown()

	sqlConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("failed to get connection: %v", err)
	}
	defer silentClose(sqlConn)

	if _, err := sqlConn.ExecContext(ctx, "SET BEGIN_TRANSACTION_OPTION = 'ExplicitBeginTransaction'"); err != nil {
		t.Fatalf("SET BEGIN_TRANSACTION_OPTION failed: %v", err)
	}

	// Case 1: BeginReadWriteTransaction + Execute + Commit sends tag on BeginTransactionRequest and tag+priority on CommitRequest.
	if err := sqlConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		_, beginErr := c.BeginReadWriteTransaction(ctx, &ReadWriteTransactionOptions{
			TransactionOptions: spanner.TransactionOptions{
				TransactionTag: "explicit_begin_tx",
				CommitPriority: spannerpb.RequestOptions_PRIORITY_HIGH,
			},
		}, func() {})
		return beginErr
	}); err != nil {
		t.Fatalf("BeginReadWriteTransaction failed: %v", err)
	}
	if _, err := sqlConn.ExecContext(ctx, testutil.UpdateBarSetFoo); err != nil {
		t.Fatalf("ExecContext failed: %v", err)
	}
	if err := sqlConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		_, commitErr := c.Commit(ctx)
		return commitErr
	}); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}

	// Case 2: Unactivated tx + WriteMutationsWithOptions buffers mutation and sends tag on BeginTransactionRequest and CommitRequest.
	if err := sqlConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		_, beginErr := c.BeginReadWriteTransaction(ctx, &ReadWriteTransactionOptions{}, func() {})
		if beginErr != nil {
			return beginErr
		}
		if _, writeErr := c.WriteMutationsWithOptions(ctx, []*spanner.Mutation{
			spanner.Insert("my_table", []string{"id", "value"}, []any{"1", "One"}),
		}, &spannerpb.RequestOptions{
			TransactionTag: "explicit_mut_tx",
			Priority:       spannerpb.RequestOptions_PRIORITY_MEDIUM,
		}); writeErr != nil {
			return writeErr
		}
		_, commitErr := c.Commit(ctx)
		return commitErr
	}); err != nil {
		t.Fatalf("ExplicitBeginTransaction + WriteMutationsWithOptions failed: %v", err)
	}

	requests := server.TestSpanner.DrainRequestsFromServer()
	beginRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.BeginTransactionRequest{}))
	if g, w := len(beginRequests), 2; g != w {
		t.Fatalf("BeginTransactionRequest count mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := beginRequests[0].(*spannerpb.BeginTransactionRequest).RequestOptions.GetTransactionTag(), "explicit_begin_tx"; g != w {
		t.Errorf("first BeginTransactionRequest tag mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := beginRequests[1].(*spannerpb.BeginTransactionRequest).RequestOptions.GetTransactionTag(), "explicit_mut_tx"; g != w {
		t.Errorf("second BeginTransactionRequest tag mismatch\nGot:  %v\nWant: %v", g, w)
	}
	commitRequests := testutil.RequestsOfType(requests, reflect.TypeOf(&spannerpb.CommitRequest{}))
	if g, w := len(commitRequests), 2; g != w {
		t.Fatalf("CommitRequest count mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := commitRequests[0].(*spannerpb.CommitRequest).RequestOptions.GetPriority(), spannerpb.RequestOptions_PRIORITY_HIGH; g != w {
		t.Errorf("first CommitRequest priority mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := commitRequests[1].(*spannerpb.CommitRequest).RequestOptions.GetPriority(), spannerpb.RequestOptions_PRIORITY_MEDIUM; g != w {
		t.Errorf("second CommitRequest priority mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestConn_BeginTransactions_CloseCallback_MockServer(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name       string
		isReadOnly bool
	}{
		{
			name:       "ReadWrite",
			isReadOnly: false,
		},
		{
			name:       "ReadOnly",
			isReadOnly: true,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			db, _, teardown := setupTestDBConnection(t)
			defer teardown()

			ctx := context.Background()
			connection, err := db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer silentClose(connection)

			closeCalls := 0
			var driverTransaction driver.Tx
			if err := connection.Raw(func(driverConn any) error {
				rawConn, ok := driverConn.(*conn)
				if !ok {
					return fmt.Errorf("not a *conn")
				}
				var beginErr error
				if testCase.isReadOnly {
					driverTransaction, beginErr = rawConn.BeginReadOnlyTransaction(ctx, &ReadOnlyTransactionOptions{}, func() {
						closeCalls++
					})
				} else {
					driverTransaction, beginErr = rawConn.BeginReadWriteTransaction(ctx, &ReadWriteTransactionOptions{}, func() {
						closeCalls++
					})
				}
				return beginErr
			}); err != nil {
				t.Fatal(err)
			}

			// Execute a query to activate the transaction on the mock server, then commit it.
			if err := connection.Raw(func(driverConn any) error {
				queryer, ok := driverConn.(driver.QueryerContext)
				if !ok {
					return fmt.Errorf("driverConn does not implement QueryerContext")
				}
				rows, queryErr := queryer.QueryContext(ctx, testutil.SelectFooFromBar, nil)
				if queryErr != nil {
					return queryErr
				}
				_ = rows.Close()
				return driverTransaction.Commit()
			}); err != nil {
				t.Fatal(err)
			}

			if g, w := closeCalls, 1; g != w {
				t.Fatalf("close callback count mismatch\nGot:  %v\nWant: %v", g, w)
			}

			// A subsequent standard BeginTx on the same connection must not re-invoke the callback.
			nextTransaction, err := connection.BeginTx(ctx, &sql.TxOptions{ReadOnly: testCase.isReadOnly})
			if err != nil {
				t.Fatal(err)
			}
			if err := nextTransaction.Commit(); err != nil {
				t.Fatal(err)
			}
			if g, w := closeCalls, 1; g != w {
				t.Errorf("close callback count changed after subsequent BeginTx\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func assertReadOnlySessionMutationsFail(t *testing.T, ctx context.Context, conn *sql.Conn, prop string, wantCode codes.Code) {
	t.Helper()

	statements := []string{
		fmt.Sprintf("RESET %s", prop),
		fmt.Sprintf("RESET %s", strings.ToUpper(prop)),
		fmt.Sprintf("SET %s = 'foo'", prop),
		fmt.Sprintf("SET %s = DEFAULT", prop),
		fmt.Sprintf("SET %s = NULL", prop),
		fmt.Sprintf("SET %s = 'null'", prop),
		fmt.Sprintf("SET %s = 'default'", prop),
		fmt.Sprintf("SET LOCAL %s = DEFAULT", prop),
		fmt.Sprintf("SET LOCAL %s = NULL", prop),
		fmt.Sprintf("SET LOCAL %s = 'foo'", prop),
	}
	for _, stmt := range statements {
		if _, err := conn.ExecContext(ctx, stmt); err == nil {
			t.Errorf("ExecContext: expected error for %q, got nil", stmt)
		} else if g, w := spanner.ErrCode(err), wantCode; g != w {
			t.Errorf("ExecContext error code mismatch for %q\nGot:  %v\nWant: %v (err: %v)", stmt, g, w, err)
		}
		if rows, err := conn.QueryContext(ctx, stmt); err == nil {
			_ = rows.Close()
			t.Errorf("QueryContext: expected error for %q, got nil", stmt)
		} else if g, w := spanner.ErrCode(err), wantCode; g != w {
			t.Errorf("QueryContext error code mismatch for %q\nGot:  %v\nWant: %v (err: %v)", stmt, g, w, err)
		}
	}
}

func assertPGReadOnlySessionSyntaxFails(t *testing.T, ctx context.Context, conn *sql.Conn, prop string, wantCode codes.Code) {
	t.Helper()

	statements := []string{
		fmt.Sprintf("SET SESSION %s = NULL", prop),
		fmt.Sprintf("SET SESSION %s = DEFAULT", prop),
		fmt.Sprintf("SET %s TO NULL", prop),
		fmt.Sprintf("SET %s TO DEFAULT", prop),
		fmt.Sprintf("SET SESSION %s TO DEFAULT", prop),
		fmt.Sprintf("SET LOCAL %s TO NULL", prop),
		fmt.Sprintf("SET LOCAL %s TO DEFAULT", prop),
	}
	for _, stmt := range statements {
		if _, err := conn.ExecContext(ctx, stmt); err == nil {
			t.Errorf("expected error for %q, got nil", stmt)
		} else if g, w := spanner.ErrCode(err), wantCode; g != w {
			t.Errorf("error code mismatch for %q\nGot:  %v\nWant: %v (err: %v)", stmt, g, w, err)
		}
	}
}

func assertReadOnlyTxMutationsFail(t *testing.T, ctx context.Context, conn *sql.Conn, props []string, wantCode codes.Code) {
	t.Helper()

	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx failed: %v", err)
	}
	for _, prop := range props {
		statements := []string{
			fmt.Sprintf("RESET %s", prop),
			fmt.Sprintf("SET %s = 'foo'", prop),
			fmt.Sprintf("SET %s = DEFAULT", prop),
			fmt.Sprintf("SET %s = NULL", prop),
			fmt.Sprintf("SET LOCAL %s = DEFAULT", prop),
			fmt.Sprintf("SET LOCAL %s = NULL", prop),
			fmt.Sprintf("SET LOCAL %s = 'foo'", prop),
		}
		for _, stmt := range statements {
			if _, err := tx.ExecContext(ctx, stmt); err == nil {
				t.Errorf("tx.ExecContext: expected error for %q, got nil", stmt)
			} else if g, w := spanner.ErrCode(err), wantCode; g != w {
				t.Errorf("tx.ExecContext error code mismatch for %q\nGot:  %v\nWant: %v (err: %v)", stmt, g, w, err)
			}
			if rows, err := tx.QueryContext(ctx, stmt); err == nil {
				_ = rows.Close()
				t.Errorf("tx.QueryContext: expected error for %q, got nil", stmt)
			} else if g, w := spanner.ErrCode(err), wantCode; g != w {
				t.Errorf("tx.QueryContext error code mismatch for %q\nGot:  %v\nWant: %v (err: %v)", stmt, g, w, err)
			}
		}
	}
	// Commit under default InErrorTxBehaviorAllowCommands to verify no dirty state is committed.
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}
}

func TestReadOnlyProperties_ResetAndNullDefaultRejected_GoogleSQL(t *testing.T) {
	t.Parallel()

	db, server, teardown := setupTestDBConnectionWithParamsAndDialect(t, "ddl_execution_mode=ASYNC", databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL)
	defer teardown()
	ctx := context.Background()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer silentClose(conn)

	// Populate last_ddl_operation_id via an async DDL statement first (ExecContext clears previous commit_response).
	opName := "projects/p/instances/i/databases/d/operations/op-ro-test"
	server.TestDatabaseAdmin.SetResps([]proto.Message{
		&longrunningpb.Operation{Name: opName, Done: false},
	})
	if _, err := conn.ExecContext(ctx, "CREATE TABLE TestTable (Id INT64) PRIMARY KEY (Id)"); err != nil {
		t.Fatal(err)
	}

	// Populate commit_timestamp and commit_response via an explicit transaction commit.
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, testutil.UpdateBarSetFoo); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	var initialCommitTS time.Time
	var initialCommitResp string
	if err := conn.QueryRowContext(ctx, "SHOW VARIABLE commit_timestamp").Scan(&initialCommitTS); err != nil {
		t.Fatalf("failed to read commit_timestamp: %v", err)
	}
	if err := conn.QueryRowContext(ctx, "SHOW VARIABLE commit_response").Scan(&initialCommitResp); err != nil {
		t.Fatalf("failed to read commit_response: %v", err)
	}

	readOnlyProps := []string{"commit_timestamp", "commit_response", "database_dialect", "last_ddl_operation_id"}
	for _, prop := range readOnlyProps {
		assertReadOnlySessionMutationsFail(t, ctx, conn, prop, codes.FailedPrecondition)
	}

	// Verify values were NOT modified or cleared by any of the rejected session statements.
	var afterCommitTS time.Time
	if err := conn.QueryRowContext(ctx, "SHOW VARIABLE commit_timestamp").Scan(&afterCommitTS); err != nil {
		t.Fatalf("failed to read commit_timestamp after rejected mutations: %v", err)
	}
	if !afterCommitTS.Equal(initialCommitTS) {
		t.Errorf("commit_timestamp changed after rejected mutations\nGot:  %v\nWant: %v", afterCommitTS, initialCommitTS)
	}
	verifyConnectionPropertyValue(t, conn, "commit_response", initialCommitResp)
	verifyConnectionPropertyValue(t, conn, "database_dialect", "GOOGLE_STANDARD_SQL")
	verifyConnectionPropertyValue(t, conn, "last_ddl_operation_id", opName)

	// Also verify inside an explicit transaction and with quoted identifiers.
	assertReadOnlyTxMutationsFail(t, ctx, conn, readOnlyProps, codes.FailedPrecondition)
	for _, stmt := range []string{"RESET `database_dialect`", "SET `database_dialect` = NULL"} {
		if _, err := conn.ExecContext(ctx, stmt); err == nil {
			t.Errorf("expected error for %q, got nil", stmt)
		} else if g, w := spanner.ErrCode(err), codes.FailedPrecondition; g != w {
			t.Errorf("error code mismatch for %q\nGot:  %v\nWant: %v", stmt, g, w)
		}
	}
	verifyConnectionPropertyValue(t, conn, "database_dialect", "GOOGLE_STANDARD_SQL")
	verifyConnectionPropertyValue(t, conn, "last_ddl_operation_id", opName)
}

func TestReadOnlyProperties_ResetAndNullDefaultRejected_PostgreSQL(t *testing.T) {
	t.Parallel()

	db, server, teardown := setupTestDBConnectionWithParamsAndDialect(t, "ddl_execution_mode=ASYNC", databasepb.DatabaseDialect_POSTGRESQL)
	defer teardown()
	ctx := context.Background()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer silentClose(conn)

	// Set isolation_level to a non-default value so we can verify transaction_isolation cannot be reset/nulled via alias.
	if _, err := conn.ExecContext(ctx, "SET isolation_level = 'repeatable_read'"); err != nil {
		t.Fatal(err)
	}

	// Populate last_ddl_operation_id via an async DDL statement first (ExecContext clears previous commit_response).
	opName := "projects/p/instances/i/databases/d/operations/op-pg-ro-test"
	server.TestDatabaseAdmin.SetResps([]proto.Message{
		&longrunningpb.Operation{Name: opName, Done: false},
	})
	if _, err := conn.ExecContext(ctx, "CREATE TABLE test_table (id bigint primary key)"); err != nil {
		t.Fatal(err)
	}

	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, testutil.UpdateBarSetFoo); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	var initialCommitTS time.Time
	var initialCommitResp string
	if err := conn.QueryRowContext(ctx, "SHOW commit_timestamp").Scan(&initialCommitTS); err != nil {
		t.Fatalf("failed to read commit_timestamp: %v", err)
	}
	if err := conn.QueryRowContext(ctx, "SHOW commit_response").Scan(&initialCommitResp); err != nil {
		t.Fatalf("failed to read commit_response: %v", err)
	}

	readOnlyProps := []string{
		"commit_timestamp",
		"commit_response",
		"database_dialect",
		"last_ddl_operation_id",
		"server_version",
		"server_version_num",
	}
	for _, prop := range readOnlyProps {
		assertReadOnlySessionMutationsFail(t, ctx, conn, prop, codes.FailedPrecondition)
		assertPGReadOnlySessionSyntaxFails(t, ctx, conn, prop, codes.FailedPrecondition)
	}
	assertReadOnlySessionMutationsFail(t, ctx, conn, "transaction_isolation", codes.InvalidArgument)
	assertPGReadOnlySessionSyntaxFails(t, ctx, conn, "transaction_isolation", codes.InvalidArgument)

	var afterCommitTS time.Time
	if err := conn.QueryRowContext(ctx, "SHOW commit_timestamp").Scan(&afterCommitTS); err != nil {
		t.Fatalf("failed to read commit_timestamp after rejected mutations: %v", err)
	}
	if !afterCommitTS.Equal(initialCommitTS) {
		t.Errorf("commit_timestamp changed after rejected mutations\nGot:  %v\nWant: %v", afterCommitTS, initialCommitTS)
	}
	verifyConnectionPropertyValue(t, conn, "commit_response", initialCommitResp)
	verifyConnectionPropertyValue(t, conn, "database_dialect", "POSTGRESQL")
	verifyConnectionPropertyValue(t, conn, "last_ddl_operation_id", opName)
	verifyConnectionPropertyValue(t, conn, "server_version", "14.1")
	verifyConnectionPropertyValue(t, conn, "server_version_num", "140001")
	verifyConnectionPropertyValue(t, conn, "transaction_isolation", "repeatable read")

	// Also verify inside an explicit transaction and with double-quoted identifiers.
	assertReadOnlyTxMutationsFail(t, ctx, conn, readOnlyProps, codes.FailedPrecondition)
	assertReadOnlyTxMutationsFail(t, ctx, conn, []string{"transaction_isolation"}, codes.InvalidArgument)
	for _, stmt := range []string{`RESET "database_dialect"`, `SET "database_dialect" = NULL`} {
		if _, err := conn.ExecContext(ctx, stmt); err == nil {
			t.Errorf("expected error for %q, got nil", stmt)
		} else if g, w := spanner.ErrCode(err), codes.FailedPrecondition; g != w {
			t.Errorf("error code mismatch for %q\nGot:  %v\nWant: %v", stmt, g, w)
		}
	}
	verifyConnectionPropertyValue(t, conn, "database_dialect", "POSTGRESQL")
	verifyConnectionPropertyValue(t, conn, "last_ddl_operation_id", opName)
	verifyConnectionPropertyValue(t, conn, "server_version", "14.1")
	verifyConnectionPropertyValue(t, conn, "server_version_num", "140001")
	verifyConnectionPropertyValue(t, conn, "transaction_isolation", "repeatable read")
}

func TestReadOnlyProperties_StatementScopedPropertyValuesRejected(t *testing.T) {
	t.Parallel()

	db, _, teardown := setupTestDBConnection(t)
	t.Cleanup(teardown)
	ctx := context.Background()

	tests := []struct {
		name  string
		prop  string
		value string
	}{
		{name: "commit_timestamp_null", prop: "commit_timestamp", value: "null"},
		{name: "commit_timestamp_default", prop: "commit_timestamp", value: "default"},
		{name: "commit_response_null", prop: "commit_response", value: "null"},
		{name: "database_dialect_null", prop: "database_dialect", value: "null"},
		{name: "database_dialect_default", prop: "database_dialect", value: "default"},
		{name: "last_ddl_operation_id_null", prop: "last_ddl_operation_id", value: "null"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			conn, err := db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer silentClose(conn)

			// Include a valid statement-scoped property before the read-only one to verify
			// earlier statement-scoped values are cleaned up on failure.
			opts := ExecOptions{
				PropertyValues: []PropertyValue{
					CreatePropertyValue("statement_tag", "should_be_cleared"),
					CreatePropertyValue(tc.prop, tc.value),
				},
			}

			if rows, err := conn.QueryContext(ctx, testutil.SelectFooFromBar, opts); err == nil {
				_ = rows.Close()
				t.Fatalf("QueryContext: expected error for statement-scoped property %s=%s, got nil", tc.prop, tc.value)
			} else if g, w := spanner.ErrCode(err), codes.FailedPrecondition; g != w {
				t.Errorf("QueryContext error code mismatch\nGot:  %v\nWant: %v (err: %v)", g, w, err)
			}
			verifyConnectionPropertyValue(t, conn, "statement_tag", "")

			if _, err := conn.ExecContext(ctx, testutil.UpdateBarSetFoo, opts); err == nil {
				t.Fatalf("ExecContext: expected error for statement-scoped property %s=%s, got nil", tc.prop, tc.value)
			} else if g, w := spanner.ErrCode(err), codes.FailedPrecondition; g != w {
				t.Errorf("ExecContext error code mismatch\nGot:  %v\nWant: %v (err: %v)", g, w, err)
			}
			verifyConnectionPropertyValue(t, conn, "statement_tag", "")
		})
	}
}

func TestReadOnlyProperties_StatementScopedPropertyValuesRejected_PostgreSQL(t *testing.T) {
	t.Parallel()

	db, _, teardown := setupTestDBConnectionWithParamsAndDialect(t, "", databasepb.DatabaseDialect_POSTGRESQL)
	t.Cleanup(teardown)
	ctx := context.Background()

	tests := []struct {
		name     string
		prop     string
		value    string
		wantCode codes.Code
	}{
		{name: "server_version_null", prop: "server_version", value: "null", wantCode: codes.FailedPrecondition},
		{name: "server_version_num_default", prop: "server_version_num", value: "default", wantCode: codes.FailedPrecondition},
		{name: "transaction_isolation_null", prop: "transaction_isolation", value: "null", wantCode: codes.InvalidArgument},
		{name: "transaction_isolation_default", prop: "transaction_isolation", value: "default", wantCode: codes.InvalidArgument},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			opts := ExecOptions{
				PropertyValues: []PropertyValue{CreatePropertyValue(tc.prop, tc.value)},
			}
			if rows, err := db.QueryContext(ctx, testutil.SelectFooFromBar, opts); err == nil {
				_ = rows.Close()
				t.Fatalf("QueryContext: expected error for %s=%s, got nil", tc.prop, tc.value)
			} else if g, w := spanner.ErrCode(err), tc.wantCode; g != w {
				t.Errorf("QueryContext error code mismatch\nGot:  %v\nWant: %v (err: %v)", g, w, err)
			}
			if _, err := db.ExecContext(ctx, testutil.UpdateBarSetFoo, opts); err == nil {
				t.Fatalf("ExecContext: expected error for %s=%s, got nil", tc.prop, tc.value)
			} else if g, w := spanner.ErrCode(err), tc.wantCode; g != w {
				t.Errorf("ExecContext error code mismatch\nGot:  %v\nWant: %v (err: %v)", g, w, err)
			}
		})
	}
}

func TestReadOnlyProperties_InConnectionStringRejected(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		dsn       string
		wantError string
	}{
		{
			name:      "database_dialect_literal",
			dsn:       "localhost:9010/projects/p/instances/i/databases/d?useplaintext=true;database_dialect=POSTGRESQL",
			wantError: "rpc error: code = FailedPrecondition desc = property database_dialect is read-only",
		},
		{
			name:      "database_dialect_uppercase",
			dsn:       "localhost:9010/projects/p/instances/i/databases/d?useplaintext=true;DATABASE_DIALECT=POSTGRESQL",
			wantError: "rpc error: code = FailedPrecondition desc = property database_dialect is read-only",
		},
		{
			name:      "database_dialect_postgresql_uri",
			dsn:       "postgresql://localhost:9010/projects/p/instances/i/databases/d?sslmode=disable&database_dialect=POSTGRESQL",
			wantError: "rpc error: code = FailedPrecondition desc = property database_dialect is read-only",
		},
		{
			name:      "databasedialect_null",
			dsn:       "localhost:9010/projects/p/instances/i/databases/d?useplaintext=true;databasedialect=null",
			wantError: "rpc error: code = FailedPrecondition desc = property database_dialect is read-only",
		},
		{
			name:      "commit_timestamp_null",
			dsn:       "localhost:9010/projects/p/instances/i/databases/d?useplaintext=true;commit_timestamp=null",
			wantError: "rpc error: code = FailedPrecondition desc = property commit_timestamp is read-only",
		},
		{
			name:      "committimestamp_default",
			dsn:       "localhost:9010/projects/p/instances/i/databases/d?useplaintext=true;committimestamp=default",
			wantError: "rpc error: code = FailedPrecondition desc = property commit_timestamp is read-only",
		},
		{
			name:      "commit_response_null",
			dsn:       "localhost:9010/projects/p/instances/i/databases/d?useplaintext=true;commit_response=null",
			wantError: "rpc error: code = FailedPrecondition desc = property commit_response is read-only",
		},
		{
			name:      "last_ddl_operation_id_literal",
			dsn:       "localhost:9010/projects/p/instances/i/databases/d?useplaintext=true;last_ddl_operation_id=op-123",
			wantError: "rpc error: code = FailedPrecondition desc = property last_ddl_operation_id is read-only",
		},
		{
			name:      "lastddloperationid_null",
			dsn:       "localhost:9010/projects/p/instances/i/databases/d?useplaintext=true;lastddloperationid=null",
			wantError: "rpc error: code = FailedPrecondition desc = property last_ddl_operation_id is read-only",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			openedDB, err := sql.Open("spanner", tc.dsn)
			if err == nil {
				_ = openedDB.Close()
				t.Fatalf("expected error for %s, got nil", tc.dsn)
			}
			if g, w := spanner.ErrCode(err), codes.FailedPrecondition; g != w {
				t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := err.Error(), tc.wantError; g != w {
				t.Errorf("error message mismatch\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func TestReadOnlyProperties_CreateConnectorParamsRejected(t *testing.T) {
	t.Parallel()

	_, err := CreateConnector(ConnectorConfig{
		Host:     "localhost:9010",
		Project:  "p",
		Instance: "i",
		Database: "d",
		Params: map[string]string{
			"useplaintext":     "true",
			"database_dialect": "POSTGRESQL",
		},
	})
	if err == nil {
		t.Fatalf("expected error from CreateConnector for read-only property in Params, got nil")
	}
	if g, w := spanner.ErrCode(err), codes.FailedPrecondition; g != w {
		t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
	}
	if g, w := err.Error(), "rpc error: code = FailedPrecondition desc = property database_dialect is read-only"; g != w {
		t.Errorf("error message mismatch\nGot:  %v\nWant: %v", g, w)
	}
}

func TestReadOnlyProperties_PreparedAndMultiStatementRejected(t *testing.T) {
	t.Parallel()

	db, _, teardown := setupTestDBConnectionWithParamsAndDialect(t, "", databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL)
	defer teardown()
	ctx := context.Background()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer silentClose(conn)

	// Prepared statement for RESET / SET = NULL must fail on both ExecContext and QueryContext.
	for _, query := range []string{"RESET database_dialect", "SET database_dialect = NULL"} {
		func() {
			stmt, err := conn.PrepareContext(ctx, query)
			if err != nil {
				t.Fatalf("PrepareContext(%q) failed: %v", query, err)
			}
			defer func() { _ = stmt.Close() }()

			if _, err := stmt.ExecContext(ctx); err == nil {
				t.Errorf("prepared ExecContext(%q): expected error, got nil", query)
			} else if g, w := spanner.ErrCode(err), codes.FailedPrecondition; g != w {
				t.Errorf("prepared ExecContext(%q) error code mismatch\nGot:  %v\nWant: %v", query, g, w)
			}
			if rows, err := stmt.QueryContext(ctx); err == nil {
				_ = rows.Close()
				t.Errorf("prepared QueryContext(%q): expected error, got nil", query)
			} else if g, w := spanner.ErrCode(err), codes.FailedPrecondition; g != w {
				t.Errorf("prepared QueryContext(%q) error code mismatch\nGot:  %v\nWant: %v", query, g, w)
			}
		}()
	}

	// Multi-statement SQL strings via QueryContext:
	// 1. Failing first statement returns the error immediately and short-circuits later statements.
	if rows, err := conn.QueryContext(ctx, "RESET database_dialect; SET statement_tag = 'after'"); err == nil {
		_ = rows.Close()
		t.Errorf("multi-statement QueryContext (first fails): expected error, got nil")
	} else if g, w := spanner.ErrCode(err), codes.FailedPrecondition; g != w {
		t.Errorf("multi-statement QueryContext (first fails) error code mismatch\nGot:  %v\nWant: %v", g, w)
	}
	verifyConnectionPropertyValue(t, conn, "statement_tag", "")

	// 2. Failing second statement surfaces the error when advancing result sets.
	rows, err := conn.QueryContext(ctx, "SET statement_tag = 'before'; SET database_dialect = NULL")
	if err != nil {
		t.Fatalf("multi-statement QueryContext (second fails) unexpected initial error: %v", err)
	}
	defer func() { _ = rows.Close() }()
	if rows.NextResultSet() {
		t.Errorf("expected NextResultSet to return false on failed second statement")
	}
	if g, w := spanner.ErrCode(rows.Err()), codes.FailedPrecondition; g != w {
		t.Errorf("multi-statement QueryContext (second fails) error code mismatch\nGot:  %v\nWant: %v (err: %v)", g, w, rows.Err())
	}

	verifyConnectionPropertyValue(t, conn, "database_dialect", "GOOGLE_STANDARD_SQL")
}

func TestReadOnlyProperties_ResetSessionPreservesStartupAndClearsRuntime(t *testing.T) {
	t.Parallel()

	db, server, teardown := setupTestDBConnectionWithParamsAndDialect(t, "ddl_execution_mode=ASYNC", databasepb.DatabaseDialect_POSTGRESQL)
	defer teardown()
	ctx := context.Background()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer silentClose(conn)

	opName := "projects/p/instances/i/databases/d/operations/op-reset-session"
	server.TestDatabaseAdmin.SetResps([]proto.Message{
		&longrunningpb.Operation{Name: opName, Done: false},
	})
	if _, err := conn.ExecContext(ctx, "CREATE TABLE test_table (id bigint primary key)"); err != nil {
		t.Fatal(err)
	}

	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, testutil.UpdateBarSetFoo); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	if err := conn.Raw(func(driverConn any) error {
		resetter, ok := driverConn.(driver.SessionResetter)
		if !ok {
			return fmt.Errorf("expected driver.SessionResetter, got %T", driverConn)
		}
		if err := resetter.ResetSession(ctx); err != nil {
			return err
		}
		sc, ok := driverConn.(SpannerConn)
		if !ok {
			return fmt.Errorf("expected SpannerConn, got %T", driverConn)
		}
		if _, err := sc.CommitTimestamp(); err == nil {
			t.Errorf("expected CommitTimestamp to return error after ResetSession, got nil")
		}
		if _, err := sc.CommitResponse(); err == nil {
			t.Errorf("expected CommitResponse to return error after ResetSession, got nil")
		}
		if g, w := sc.LastDDLOperationID(), ""; g != w {
			t.Errorf("LastDDLOperationID after ResetSession mismatch\nGot:  %v\nWant: %v", g, w)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	var resetCommitTS sql.NullTime
	if err := conn.QueryRowContext(ctx, "SHOW commit_timestamp").Scan(&resetCommitTS); err != nil {
		t.Fatalf("failed to read commit_timestamp after ResetSession: %v", err)
	}
	if g, w := resetCommitTS.Valid, false; g != w {
		t.Errorf("commit_timestamp valid after ResetSession mismatch\nGot:  %v\nWant: %v", g, w)
	}
	verifyConnectionPropertyValue(t, conn, "database_dialect", "POSTGRESQL")
	verifyConnectionPropertyValue(t, conn, "server_version", "14.1")
	verifyConnectionPropertyValue(t, conn, "server_version_num", "140001")
	verifyConnectionPropertyValue(t, conn, "last_ddl_operation_id", "")
	verifyConnectionPropertyValue(t, conn, "commit_response", "")
}

func TestReadOnlyProperties_PGInErrorTxBehavior_ResetAndNullTransitionToFailed(t *testing.T) {
	t.Parallel()

	db, _, teardown := setupTestDBConnectionWithParamsAndDialect(t, "", databasepb.DatabaseDialect_POSTGRESQL)
	t.Cleanup(teardown)
	ctx := context.Background()

	statements := []struct {
		name     string
		sql      string
		wantCode codes.Code
	}{
		{name: "RESET_database_dialect", sql: "RESET database_dialect", wantCode: codes.FailedPrecondition},
		{name: "SET_database_dialect_NULL", sql: "SET database_dialect = NULL", wantCode: codes.FailedPrecondition},
		{name: "SET_commit_timestamp_DEFAULT", sql: "SET commit_timestamp = DEFAULT", wantCode: codes.FailedPrecondition},
		{name: "RESET_transaction_isolation", sql: "RESET transaction_isolation", wantCode: codes.InvalidArgument},
	}

	for _, tc := range statements {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			conn, err := db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer silentClose(conn)
			setPGInErrorTxBehavior(t, conn, connectionstate.InErrorTxBehaviorEnforceInErrorState)

			tx, err := conn.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.ExecContext(ctx, tc.sql); err == nil {
				t.Fatalf("expected error for %q, got nil", tc.sql)
			} else if g, w := spanner.ErrCode(err), tc.wantCode; g != w {
				t.Errorf("error code mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if g, w := getPGTransactionState(t, conn), connectionstate.TransactionStateFailed; g != w {
				t.Fatalf("tx state mismatch\nGot:  %v\nWant: %v", g, w)
			}
			rows, err := tx.QueryContext(ctx, testutil.SelectFooFromBar)
			if err == nil {
				_ = rows.Close()
			}
			if g, w := spanner.ErrCode(err), codes.FailedPrecondition; g != w {
				t.Errorf("subsequent query error code mismatch\nGot:  %v\nWant: %v", g, w)
			}
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
			if g, w := getPGTransactionState(t, conn), connectionstate.TransactionStateIdle; g != w {
				t.Fatalf("tx state after rollback mismatch\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func TestStartupProperties_ResetAndNullDefaultRejected(t *testing.T) {
	t.Parallel()

	db, _, teardown := setupTestDBConnectionWithParams(t, "database_role=my_role")
	defer teardown()
	ctx := context.Background()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer silentClose(conn)

	assertReadOnlySessionMutationsFail(t, ctx, conn, "database_role", codes.FailedPrecondition)
	assertReadOnlyTxMutationsFail(t, ctx, conn, []string{"database_role"}, codes.FailedPrecondition)
	verifyConnectionPropertyValue(t, conn, "database_role", "my_role")

	for _, value := range []string{"null", "default"} {
		rows, err := conn.QueryContext(ctx, testutil.SelectFooFromBar, ExecOptions{
			PropertyValues: []PropertyValue{CreatePropertyValue("database_role", value)},
		})
		if err == nil {
			_ = rows.Close()
		}
		if g, w := spanner.ErrCode(err), codes.FailedPrecondition; g != w {
			t.Errorf("statement-scoped database_role=%s error code mismatch\nGot:  %v\nWant: %v", value, g, w)
		}
	}
	verifyConnectionPropertyValue(t, conn, "database_role", "my_role")
}

func TestReadOnlyProperties_ExtensionWithSameNameIsolated(t *testing.T) {
	t.Parallel()

	db, _, teardown := setupTestDBConnectionWithParamsAndDialect(t, "", databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL)
	defer teardown()
	ctx := context.Background()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer silentClose(conn)

	if _, err := conn.ExecContext(ctx, "SET custom.database_dialect = 'custom_val'"); err != nil {
		t.Fatalf("SET custom.database_dialect failed: %v", err)
	}
	verifyConnectionPropertyValue(t, conn, "custom.database_dialect", "custom_val")
	verifyConnectionPropertyValue(t, conn, "database_dialect", "GOOGLE_STANDARD_SQL")

	if _, err := conn.ExecContext(ctx, "SET custom.database_dialect = NULL"); err != nil {
		t.Fatalf("SET custom.database_dialect = NULL failed: %v", err)
	}
	verifyConnectionPropertyValue(t, conn, "custom.database_dialect", "")
	verifyConnectionPropertyValue(t, conn, "database_dialect", "GOOGLE_STANDARD_SQL")

	if _, err := conn.ExecContext(ctx, "RESET custom.database_dialect"); err != nil {
		t.Fatalf("RESET custom.database_dialect failed: %v", err)
	}
	verifyShowFails[string](t, conn, "custom.database_dialect")
	verifyConnectionPropertyValue(t, conn, "database_dialect", "GOOGLE_STANDARD_SQL")
}
