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
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"reflect"
	"testing"
	"time"

	sppb "cloud.google.com/go/spanner/apiv1/spannerpb"
	"github.com/googleapis/go-sql-spanner/testutil"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

const checksumRetryQuery = "SELECT * FROM repro"

func checksumRetryResultSet(types []*sppb.Type, rows ...[]*structpb.Value) *sppb.ResultSet {
	fields := make([]*sppb.StructType_Field, len(types))
	for i, tp := range types {
		fields[i] = &sppb.StructType_Field{Name: string(rune('A' + i)), Type: tp}
	}
	rs := &sppb.ResultSet{Metadata: &sppb.ResultSetMetadata{RowType: &sppb.StructType{Fields: fields}}}
	for _, r := range rows {
		rs.Rows = append(rs.Rows, &structpb.ListValue{Values: r})
	}
	return rs
}

func nullV() *structpb.Value         { return structpb.NewNullValue() }
func boolV(b bool) *structpb.Value   { return structpb.NewBoolValue(b) }
func numV(f float64) *structpb.Value { return structpb.NewNumberValue(f) }
func strV(s string) *structpb.Value  { return structpb.NewStringValue(s) }
func listV(v ...*structpb.Value) *structpb.Value {
	return structpb.NewListValue(&structpb.ListValue{Values: v})
}

func runChecksumRetry(t *testing.T, first, retry *sppb.ResultSet) (commitErr error, executions, commits int) {
	db, server, teardown := setupTestDBConnectionWithParams(t, "minSessions=1;maxSessions=1")
	defer teardown()
	db.SetMaxOpenConns(1)
	_ = server.TestSpanner.PutStatementResult(checksumRetryQuery, &testutil.StatementResult{Type: testutil.StatementResultResultSet, ResultSet: first})
	server.TestSpanner.PutExecutionTime(testutil.MethodCommitTransaction, testutil.SimulatedExecutionTime{
		Errors: []error{status.Error(codes.Aborted, "Aborted")},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	rows, err := tx.QueryContext(ctx, checksumRetryQuery)
	if err != nil {
		t.Fatal(err)
	}
	cols, _ := rows.Columns()
	for rows.Next() {
		dest := make([]any, len(cols))
		for i := range dest {
			dest[i] = new(any)
		}
		if err := rows.Scan(dest...); err != nil {
			t.Fatal(err)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	_ = rows.Close()
	_ = server.TestSpanner.PutStatementResult(checksumRetryQuery, &testutil.StatementResult{Type: testutil.StatementResultResultSet, ResultSet: retry})
	commitErr = tx.Commit()
	reqs := server.TestSpanner.DrainRequestsFromServer()
	for _, req := range testutil.RequestsOfType(reqs, reflect.TypeOf(&sppb.ExecuteSqlRequest{})) {
		if req.(*sppb.ExecuteSqlRequest).Sql == checksumRetryQuery {
			executions++
		}
	}
	commits = len(testutil.RequestsOfType(reqs, reflect.TypeOf(&sppb.CommitRequest{})))
	return commitErr, executions, commits
}

func TestRetryChecksumDetectsChangedReads(t *testing.T) {
	boolT := &sppb.Type{Code: sppb.TypeCode_BOOL}
	int64T := &sppb.Type{Code: sppb.TypeCode_INT64}
	arrInt64T := &sppb.Type{Code: sppb.TypeCode_ARRAY, ArrayElementType: int64T}
	arrBoolT := &sppb.Type{Code: sppb.TypeCode_ARRAY, ArrayElementType: boolT}
	arrFloatT := &sppb.Type{Code: sppb.TypeCode_ARRAY, ArrayElementType: &sppb.Type{Code: sppb.TypeCode_FLOAT64}}
	eight := []*structpb.Value{nullV(), nullV(), nullV(), nullV(), nullV(), nullV(), nullV(), nullV()}
	for _, tc := range []struct {
		name         string
		first, retry *sppb.ResultSet
	}{
		{"control: BOOL true -> false", checksumRetryResultSet([]*sppb.Type{boolT}, []*structpb.Value{boolV(true)}), checksumRetryResultSet([]*sppb.Type{boolT}, []*structpb.Value{boolV(false)})},
		{"BOOL NULL -> false", checksumRetryResultSet([]*sppb.Type{boolT}, []*structpb.Value{nullV()}), checksumRetryResultSet([]*sppb.Type{boolT}, []*structpb.Value{boolV(false)})},
		{"ARRAY<BOOL> NULL -> [false]", checksumRetryResultSet([]*sppb.Type{arrBoolT}, []*structpb.Value{nullV()}), checksumRetryResultSet([]*sppb.Type{arrBoolT}, []*structpb.Value{listV(boolV(false))})},
		{"ARRAY<BOOL> [NULL] -> [false]", checksumRetryResultSet([]*sppb.Type{arrBoolT}, []*structpb.Value{listV(nullV())}), checksumRetryResultSet([]*sppb.Type{arrBoolT}, []*structpb.Value{listV(boolV(false))})},
		{"two ARRAY<INT64> columns [1,2],[] -> [1],[2]", checksumRetryResultSet([]*sppb.Type{arrInt64T, arrInt64T}, []*structpb.Value{listV(strV("1"), strV("2")), listV()}), checksumRetryResultSet([]*sppb.Type{arrInt64T, arrInt64T}, []*structpb.Value{listV(strV("1")), listV(strV("2"))})},
		{"ARRAY<INT64> rows [1,2],[] -> [1],[2]", checksumRetryResultSet([]*sppb.Type{arrInt64T}, []*structpb.Value{listV(strV("1"), strV("2"))}, []*structpb.Value{listV()}), checksumRetryResultSet([]*sppb.Type{arrInt64T}, []*structpb.Value{listV(strV("1"))}, []*structpb.Value{listV(strV("2"))})},
		{"ARRAY<FLOAT64> [0.0] -> eight NULLs", checksumRetryResultSet([]*sppb.Type{arrFloatT}, []*structpb.Value{listV(numV(0))}), checksumRetryResultSet([]*sppb.Type{arrFloatT}, []*structpb.Value{listV(eight...)})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err, _, _ := runChecksumRetry(t, tc.first, tc.retry)
			if err != ErrAbortedDueToConcurrentModification {
				t.Errorf("Commit after retry with changed rows: got %v, want ErrAbortedDueToConcurrentModification", err)
			}
		})
	}
}

func TestRetryChecksumAcceptsUnchangedReads(t *testing.T) {
	arrBoolT := &sppb.Type{Code: sppb.TypeCode_ARRAY, ArrayElementType: &sppb.Type{Code: sppb.TypeCode_BOOL}}
	rs := func() *sppb.ResultSet {
		return checksumRetryResultSet([]*sppb.Type{arrBoolT, arrBoolT},
			[]*structpb.Value{listV(nullV(), boolV(false)), nullV()},
			[]*structpb.Value{listV(), listV(boolV(true))})
	}
	err, executions, commits := runChecksumRetry(t, rs(), rs())
	if err != nil {
		t.Fatalf("Commit after retry with unchanged rows: got %v, want nil", err)
	}
	if executions != 2 {
		t.Fatalf("query executions = %d, want 2 (original and replay)", executions)
	}
	if commits != 2 {
		t.Fatalf("commit attempts = %d, want 2 (aborted and retried)", commits)
	}
}

func TestHashValueDistinguishesKinds(t *testing.T) {
	sum := func(vals ...*structpb.Value) string {
		it := &checksumRowIterator{}
		h := sha256.New()
		for _, v := range vals {
			it.hashValue(v, h)
		}
		return string(h.Sum(nil))
	}
	for _, tc := range []struct {
		name string
		a, b []*structpb.Value
	}{
		{"NULL and false", []*structpb.Value{nullV()}, []*structpb.Value{boolV(false)}},
		{"unset and NULL", []*structpb.Value{{}}, []*structpb.Value{nullV()}},
		{"unset and nothing", []*structpb.Value{{}}, nil},
		{"list boundary", []*structpb.Value{listV(strV("1"), strV("2")), listV()}, []*structpb.Value{listV(strV("1")), listV(strV("2"))}},
		{"struct field moved into a nested struct",
			[]*structpb.Value{structV(map[string]*structpb.Value{"a": structV(map[string]*structpb.Value{"b": boolV(false)}), "c": boolV(true)})},
			[]*structpb.Value{structV(map[string]*structpb.Value{"a": structV(map[string]*structpb.Value{"b": boolV(false), "c": boolV(true)})})}},
		{"empty list and NULL", []*structpb.Value{listV()}, []*structpb.Value{nullV()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if sum(tc.a...) == sum(tc.b...) {
				t.Errorf("%s hash to the same checksum", tc.name)
			}
		})
	}
}

func structV(fields map[string]*structpb.Value) *structpb.Value {
	return structpb.NewStructValue(&structpb.Struct{Fields: fields})
}

func TestMetadataChecksumFormat(t *testing.T) {
	md := &sppb.ResultSetMetadata{RowType: &sppb.StructType{Fields: []*sppb.StructType_Field{
		{Name: "a", Type: &sppb.Type{Code: sppb.TypeCode_INT64}},
		{Name: "bc", Type: &sppb.Type{Code: sppb.TypeCode_STRING}},
	}}}
	got, err := (&checksumRowIterator{}).createMetadataChecksum(md)
	if err != nil {
		t.Fatal(err)
	}
	want := sha256.Sum256([]byte{
		0, 0, 0, 2, // two columns
		0, 0, 0, 1, 'a', 0, 0, 0, 2, // INT64 is type code 2
		0, 0, 0, 2, 'b', 'c', 0, 0, 0, 6, // STRING is type code 6
	})
	if !bytes.Equal(got.Sum(nil), want[:]) {
		t.Fatalf("metadata checksum = %x, want %x", got.Sum(nil), want)
	}
}
