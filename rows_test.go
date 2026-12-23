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
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"reflect"
	"testing"

	"cloud.google.com/go/spanner"
	"cloud.google.com/go/spanner/admin/database/apiv1/databasepb"
	sppb "cloud.google.com/go/spanner/apiv1/spannerpb"
	"github.com/google/go-cmp/cmp"
	"github.com/googleapis/go-sql-spanner/connectionstate"
	"github.com/googleapis/go-sql-spanner/testutil"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

var _ rowIterator = &testIterator{}

type testIterator struct {
	metadata *sppb.ResultSetMetadata
	rows     []*spanner.Row
	index    int
}

func (t *testIterator) Next() (*spanner.Row, error) {
	if t.index == len(t.rows) {
		return nil, io.EOF
	}
	row := t.rows[t.index]
	t.index++
	return row, nil
}

func (t *testIterator) Stop() {
}

func (t *testIterator) Metadata() (*sppb.ResultSetMetadata, error) {
	return t.metadata, nil
}

func (t *testIterator) ResultSetStats() *sppb.ResultSetStats {
	return &sppb.ResultSetStats{}
}

func newRow(t *testing.T, cols []string, vals []interface{}) *spanner.Row {
	row, err := spanner.NewRow(cols, vals)
	if err != nil {
		t.Fatalf("failed to create test row: %v", err)
	}
	return row
}

func TestRows_Next(t *testing.T) {
	cols := []string{"COL1", "COL2", "COL3"}
	it := testIterator{
		metadata: &sppb.ResultSetMetadata{
			RowType: &sppb.StructType{
				Fields: []*sppb.StructType_Field{
					{Name: "COL1", Type: &sppb.Type{Code: sppb.TypeCode_INT64}},
					{Name: "COL2", Type: &sppb.Type{Code: sppb.TypeCode_STRING}},
					{Name: "COL3", Type: &sppb.Type{Code: sppb.TypeCode_FLOAT64}},
				},
			},
		},
		rows: []*spanner.Row{
			newRow(t, cols, []interface{}{int64(1), "Test1", 3.14 * 1.0}),
			newRow(t, cols, []interface{}{int64(2), spanner.NullString{}, spanner.NullFloat64{}}),
			newRow(t, cols, []interface{}{int64(3), "Test3", 3.14 * 3.0}),
		},
	}

	rows := rows{it: &it}
	dest := make([]driver.Value, 3)
	values := make([][]driver.Value, 0)
	for {
		err := rows.Next(dest)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		row := make([]driver.Value, 3)
		copy(row, dest)
		values = append(values, row)
	}
	if g, w := len(values), 3; g != w {
		t.Fatalf("values length mismatch\nGot: %v\nWant: %v", g, w)
	}
	for i := int64(0); i < int64(len(values)); i++ {
		if g, w := values[i][0], i+1; g != w {
			t.Fatalf("COL1 value mismatch for row %d\nGot: %v\nWant: %v", i, g, w)
		}
		if i == 0 || i == 2 {
			if g, w := values[i][1], fmt.Sprintf("Test%d", i+1); g != w {
				t.Fatalf("COL2 value mismatch for row %d\nGot: %v\nWant: %v", i, g, w)
			}
			if g, w := values[i][2], 3.14*float64(i+1); g != w {
				t.Fatalf("COL3 value mismatch for row %d\nGot: %v\nWant: %v", i, g, w)
			}
		} else {
			if g, w := values[i][1], driver.Value(nil); g != w {
				t.Fatalf("COL2 value mismatch for row %d\nGot: %v\nWant: %v", i, g, w)
			}
			if g, w := values[i][2], driver.Value(nil); g != w {
				t.Fatalf("COL3 value mismatch for row %d\nGot: %v\nWant: %v", i, g, w)
			}
		}
	}
}

func TestRows_Next_Interval(t *testing.T) {
	interval, err := spanner.ParseInterval("P1Y2M3DT4H5M6.123456789S")
	if err != nil {
		t.Fatal(err)
	}
	value := spanner.NullInterval{Interval: interval, Valid: true}
	intervalType := &sppb.Type{Code: sppb.TypeCode_INTERVAL}
	arrayType := &sppb.Type{Code: sppb.TypeCode_ARRAY, ArrayElementType: intervalType}
	for _, tc := range []struct {
		name   string
		native bool
		array  any
	}{
		{"nullable", false, []spanner.NullInterval{value, {}}},
		{"native", true, []spanner.Interval{interval}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			it := &testIterator{
				metadata: &sppb.ResultSetMetadata{
					RowType: &sppb.StructType{Fields: []*sppb.StructType_Field{
						{Name: "v", Type: intervalType},
						{Name: "n", Type: intervalType},
						{Name: "a", Type: arrayType},
					}},
				},
				rows: []*spanner.Row{
					newRow(t, []string{"v", "n", "a"}, []any{value, spanner.NullInterval{}, tc.array}),
				},
			}
			r := rows{it: it, decodeToNativeArrays: tc.native}
			dest := make([]driver.Value, 3)
			if err := r.Next(dest); err != nil {
				t.Fatal(err)
			}
			if dest[0] != value.String() || dest[1] != nil || !reflect.DeepEqual(dest[2], tc.array) {
				t.Fatalf("got %v, want [%v nil %v]", dest, value, tc.array)
			}
			var scanned spanner.NullInterval
			if err := scanned.Scan(dest[0]); err != nil {
				t.Fatalf("failed to scan interval: %v", err)
			}
			if !reflect.DeepEqual(scanned, value) {
				t.Errorf("scanned %v, want %v", scanned, value)
			}
			if err := scanned.Scan(dest[1]); err != nil {
				t.Fatalf("failed to scan NULL interval: %v", err)
			}
			if scanned.Valid {
				t.Errorf("scanning NULL did not clear the previous interval: %v", scanned)
			}
		})
	}
}

func TestRows_Next_Unsupported(t *testing.T) {
	unspecifiedType := &sppb.Type{Code: sppb.TypeCode_TYPE_CODE_UNSPECIFIED}

	it := testIterator{
		metadata: &sppb.ResultSetMetadata{
			RowType: &sppb.StructType{
				Fields: []*sppb.StructType_Field{
					{Name: "COL1", Type: unspecifiedType},
				},
			},
		},
		rows: []*spanner.Row{
			newRow(t, []string{"COL1"}, []any{
				spanner.GenericColumnValue{
					Type:  unspecifiedType,
					Value: &structpb.Value{},
				},
			}),
		},
	}

	rows := rows{it: &it}

	dest := make([]driver.Value, 1)
	err := rows.Next(dest)
	if err == nil {
		t.Fatal("expected an error, but got nil")
	}
	const expectedError = "unsupported type TYPE_CODE_UNSPECIFIED, use spannerdriver.ExecOptions{DecodeOption: spannerdriver.DecodeOptionProto} to return the underlying protobuf value"
	if err.Error() != expectedError {
		t.Fatalf("expected error %q, but got %q", expectedError, err.Error())
	}
}

func TestEmptyRows(t *testing.T) {
	r := createDriverResultRows(&result{}, false, func() {}, &ExecOptions{})

	if g, w := r.Columns(), []string{"affected_rows"}; !cmp.Equal(g, w) {
		t.Fatalf("columns mismatch\n Got: %v\nWant: %v", g, w)
	}
	if r.HasNextResultSet() {
		t.Fatalf("unexpected next result set available")
	}
}

func TestEmptyRowsWithMetadataAndStats(t *testing.T) {
	r := createDriverResultRows(&result{}, false, func() {}, &ExecOptions{ReturnResultSetMetadata: true, ReturnResultSetStats: true})

	// The first result set should contain ResultSetMetadata.
	if g, w := r.Columns(), []string{"metadata"}; !cmp.Equal(g, w) {
		t.Fatalf("columns mismatch\n Got: %v\nWant: %v", g, w)
	}
	values := make([]driver.Value, 1)
	if err := r.Next(values); err != nil {
		t.Fatalf("unexpected error from Next: %v", err)
	}
	if g, w := reflect.TypeOf(values[0]), reflect.TypeOf(&sppb.ResultSetMetadata{}); g != w {
		t.Fatalf("result set metadata type mismatch\n Got: %v\nWant: %v", g, w)
	}
	if g, w := r.Next(values), io.EOF; !errors.Is(g, w) {
		t.Fatalf("next result set mismatch\n Got: %v\nWant: %v", g, w)
	}

	// The second result set should contain the actual data (which is empty).
	if !r.HasNextResultSet() {
		t.Fatalf("missing next result set")
	}
	if err := r.NextResultSet(); err != nil {
		t.Fatalf("unexpected error from NextResultSet: %v", err)
	}
	if g, w := r.Columns(), []string{"affected_rows"}; !cmp.Equal(g, w) {
		t.Fatalf("columns mismatch\n Got: %v\nWant: %v", g, w)
	}
	// There should be no data.
	if g, w := r.Next(values), io.EOF; !errors.Is(g, w) {
		t.Fatalf("next result set mismatch\n Got: %v\nWant: %v", g, w)
	}

	// The third result set should contain ResultSetStats.
	if !r.HasNextResultSet() {
		t.Fatalf("missing next result set")
	}
	if err := r.NextResultSet(); err != nil {
		t.Fatalf("unexpected error from NextResultSet: %v", err)
	}
	if err := r.Next(values); err != nil {
		t.Fatalf("unexpected error from Next: %v", err)
	}
	if g, w := reflect.TypeOf(values[0]), reflect.TypeOf(&sppb.ResultSetStats{}); g != w {
		t.Fatalf("result set stats type mismatch\n Got: %v\nWant: %v", g, w)
	}
	if g, w := r.Next(values), io.EOF; !errors.Is(g, w) {
		t.Fatalf("next result set mismatch\n Got: %v\nWant: %v", g, w)
	}

	// There should be no more result sets.
	if r.HasNextResultSet() {
		t.Fatalf("unexpected next result set available")
	}
}

func TestScanNumericAsFloat32(t *testing.T) {
	t.Parallel()

	db, server, teardown := setupTestDBConnection(t)
	defer teardown()
	ctx := context.Background()

	query := "select d from my_table"
	_ = server.TestSpanner.PutStatementResult(query, &testutil.StatementResult{
		Type: testutil.StatementResultResultSet,
		ResultSet: &sppb.ResultSet{
			Metadata: &sppb.ResultSetMetadata{
				RowType: &sppb.StructType{
					Fields: []*sppb.StructType_Field{
						{Name: "d", Type: &sppb.Type{Code: sppb.TypeCode_NUMERIC}},
					},
				},
			},
			Rows: []*structpb.ListValue{
				{Values: []*structpb.Value{structpb.NewStringValue("9.99")}},
			},
		},
	})

	for _, decodeToString := range []bool{false, true} {
		t.Run(fmt.Sprintf("DecodeToString:%v", decodeToString), func(t *testing.T) {
			c, err := db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c.ExecContext(ctx, fmt.Sprintf("set decode_numeric_to_string=%v", decodeToString)); err != nil {
				t.Fatal(err)
			}
			r, err := c.QueryContext(ctx, query)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = r.Close() }()
			for r.Next() {
				var d float32
				err := r.Scan(&d)
				// Decoding a numeric value to a more generic Go type is only supported if the driver
				// decodes the value to a string. The database/sql package then automatically converts
				// that string into the requested type (e.g. float32).
				if decodeToString {
					if err != nil {
						t.Fatal(err)
					}
				} else {
					if err == nil {
						t.Fatal("missing expected error")
					}
				}
			}
			if err := r.Err(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestIsPostgreSQLState(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		state *connectionstate.ConnectionState
		want  bool
	}{
		{
			name:  "NilState",
			state: nil,
			want:  false,
		},
		{
			name:  "GoogleSQL",
			state: createInitialConnectionStateWithDialect(databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL, connectionstate.TypeNonTransactional, nil),
			want:  false,
		},
		{
			name:  "PostgreSQL",
			state: createInitialConnectionStateWithDialect(databasepb.DatabaseDialect_POSTGRESQL, connectionstate.TypeTransactional, nil),
			want:  true,
		},
		{
			name:  "Unspecified",
			state: createConfiguredConnectionState(nil),
			want:  false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if g, w := isPostgreSQLState(tc.state), tc.want; g != w {
				t.Errorf("isPostgreSQLState mismatch\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

type errorIterator struct {
	testIterator
	err error
}

func (e *errorIterator) Next() (*spanner.Row, error) {
	return nil, e.err
}

func TestRows_HandleRowError(t *testing.T) {
	t.Parallel()

	permErr := status.Error(codes.PermissionDenied, "user has insufficient privileges")
	customErr := errors.New("custom error handler")

	tests := []struct {
		name        string
		state       *connectionstate.ConnectionState
		handleError func(error) error
		inErr       error
		wantErr     string
	}{
		{
			name:    "NilError",
			state:   nil,
			inErr:   nil,
			wantErr: "",
		},
		{
			name:    "EOF",
			state:   createInitialConnectionStateWithDialect(databasepb.DatabaseDialect_POSTGRESQL, connectionstate.TypeTransactional, nil),
			inErr:   io.EOF,
			wantErr: io.EOF.Error(),
		},
		{
			name:    "IteratorDone",
			state:   createInitialConnectionStateWithDialect(databasepb.DatabaseDialect_POSTGRESQL, connectionstate.TypeTransactional, nil),
			inErr:   iterator.Done,
			wantErr: iterator.Done.Error(),
		},
		{
			name:    "NilState_NoEnrichment",
			state:   nil,
			inErr:   permErr,
			wantErr: permErr.Error(),
		},
		{
			name:    "GoogleSQL_NoEnrichment",
			state:   createInitialConnectionStateWithDialect(databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL, connectionstate.TypeNonTransactional, nil),
			inErr:   permErr,
			wantErr: permErr.Error(),
		},
		{
			name:    "PostgreSQL_EnrichedWithSQLState",
			state:   createInitialConnectionStateWithDialect(databasepb.DatabaseDialect_POSTGRESQL, connectionstate.TypeTransactional, nil),
			inErr:   permErr,
			wantErr: "[SQLSTATE 42501] " + permErr.Error(),
		},
		{
			name:  "CustomHandleError_Precedence",
			state: createInitialConnectionStateWithDialect(databasepb.DatabaseDialect_POSTGRESQL, connectionstate.TypeTransactional, nil),
			handleError: func(err error) error {
				return customErr
			},
			inErr:   permErr,
			wantErr: customErr.Error(),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := &rows{
				state:       tc.state,
				handleError: tc.handleError,
			}
			err := r.handleRowError(tc.inErr)
			if tc.inErr == nil {
				if err != nil {
					t.Fatalf("expected nil error\nGot:  %v\nWant: nil", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected non-nil error\nGot:  nil\nWant: %v", tc.wantErr)
			}
			if g, w := err.Error(), tc.wantErr; g != w {
				t.Errorf("handleRowError message mismatch\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}

func TestRows_Next_ErrorEnrichment(t *testing.T) {
	t.Parallel()

	permErr := status.Error(codes.PermissionDenied, "user has insufficient privileges")

	tests := []struct {
		name    string
		state   *connectionstate.ConnectionState
		wantErr string
	}{
		{
			name:    "NilState",
			state:   nil,
			wantErr: permErr.Error(),
		},
		{
			name:    "GoogleSQL",
			state:   createInitialConnectionStateWithDialect(databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL, connectionstate.TypeNonTransactional, nil),
			wantErr: permErr.Error(),
		},
		{
			name:    "PostgreSQL",
			state:   createInitialConnectionStateWithDialect(databasepb.DatabaseDialect_POSTGRESQL, connectionstate.TypeTransactional, nil),
			wantErr: "[SQLSTATE 42501] " + permErr.Error(),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := createRows(tc.state, &errorIterator{err: permErr}, nil, &ExecOptions{}, nil)
			dest := make([]driver.Value, 1)
			err := r.Next(dest)
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			if g, w := err.Error(), tc.wantErr; g != w {
				t.Errorf("r.Next error mismatch\nGot:  %v\nWant: %v", g, w)
			}
		})
	}
}
