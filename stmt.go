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
	"fmt"
	"strconv"
	"strings"

	"cloud.google.com/go/spanner"
	"cloud.google.com/go/spanner/admin/database/apiv1/databasepb"
	"cloud.google.com/go/spanner/apiv1/spannerpb"
	"github.com/googleapis/go-sql-spanner/connectionstate"
	"github.com/googleapis/go-sql-spanner/parser"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
)

// SpannerNamedArg can be used for query parameters with a name that (might) start
// with an underscore. The generic database/sql package does not allow query parameters
// to start with an underscore, but Spanner allows this, and this struct can be used to
// work around the limitation in database/sql.
type SpannerNamedArg struct {
	NameInQuery string
	Value       any
}

var _ driver.Stmt = &stmt{}
var _ driver.StmtExecContext = &stmt{}
var _ driver.StmtQueryContext = &stmt{}
var _ driver.NamedValueChecker = &stmt{}

var nullValue = structpb.NewNullValue()

type stmt struct {
	conn            *conn
	numArgs         int
	query           string
	statementInfo   *parser.StatementInfo
	parsedStatement parser.ParsedStatement
	execOptions     *ExecOptions
}

func cloneExecOptions(opts *ExecOptions) *ExecOptions {
	if opts == nil {
		return nil
	}
	cloned := *opts
	if len(opts.PropertyValues) > 0 {
		cloned.PropertyValues = append([]PropertyValue(nil), opts.PropertyValues...)
	} else {
		cloned.PropertyValues = nil
	}
	if opts.QueryOptions.Options != nil {
		cloned.QueryOptions.Options = proto.CloneOf(opts.QueryOptions.Options)
	}
	if opts.QueryOptions.DirectedReadOptions != nil {
		cloned.QueryOptions.DirectedReadOptions = proto.CloneOf(opts.QueryOptions.DirectedReadOptions)
	}
	return &cloned
}

func extractExecOptionsValue(v any) (*ExecOptions, bool) {
	switch opts := v.(type) {
	case ExecOptions:
		return &opts, true
	case *ExecOptions:
		return opts, true
	default:
		return nil, false
	}
}

// extractExecOptions separates any ExecOptions or *ExecOptions arguments from the
// SQL parameter list without mutating args. If multiple ExecOptions arguments are
// provided, the last one takes precedence.
func extractExecOptions(args []driver.NamedValue) ([]driver.NamedValue, *ExecOptions) {
	firstIdx := -1
	var execOptions *ExecOptions
	for i, arg := range args {
		if opts, ok := extractExecOptionsValue(arg.Value); ok {
			if firstIdx < 0 {
				firstIdx = i
			}
			execOptions = opts
		}
	}
	if firstIdx < 0 {
		return args, nil
	}

	filtered := make([]driver.NamedValue, firstIdx, len(args)-1)
	copy(filtered, args[:firstIdx])
	for _, arg := range args[firstIdx+1:] {
		if _, ok := extractExecOptionsValue(arg.Value); ok {
			continue
		}
		arg.Ordinal = len(filtered) + 1
		filtered = append(filtered, arg)
	}
	return filtered, execOptions
}

func (s *stmt) effectiveExecOptions(tempExecOptions *ExecOptions) *ExecOptions {
	if tempExecOptions == nil {
		return cloneExecOptions(s.execOptions)
	}
	if s.execOptions == nil {
		return cloneExecOptions(tempExecOptions)
	}
	effectiveOptions := cloneExecOptions(s.execOptions)
	effectiveOptions.merge(tempExecOptions)
	return effectiveOptions
}

func (s *stmt) Close() error {
	return nil
}

func (s *stmt) NumInput() int {
	// Returning -1 disables database/sql's upfront argument-count check before
	// ExecContext/QueryContext. This is intentional: callers may pass ExecOptions
	// or *ExecOptions alongside SQL parameters. Stripping ExecOptions via
	// driver.ErrRemoveArgument in CheckNamedValue would require stashing it on
	// stmt between CheckNamedValue and ExecContext/QueryContext, which leaks
	// across calls if database/sql aborts before invoking ExecContext/QueryContext
	// (e.g., on too few arguments or invalid sql.Named names). Instead,
	// ExecContext and QueryContext strip ExecOptions from args and enforce the
	// exact s.numArgs count themselves. Because *sql.Stmt does not expose NumInput
	// and database/sql explicitly supports -1, returning -1 preserves full
	// argument-count checking for database/sql callers without sticky state.
	return -1
}

func (s *stmt) Exec(_ []driver.Value) (driver.Result, error) {
	return nil, spanner.ToSpannerError(status.Errorf(codes.Unimplemented, "use ExecContext instead"))
}

func (s *stmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	args, tempExecOptions := extractExecOptions(args)
	if s.numArgs >= 0 && len(args) != s.numArgs {
		return nil, fmt.Errorf("sql: expected %d arguments, got %d", s.numArgs, len(args))
	}
	execOptions := s.effectiveExecOptions(tempExecOptions)
	cleanup, err := s.conn.applyStatementScopedValues(execOptions)
	if err != nil {
		return nil, s.conn.handleTxError(err)
	}
	defer cleanup()
	res, err := s.conn.execParsed(ctx, s.query, s.parsedStatement, s.statementInfo, execOptions, args)
	return res, checkAndEnrichError(s.conn.isPostgreSQL(), err)
}

func (s *stmt) Query(_ []driver.Value) (driver.Rows, error) {
	return nil, spanner.ToSpannerError(status.Errorf(codes.Unimplemented, "use QueryContext instead"))
}

func (s *stmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	args, tempExecOptions := extractExecOptions(args)
	if s.numArgs >= 0 && len(args) != s.numArgs {
		return nil, fmt.Errorf("sql: expected %d arguments, got %d", s.numArgs, len(args))
	}
	execOptions := s.effectiveExecOptions(tempExecOptions)
	cleanup, err := s.conn.applyStatementScopedValues(execOptions)
	if err != nil {
		return nil, s.conn.handleTxError(err)
	}
	defer cleanup()
	rows, err := s.conn.queryParsed(ctx, s.query, s.parsedStatement, s.statementInfo, execOptions, args)
	return rows, checkAndEnrichError(s.conn.isPostgreSQL(), err)
}

func (s *stmt) CheckNamedValue(value *driver.NamedValue) error {
	if value == nil {
		return nil
	}
	if _, ok := value.Value.(ExecOptions); ok {
		return nil
	}
	if _, ok := value.Value.(*ExecOptions); ok {
		return nil
	}
	return s.conn.CheckNamedValue(value)
}

func prepareSpannerStmt(state *connectionstate.ConnectionState, parser *parser.StatementParser, q string, args []driver.NamedValue) (spanner.Statement, error) {
	parsedQuery, names, namesToIndex, err := parser.ParseParameters(q)
	if err != nil {
		return spanner.Statement{}, err
	}
	ss := spanner.NewStatement(parsedQuery)
	typedStrings := propertySendTypedStrings.GetValueOrDefault(state)
	// ParseParameters rewrites ? and @name to $n for PostgreSQL, so only
	// parameterized SQL written with $n comes back unchanged. With ? and @name an
	// unnamed argument may replace a named one, and callers can depend on that.
	usesDollarParams := parser.Dialect == databasepb.DatabaseDialect_POSTGRESQL && len(names) > 0 && parsedQuery == q
	var inQuery map[string]bool
	if usesDollarParams {
		inQuery = make(map[string]bool, len(names))
		for _, queryName := range names {
			inQuery[queryName] = true
		}
	}
	for i, v := range args {
		value := v.Value
		name := args[i].Name
		if sa, ok := args[i].Value.(SpannerNamedArg); ok {
			name = sa.NameInQuery
			value = sa.Value
		}
		if name != "" {
			found := false
			if _, ok := namesToIndex[name]; ok {
				found = true
			}
			if !found {
				for _, queryName := range names {
					if queryName == name {
						found = true
						break
					}
				}
			}
			if !found && len(namesToIndex) > 0 {
				for queryName := range namesToIndex {
					if strings.EqualFold(queryName, name) {
						name = queryName
						found = true
						break
					}
				}
			}
			if !found {
				for _, queryName := range names {
					if strings.EqualFold(queryName, name) {
						name = queryName
						break
					}
				}
			}
		}
		if name == "" && usesDollarParams {
			// The n-th argument is $n. v.Ordinal may be zero in argument lists
			// built outside database/sql.
			candidate := "p" + strconv.Itoa(i+1)
			// An earlier named argument for this $n wins.
			if _, assigned := ss.Params[candidate]; inQuery[candidate] && !assigned {
				name = candidate
			}
		} else if name == "" && len(names) > i {
			name = names[i]
		} else if index, ok := namesToIndex[name]; ok {
			name = "p" + strconv.Itoa(index)
		}
		if name != "" {
			converted := convertParam(value, typedStrings)
			if parser.Dialect == databasepb.DatabaseDialect_POSTGRESQL {
				converted = convertPGParam(converted)
			}
			ss.Params[name] = converted
		}
	}
	// Verify that all parameters have a value.
	for _, name := range names {
		if _, ok := ss.Params[name]; !ok {
			originalName := name
			for k, v := range namesToIndex {
				if fmt.Sprintf("p%d", v) == name {
					originalName = k
					break
				}
			}
			return spanner.Statement{}, spanner.ToSpannerError(status.Errorf(codes.InvalidArgument, "missing value for query parameter @%s", originalName))
		}
	}
	return ss, nil
}

// numInput returns len(names), or -1 for a PostgreSQL statement with a gap in
// its $n parameters, such as $1 and $3, so that database/sql accepts both three
// positional and two named arguments.
func numInput(dialect databasepb.DatabaseDialect, names []string) int {
	if dialect == databasepb.DatabaseDialect_POSTGRESQL {
		for _, name := range names {
			if n, err := strconv.Atoi(strings.TrimPrefix(name, "p")); err == nil && n > len(names) {
				return -1
			}
		}
	}
	return len(names)
}

func convertParam(v driver.Value, typedStrings bool) driver.Value {
	switch v := v.(type) {
	default:
		return v
	case string:
		if typedStrings {
			return v
		}
		// Send strings as untyped parameter values to allow automatic conversion to any type that is encoded as
		// strings. This for example allows DATE, TIMESTAMP, INTERVAL, JSON, INT64, etc. to all be set as a string
		// by the application.
		return spanner.GenericColumnValue{Value: structpb.NewStringValue(v)}
	case *string:
		if typedStrings {
			return v
		}
		if v == nil {
			return spanner.GenericColumnValue{Value: nullValue}
		}
		return spanner.GenericColumnValue{Value: structpb.NewStringValue(*v)}
	case []string:
		if typedStrings {
			return v
		}
		if v == nil {
			return spanner.GenericColumnValue{Value: nullValue}
		}
		values := make([]*structpb.Value, len(v))
		for i, s := range v {
			values[i] = structpb.NewStringValue(s)
		}
		return spanner.GenericColumnValue{Value: structpb.NewListValue(&structpb.ListValue{Values: values})}
	case *[]string:
		if typedStrings {
			return v
		}
		if v == nil {
			return spanner.GenericColumnValue{Value: nullValue}
		}
		values := make([]*structpb.Value, len(*v))
		for i, s := range *v {
			values[i] = structpb.NewStringValue(s)
		}
		return spanner.GenericColumnValue{Value: structpb.NewListValue(&structpb.ListValue{Values: values})}
	case []*string:
		if typedStrings {
			return v
		}
		if v == nil {
			return spanner.GenericColumnValue{Value: nullValue}
		}
		values := make([]*structpb.Value, len(v))
		for i, s := range v {
			if s == nil {
				values[i] = nullValue
			} else {
				values[i] = structpb.NewStringValue(*s)
			}
		}
		return spanner.GenericColumnValue{Value: structpb.NewListValue(&structpb.ListValue{Values: values})}
	case int:
		return int64(v)
	case []int:
		if v == nil {
			return []int64(nil)
		}
		res := make([]int64, len(v))
		for i, val := range v {
			res[i] = int64(val)
		}
		return res
	case uint:
		return int64(v)
	case []uint:
		if v == nil {
			return []int64(nil)
		}
		res := make([]int64, len(v))
		for i, val := range v {
			res[i] = int64(val)
		}
		return res
	case uint64:
		return int64(v)
	case []uint64:
		if v == nil {
			return []int64(nil)
		}
		res := make([]int64, len(v))
		for i, val := range v {
			res[i] = int64(val)
		}
		return res
	case *uint64:
		if v == nil {
			return (*int64)(nil)
		}
		vi := int64(*v)
		return &vi
	case *int:
		if v == nil {
			return (*int64)(nil)
		}
		vi := int64(*v)
		return &vi
	case []*int:
		if v == nil {
			return []*int64(nil)
		}
		res := make([]*int64, len(v))
		for i, val := range v {
			if val == nil {
				res[i] = nil
			} else {
				z := int64(*val)
				res[i] = &z
			}
		}
		return res
	case *[]int:
		if v == nil {
			return []int64(nil)
		}
		res := make([]int64, len(*v))
		for i, val := range *v {
			res[i] = int64(val)
		}
		return res
	case *uint:
		if v == nil {
			return (*int64)(nil)
		}
		vi := int64(*v)
		return &vi
	case []*uint:
		if v == nil {
			return []*int64(nil)
		}
		res := make([]*int64, len(v))
		for i, val := range v {
			if val == nil {
				res[i] = nil
			} else {
				z := int64(*val)
				res[i] = &z
			}
		}
		return res
	case *[]uint:
		if v == nil {
			return []int64(nil)
		}
		res := make([]int64, len(*v))
		for i, val := range *v {
			res[i] = int64(val)
		}
		return res
	case []*uint64:
		if v == nil {
			return []*int64(nil)
		}
		res := make([]*int64, len(v))
		for i, val := range v {
			if val == nil {
				res[i] = nil
			} else {
				z := int64(*val)
				res[i] = &z
			}
		}
		return res
	case *[]uint64:
		if v == nil {
			return []int64(nil)
		}
		res := make([]int64, len(*v))
		for i, val := range *v {
			res[i] = int64(val)
		}
		return res
	}
}

func convertPGParam(v driver.Value) driver.Value {
	if gcv, ok := v.(spanner.GenericColumnValue); ok {
		if gcv.Type != nil && gcv.Value != nil {
			if gcv.Type.Code == spannerpb.TypeCode_BOOL {
				if s, ok := gcv.Value.Kind.(*structpb.Value_StringValue); ok && s != nil {
					if b, err := parsePGBoolLiteral(s.StringValue); err == nil {
						gcv.Value = structpb.NewBoolValue(b)
						return gcv
					}
				}
			} else if gcv.Type.Code == spannerpb.TypeCode_ARRAY {
				if s, ok := gcv.Value.Kind.(*structpb.Value_StringValue); ok && s != nil {
					if parsedList, err := parsePGArrayLiteral(s.StringValue, gcv.Type.ArrayElementType); err == nil && parsedList != nil {
						gcv.Value = parsedList
						return gcv
					}
				}
			}
		}
	}
	return v
}

func parsePGBoolLiteral(s string) (bool, error) {
	lower := strings.ToLower(strings.TrimSpace(s))
	switch lower {
	case "t", "tr", "tru", "true", "y", "ye", "yes", "on", "1":
		return true, nil
	case "f", "fa", "fal", "fals", "false", "n", "no", "of", "off", "0":
		return false, nil
	}
	return false, fmt.Errorf("invalid boolean value: %q", s)
}

func isPGWhitespace(ch byte) bool {
	return ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r'
}

func parsePGArrayLiteral(str string, elemType *spannerpb.Type) (*structpb.Value, error) {
	trimmed := strings.TrimSpace(str)
	if !strings.HasPrefix(trimmed, "{") || !strings.HasSuffix(trimmed, "}") {
		return nil, fmt.Errorf("invalid PG array literal format")
	}
	inner := strings.TrimSpace(trimmed[1 : len(trimmed)-1])
	if inner == "" {
		return structpb.NewListValue(&structpb.ListValue{Values: []*structpb.Value{}}), nil
	}

	var values []*structpb.Value
	var current strings.Builder
	inQuotes := false
	escapeNext := false
	wasQuoted := false

	for i := 0; i < len(inner); i++ {
		ch := inner[i]
		if !inQuotes && isPGWhitespace(ch) && current.Len() == 0 {
			continue
		}
		if escapeNext {
			current.WriteByte(ch)
			escapeNext = false
			continue
		}
		if ch == '\\' {
			escapeNext = true
			continue
		}
		if ch == '"' {
			inQuotes = !inQuotes
			wasQuoted = true
			continue
		}
		if !inQuotes && (ch == '{' || ch == '}') {
			return nil, fmt.Errorf("nested or unquoted brace in array literal not supported: %c", ch)
		}
		if ch == ',' && !inQuotes {
			if current.Len() == 0 && !wasQuoted {
				return nil, fmt.Errorf("consecutive or leading comma in array literal")
			}
			val, err := convertPGArrayToken(current.String(), wasQuoted, elemType)
			if err != nil {
				return nil, err
			}
			values = append(values, val)
			current.Reset()
			wasQuoted = false
			continue
		}
		if !inQuotes && wasQuoted {
			if !isPGWhitespace(ch) {
				return nil, fmt.Errorf("unexpected character %q after closing quote", ch)
			}
			continue
		}
		current.WriteByte(ch)
	}
	if inQuotes {
		return nil, fmt.Errorf("unclosed double quote in array literal")
	}
	if escapeNext {
		return nil, fmt.Errorf("trailing backslash in array literal")
	}
	if current.Len() == 0 && !wasQuoted && len(values) > 0 {
		return nil, fmt.Errorf("trailing comma in array literal")
	}
	val, err := convertPGArrayToken(current.String(), wasQuoted, elemType)
	if err != nil {
		return nil, err
	}
	values = append(values, val)
	return structpb.NewListValue(&structpb.ListValue{Values: values}), nil
}

func convertPGArrayToken(token string, wasQuoted bool, elemType *spannerpb.Type) (*structpb.Value, error) {
	if !wasQuoted && strings.EqualFold(strings.TrimSpace(token), "NULL") {
		return structpb.NewNullValue(), nil
	}
	t := token
	if !wasQuoted {
		t = strings.TrimSpace(token)
	}

	elemCode := spannerpb.TypeCode_TYPE_CODE_UNSPECIFIED
	if elemType != nil {
		elemCode = elemType.Code
	}

	switch elemCode {
	case spannerpb.TypeCode_BOOL:
		b, err := parsePGBoolLiteral(t)
		if err != nil {
			return nil, err
		}
		return structpb.NewBoolValue(b), nil
	case spannerpb.TypeCode_FLOAT64, spannerpb.TypeCode_FLOAT32:
		trimmedT := strings.TrimSpace(t)
		lower := strings.ToLower(trimmedT)
		if lower == "inf" || lower == "infinity" || lower == "+inf" || lower == "+infinity" {
			return structpb.NewStringValue("Infinity"), nil
		}
		if lower == "-inf" || lower == "-infinity" {
			return structpb.NewStringValue("-Infinity"), nil
		}
		if lower == "nan" {
			return structpb.NewStringValue("NaN"), nil
		}
		f, err := strconv.ParseFloat(trimmedT, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid float value: %q", t)
		}
		return structpb.NewNumberValue(f), nil
	default:
		return structpb.NewStringValue(t), nil
	}
}

var _ SpannerResult = &result{}

type result struct {
	rowsAffected      int64
	lastInsertId      int64
	hasLastInsertId   bool
	batchUpdateCounts []int64
	operationID       string
}

var errNoLastInsertId = spanner.ToSpannerError(
	status.Errorf(codes.FailedPrecondition,
		"LastInsertId is only supported for INSERT statements that use a THEN RETURN clause "+
			"and that return exactly one row and one column "+
			"(e.g. `INSERT INTO MyTable (Val) values ('val1') THEN RETURN Id`)"))

func (r *result) LastInsertId() (int64, error) {
	if r.hasLastInsertId {
		return r.lastInsertId, nil
	}
	return 0, errNoLastInsertId
}

func (r *result) RowsAffected() (int64, error) {
	return r.rowsAffected, nil
}

var errNoBatchRowsAffected = spanner.ToSpannerError(status.Errorf(codes.FailedPrecondition, "BatchRowsAffected is only supported for batch DML results"))

func (r *result) BatchRowsAffected() ([]int64, error) {
	if r.batchUpdateCounts == nil {
		return nil, errNoBatchRowsAffected
	}
	return r.batchUpdateCounts, nil
}

var errNoOperationID = spanner.ToSpannerError(status.Errorf(codes.FailedPrecondition, "OperationID is only supported for DDL statements executed in ASYNC mode"))

func (r *result) OperationID() (string, error) {
	if r.operationID == "" {
		return "", errNoOperationID
	}
	return r.operationID, nil
}
