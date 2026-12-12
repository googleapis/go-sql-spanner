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
	"io"
	"log/slog"
	"slices"
	"sync"
	"time"

	"cloud.google.com/go/spanner"
	adminapi "cloud.google.com/go/spanner/admin/database/apiv1"
	adminpb "cloud.google.com/go/spanner/admin/database/apiv1/databasepb"
	"cloud.google.com/go/spanner/apiv1/spannerpb"
	"github.com/googleapis/go-sql-spanner/connectionstate"
	"github.com/googleapis/go-sql-spanner/parser"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// SpannerConn is the public interface for the raw Spanner connection for the
// sql driver. This interface can be used with the db.Conn().Raw() method.
type SpannerConn interface {
	// StartBatchDDL starts a DDL batch on the connection. After calling this
	// method all subsequent DDL statements will be cached locally. Calling
	// RunBatch will send all cached DDL statements to Spanner as one batch.
	// Use DDL batching to speed up the execution of multiple DDL statements.
	// Note that a DDL batch is not atomic. It is possible that some DDL
	// statements are executed successfully and some not.
	// See https://cloud.google.com/spanner/docs/schema-updates#order_of_execution_of_statements_in_batches
	// for more information on how Cloud Spanner handles DDL batches.
	StartBatchDDL() error
	// StartBatchDML starts a DML batch on the connection. After calling this
	// method all subsequent DML statements will be cached locally. Calling
	// RunBatch will send all cached DML statements to Spanner as one batch.
	// Use DML batching to speed up the execution of multiple DML statements.
	// DML batches can be executed both outside of a transaction and during
	// a read/write transaction. If a DML batch is executed outside an active
	// transaction, the batch will be applied atomically to the database if
	// successful and rolled back if one or more of the statements fail.
	// If a DML batch is executed as part of a transaction, the error will
	// be returned to the application, and the application can decide whether
	// to commit or rollback the transaction.
	StartBatchDML() error
	// RunBatch sends all batched DDL or DML statements to Spanner. This is a
	// no-op if no statements have been batched or if there is no active batch.
	RunBatch(ctx context.Context) error
	// RunDmlBatch sends all batched DML statements to Spanner. This is a
	// no-op if no statements have been batched or if there is no active DML batch.
	RunDmlBatch(ctx context.Context) (SpannerResult, error)
	// AbortBatch aborts the current DDL or DML batch and discards all batched
	// statements.
	AbortBatch() error
	// InDDLBatch returns true if the connection is currently in a DDL batch.
	InDDLBatch() bool
	// InDMLBatch returns true if the connection is currently in a DML batch.
	InDMLBatch() bool
	// GetBatchedStatements returns a copy of the statements that are currently
	// buffered to be executed as a DML or DDL batch. It returns an empty slice
	// if no batch is active, or if there are no statements buffered.
	GetBatchedStatements() []spanner.Statement

	// AutoBatchDml determines whether DML statements should automatically
	// be batched and sent to Spanner when a non-DML statement is encountered.
	// The update count that is returned for DML statements that are buffered
	// is by default 1. This default can be changed by setting the connection
	// variable AutoBatchDmlUpdateCount to a value other than 1.
	// This feature is only used in read/write transactions. DML statements
	// outside transactions are always executed directly.
	AutoBatchDml() bool
	SetAutoBatchDml(autoBatch bool) error
	// AutoBatchDmlUpdateCount determines the update count that is returned for
	// DML statements that are executed when AutoBatchDml is true.
	AutoBatchDmlUpdateCount() int64
	SetAutoBatchDmlUpdateCount(updateCount int64) error
	// AutoBatchDmlUpdateCountVerification enables/disables the verification
	// that the update count that was returned for automatically batched DML
	// statements was correct.
	AutoBatchDmlUpdateCountVerification() bool
	SetAutoBatchDmlUpdateCountVerification(verify bool) error

	// RetryAbortsInternally returns true if the connection automatically
	// retries all aborted transactions.
	RetryAbortsInternally() bool
	// SetRetryAbortsInternally enables/disables the automatic retry of aborted
	// transactions. If disabled, any aborted error from a transaction will be
	// propagated to the application.
	SetRetryAbortsInternally(retry bool) error

	// AutocommitDMLMode returns the current mode that is used for DML
	// statements outside a transaction. The default is Transactional.
	AutocommitDMLMode() AutocommitDMLMode
	// SetAutocommitDMLMode sets the mode to use for DML statements that are
	// executed outside transactions. The default is Transactional. Change to
	// PartitionedNonAtomic to use Partitioned DML instead of Transactional DML.
	// See https://cloud.google.com/spanner/docs/dml-partitioned for more
	// information on Partitioned DML.
	SetAutocommitDMLMode(mode AutocommitDMLMode) error

	// ReadOnlyStaleness returns the current staleness that is used for
	// queries in autocommit mode, and for read-only transactions.
	ReadOnlyStaleness() spanner.TimestampBound
	// SetReadOnlyStaleness sets the staleness to use for queries in autocommit
	// mode and for read-only transaction.
	SetReadOnlyStaleness(staleness spanner.TimestampBound) error
	// DirectedReadOptions returns the current directed read options of the connection.
	DirectedReadOptions() *spannerpb.DirectedReadOptions
	// SetDirectedReadOptions sets the directed read options of the connection.
	SetDirectedReadOptions(options *spannerpb.DirectedReadOptions) error

	// IsolationLevel returns the current default isolation level that is
	// used for read/write transactions on this connection.
	IsolationLevel() sql.IsolationLevel
	// SetIsolationLevel sets the default isolation level to use for read/write
	// transactions on this connection.
	SetIsolationLevel(level sql.IsolationLevel) error

	// DatabaseDialect returns the database dialect of the connection.
	DatabaseDialect() adminpb.DatabaseDialect

	// TransactionState returns the current PostgreSQL readiness transaction state ('I', 'T', 'E').
	TransactionState() connectionstate.TransactionState
	// InErrorTxBehavior returns the current behavior when a transaction fails.
	InErrorTxBehavior() connectionstate.InErrorTxBehavior
	// SetInErrorTxBehavior sets the behavior when a transaction fails.
	SetInErrorTxBehavior(behavior connectionstate.InErrorTxBehavior) error

	// ReadLockMode returns the current read lock mode that is used for read/write
	// transactions on this connection.
	ReadLockMode() spannerpb.TransactionOptions_ReadWrite_ReadLockMode
	// SetReadLockMode sets the read lock mode to use for read/write transactions
	// on this connection.
	//
	// The read lock mode option controls the locking behavior for read operations and queries within a
	// read-write transaction. It works in conjunction with the transaction's isolation level.
	//
	// PESSIMISTIC: Read locks are acquired immediately on read. This mode only applies to SERIALIZABLE
	// isolation. This mode prevents concurrent modifications by locking data throughout the transaction.
	// This reduces commit-time aborts due to conflicts but can increase how long transactions wait for
	// locks and the overall contention.
	//
	// OPTIMISTIC: Locks for reads within the transaction are not acquired on read. Instead, the locks
	// are acquired on commit to validate that read/queried data has not changed since the transaction
	// started. If a conflict is detected, the transaction will fail. This mode only applies to SERIALIZABLE
	// isolation. This mode defers locking until commit, which can reduce contention and improve throughput.
	// However, be aware that this increases the risk of transaction aborts if there's significant write
	// competition on the same data.
	//
	// READ_LOCK_MODE_UNSPECIFIED: This is the default if no mode is set. The locking behavior depends on
	// the isolation level:
	//
	// REPEATABLE_READ isolation: Locking semantics default to OPTIMISTIC. However, validation checks at
	// commit are only performed for queries using SELECT FOR UPDATE, statements with LOCK_SCANNED_RANGES
	// hints, and DML statements. Note: It is an error to explicitly set ReadLockMode when the isolation
	// level is REPEATABLE_READ.
	//
	// For all other isolation levels: If the read lock mode is not set, it defaults to PESSIMISTIC locking.
	SetReadLockMode(mode spannerpb.TransactionOptions_ReadWrite_ReadLockMode) error

	// TransactionTag returns the transaction tag that will be applied to the next
	// read/write transaction on this connection. The transaction tag that is set
	// on the connection is cleared when a read/write transaction is started.
	TransactionTag() string
	// SetTransactionTag sets the transaction tag that should be applied to the
	// next read/write transaction on this connection. The tag is cleared when a
	// read/write transaction is started.
	SetTransactionTag(transactionTag string) error

	// MaxCommitDelay returns the max commit delay that will be applied to read/write
	// transactions on this connection.
	MaxCommitDelay() time.Duration
	// SetMaxCommitDelay sets the max commit delay that will be applied to read/write
	// transactions on this connection.
	SetMaxCommitDelay(delay time.Duration) error

	// ExcludeTxnFromChangeStreams returns true if the next transaction should be excluded from change streams with the
	// DDL option `allow_txn_exclusion=true`.
	ExcludeTxnFromChangeStreams() bool
	// SetExcludeTxnFromChangeStreams sets whether the next transaction should be excluded from change streams with the
	// DDL option `allow_txn_exclusion=true`.
	SetExcludeTxnFromChangeStreams(excludeTxnFromChangeStreams bool) error

	// DecodeToNativeArrays indicates whether arrays with a Go native type
	// should be decoded to those native types instead of the corresponding
	// spanner.NullTypeName (e.g. []bool vs []spanner.NullBool).
	// See ExecOptions.DecodeToNativeArrays for more information.
	DecodeToNativeArrays() bool
	// SetDecodeToNativeArrays sets whether arrays with a Go native type
	// should be decoded to those native types instead of the corresponding
	// spanner.NullTypeName (e.g. []bool vs []spanner.NullBool).
	// See ExecOptions.DecodeToNativeArrays for more information.
	SetDecodeToNativeArrays(decodeToNativeArrays bool) error

	// Apply writes an array of mutations to the database. This method may only be called while the connection
	// is outside a transaction. Use BufferWrite to write mutations in a transaction.
	// See also spanner.Client#Apply
	Apply(ctx context.Context, ms []*spanner.Mutation, opts ...spanner.ApplyOption) (commitTimestamp time.Time, err error)

	// BufferWrite writes an array of mutations to the current transaction. This method may only be called while the
	// connection is in a read/write transaction. Use Apply to write mutations outside a transaction.
	// See also spanner.ReadWriteTransaction#BufferWrite
	BufferWrite(ms []*spanner.Mutation) error

	// CommitTimestamp returns the commit timestamp of the last implicit or explicit read/write transaction that
	// was executed on the connection, or an error if the connection has not executed a read/write transaction
	// that committed successfully. The timestamp is in the local timezone.
	CommitTimestamp() (commitTimestamp time.Time, err error)
	// CommitResponse returns the commit response of the last implicit or explicit read/write transaction that
	// was executed on the connection, or an error if the connection has not executed a read/write transaction
	// that committed successfully.
	CommitResponse() (commitResponse *spanner.CommitResponse, err error)
	// LastDDLOperationID returns the operation ID of the last DDL operation that was executed on this connection.
	LastDDLOperationID() string
	// ReadOnlyTransactionTimestamp returns the read timestamp chosen by Cloud Spanner
	// for the current read-only transaction, or an error if there is no active
	// read-only transaction.
	ReadOnlyTransactionTimestamp() (readTimestamp time.Time, err error)

	// UnderlyingClient returns the underlying Spanner client for the database.
	// The client cannot be used to access the current transaction or batch on
	// this connection. Executing a transaction or batch using the client that is
	// returned, does not affect this connection.
	// Note that multiple connections share the same Spanner client. Calling
	// this function on different connections to the same database, can
	// return the same Spanner client.
	UnderlyingClient() (client *spanner.Client, err error)

	// DetectStatementType returns the type of SQL statement.
	DetectStatementType(query string) parser.StatementType

	// resetTransactionForRetry resets the current transaction after it has
	// been aborted by Spanner. Calling this function on a transaction that
	// has not been aborted is not supported and will cause an error to be
	// returned.
	resetTransactionForRetry(ctx context.Context, errDuringCommit bool) error

	// setReadWriteTransactionOptions sets the ReadWriteTransactionOptions that should be
	// used for the current read/write transaction. This method should be called right
	// after starting a new read/write transaction.
	setReadWriteTransactionOptions(options *ReadWriteTransactionOptions)
}

var _ SpannerConn = &conn{}

type conn struct {
	parser        *parser.StatementParser
	connector     *connector
	closed        bool
	client        *spanner.Client
	adminClient   *adminapi.DatabaseAdminClient
	connId        string
	logger        *slog.Logger
	tx            *delegatingTransaction
	prevTx        *delegatingTransaction
	resetForRetry bool
	instance      string
	database      string
	dbIsolation   sql.IsolationLevel

	execSingleQuery              func(ctx context.Context, c *spanner.Client, statement spanner.Statement, statementInfo *parser.StatementInfo, bound spanner.TimestampBound, options *ExecOptions) *spanner.RowIterator
	execSingleQueryTransactional func(ctx context.Context, c *spanner.Client, statement spanner.Statement, statementInfo *parser.StatementInfo, options *ExecOptions) (rowIterator, *spanner.CommitResponse, error)
	execSingleDMLTransactional   func(ctx context.Context, c *spanner.Client, statement spanner.Statement, statementInfo *parser.StatementInfo, options *ExecOptions) (*result, *spanner.CommitResponse, error)
	execSingleDMLPartitioned     func(ctx context.Context, c *spanner.Client, statement spanner.Statement, options *ExecOptions) (int64, error)

	// state contains the current ConnectionState for this connection.
	state *connectionstate.ConnectionState
	// batch is the currently active DDL or DML batch on this connection.
	batch *batch
}

func (c *conn) isPostgreSQL() bool {
	return c != nil && c.DatabaseDialect() == adminpb.DatabaseDialect_POSTGRESQL
}

func (c *conn) UnderlyingClient() (*spanner.Client, error) {
	return c.client, nil
}

func (c *conn) DetectStatementType(query string) parser.StatementType {
	info := c.parser.DetectStatementType(query)
	return info.StatementType
}

func (c *conn) CommitTimestamp() (time.Time, error) {
	ts := propertyCommitTimestamp.GetValueOrDefault(c.state)
	if ts == nil {
		return time.Time{}, spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "this connection has not executed a read/write transaction that committed successfully"))
	}
	return *ts, nil
}

func (c *conn) CommitResponse() (commitResponse *spanner.CommitResponse, err error) {
	resp := propertyCommitResponse.GetValueOrDefault(c.state)
	if resp == nil {
		return nil, spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "this connection has not executed a read/write transaction that committed successfully"))
	}
	return resp, nil
}

func (c *conn) ReadOnlyTransactionTimestamp() (time.Time, error) {
	if !c.inTransaction() {
		return time.Time{}, spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "no active transaction"))
	}
	return c.tx.ReadOnlyTransactionTimestamp()
}

func (c *conn) clearCommitResponse() {
	_ = propertyCommitResponse.SetValue(c.state, nil, connectionstate.ContextUser)
	_ = propertyCommitTimestamp.SetValue(c.state, nil, connectionstate.ContextUser)
}

func (c *conn) setCommitResponse(commitResponse *spanner.CommitResponse) {
	if commitResponse == nil {
		c.clearCommitResponse()
		return
	}
	_ = propertyCommitResponse.SetValue(c.state, commitResponse, connectionstate.ContextUser)
	_ = propertyCommitTimestamp.SetValue(c.state, &commitResponse.CommitTs, connectionstate.ContextUser)
}

func (c *conn) LastDDLOperationID() string {
	return propertyLastDDLOperationID.GetValueOrDefault(c.state)
}

func (c *conn) setLastDDLOperationID(opID string) {
	_ = propertyLastDDLOperationID.SetValue(c.state, opID, connectionstate.ContextUser)
}

func (c *conn) showConnectionVariable(identifier parser.Identifier) (any, bool, error) {
	extension, name, err := toExtensionAndName(identifier)
	if err != nil {
		return nil, false, err
	}
	prop, err := c.state.FindProperty(extension, name)
	if err != nil {
		return nil, false, err
	}
	if prop.IsSensitive() {
		return nil, false, status.Errorf(codes.PermissionDenied, "cannot show sensitive connection property %q", prop.Key())
	}
	if prop.Key() == "default_transaction_isolation" {
		// This property only exists for PostgreSQL. If no value has been set, then the
		// SHOW statement reports the default isolation level of the session, which again
		// falls back to the default isolation level of the database.
		if value, hasValue, err := prop.GetValue(c.state); err != nil || hasValue {
			return value, hasValue, err
		}
		return propertyIsolationLevel.GetSessionValueOrDefault(c.state), false, nil
	}
	return prop.GetValue(c.state)
}

// effectiveIsolationLevel resolves sql.LevelDefault to the default isolation level of the database.
// Spanner uses Serializable if the database does not have a default isolation level.
func (c *conn) effectiveIsolationLevel(level sql.IsolationLevel) sql.IsolationLevel {
	if level != sql.LevelDefault {
		return level
	}
	if c.dbIsolation != sql.LevelDefault {
		return c.dbIsolation
	}
	return sql.LevelSerializable
}

func (c *conn) setConnectionVariable(identifier parser.Identifier, value string, local bool, transaction bool, statementScoped bool) error {
	if transaction && !local {
		// When transaction == true, then local must also be true.
		// We should never hit this condition, as this is an indication of a bug in the driver code.
		return status.Errorf(codes.FailedPrecondition, "transaction properties must be set as a local value")
	}
	if statementScoped && local {
		return status.Errorf(codes.FailedPrecondition, "cannot specify both statementScoped and local")
	}
	extension, name, err := toExtensionAndName(identifier)
	if err != nil {
		return err
	}
	if statementScoped {
		return c.state.SetStatementScopedValue(extension, name, value)
	}
	if local {
		return c.state.SetLocalValue(extension, name, value, transaction)
	}
	return c.state.SetValue(extension, name, value, connectionstate.ContextUser)
}

func toExtensionAndName(identifier parser.Identifier) (string, string, error) {
	var extension string
	var name string
	if len(identifier.Parts) == 1 {
		extension = ""
		name = identifier.Parts[0]
	} else if len(identifier.Parts) == 2 {
		extension = identifier.Parts[0]
		name = identifier.Parts[1]
	} else {
		return "", "", status.Errorf(codes.InvalidArgument, "invalid variable name: %s", identifier)
	}
	return extension, name, nil
}

func (c *conn) RetryAbortsInternally() bool {
	return propertyRetryAbortsInternally.GetValueOrDefault(c.state)
}

func (c *conn) SetRetryAbortsInternally(retry bool) error {
	_, err := c.setRetryAbortsInternally(retry)
	return err
}

func (c *conn) setRetryAbortsInternally(retry bool) (driver.Result, error) {
	if err := propertyRetryAbortsInternally.SetValue(c.state, retry, connectionstate.ContextUser); err != nil {
		return nil, err
	}
	return driver.ResultNoRows, nil
}

func (c *conn) AutocommitDMLMode() AutocommitDMLMode {
	return propertyAutocommitDmlMode.GetValueOrDefault(c.state)
}

func (c *conn) SetAutocommitDMLMode(mode AutocommitDMLMode) error {
	if mode == Unspecified {
		return spanner.ToSpannerError(status.Error(codes.InvalidArgument, "autocommit dml mode cannot be unspecified"))
	}
	_, err := c.setAutocommitDMLMode(mode)
	return err
}

func (c *conn) setAutocommitDMLMode(mode AutocommitDMLMode) (driver.Result, error) {
	if err := propertyAutocommitDmlMode.SetValue(c.state, mode, connectionstate.ContextUser); err != nil {
		return nil, err
	}
	return driver.ResultNoRows, nil
}

func (c *conn) ReadOnlyStaleness() spanner.TimestampBound {
	return propertyReadOnlyStaleness.GetValueOrDefault(c.state)
}

func (c *conn) SetReadOnlyStaleness(staleness spanner.TimestampBound) error {
	_, err := c.setReadOnlyStaleness(staleness)
	return err
}

func (c *conn) setReadOnlyStaleness(staleness spanner.TimestampBound) (driver.Result, error) {
	if err := propertyReadOnlyStaleness.SetValue(c.state, staleness, connectionstate.ContextUser); err != nil {
		return nil, err
	}
	return driver.ResultNoRows, nil
}

func (c *conn) readOnlyStalenessPointer() *spanner.TimestampBound {
	val := propertyReadOnlyStaleness.GetConnectionPropertyValue(c.state)
	if val == nil || !val.HasValue() {
		return nil
	}
	staleness, _ := val.GetValue()
	timestampBound := staleness.(spanner.TimestampBound)
	return &timestampBound
}

func (c *conn) DirectedReadOptions() *spannerpb.DirectedReadOptions {
	options := propertyDirectedRead.GetValueOrDefault(c.state)
	if options == nil {
		return nil
	}
	return proto.Clone(options).(*spannerpb.DirectedReadOptions)
}

func (c *conn) SetDirectedReadOptions(options *spannerpb.DirectedReadOptions) error {
	var cloned *spannerpb.DirectedReadOptions
	if options != nil {
		cloned = proto.Clone(options).(*spannerpb.DirectedReadOptions)
	}
	_, err := c.setDirectedReadOptions(cloned)
	return err
}

func (c *conn) setDirectedReadOptions(options *spannerpb.DirectedReadOptions) (driver.Result, error) {
	if err := propertyDirectedRead.SetValue(c.state, options, connectionstate.ContextUser); err != nil {
		return nil, err
	}
	return driver.ResultNoRows, nil
}

func (c *conn) IsolationLevel() sql.IsolationLevel {
	return propertyIsolationLevel.GetValueOrDefault(c.state)
}

func (c *conn) SetIsolationLevel(level sql.IsolationLevel) error {
	return propertyIsolationLevel.SetValue(c.state, level, connectionstate.ContextUser)
}

func (c *conn) DatabaseDialect() adminpb.DatabaseDialect {
	if c == nil {
		return adminpb.DatabaseDialect_DATABASE_DIALECT_UNSPECIFIED
	}
	if c.state != nil {
		if d := propertyDatabaseDialect.GetValueOrDefault(c.state); d != adminpb.DatabaseDialect_DATABASE_DIALECT_UNSPECIFIED {
			return d
		}
	}
	if c.parser == nil {
		return adminpb.DatabaseDialect_DATABASE_DIALECT_UNSPECIFIED
	}
	return c.parser.Dialect
}

// createDatabaseDialect returns the dialect to use for CREATE DATABASE statements,
// preferring the user-configured `dialect` property and falling back to DatabaseDialect().
func (c *conn) createDatabaseDialect() adminpb.DatabaseDialect {
	if c == nil {
		return adminpb.DatabaseDialect_DATABASE_DIALECT_UNSPECIFIED
	}
	if d := propertyDialect.GetValueOrDefault(c.state); d != adminpb.DatabaseDialect_DATABASE_DIALECT_UNSPECIFIED {
		return d
	}
	return c.DatabaseDialect()
}

func (c *conn) TransactionState() connectionstate.TransactionState {
	return c.state.TransactionState()
}

func (c *conn) InErrorTxBehavior() connectionstate.InErrorTxBehavior {
	return c.state.InErrorTxBehavior()
}

func (c *conn) SetInErrorTxBehavior(behavior connectionstate.InErrorTxBehavior) error {
	c.state.SetInErrorTxBehavior(behavior)
	return nil
}

func (c *conn) ReadLockMode() spannerpb.TransactionOptions_ReadWrite_ReadLockMode {
	return propertyReadLockMode.GetValueOrDefault(c.state)
}

func (c *conn) SetReadLockMode(mode spannerpb.TransactionOptions_ReadWrite_ReadLockMode) error {
	return propertyReadLockMode.SetValue(c.state, mode, connectionstate.ContextUser)
}

func (c *conn) MaxCommitDelay() time.Duration {
	return propertyMaxCommitDelay.GetValueOrDefault(c.state)
}

func (c *conn) maxCommitDelayPointer() *time.Duration {
	val := propertyMaxCommitDelay.GetConnectionPropertyValue(c.state)
	if val == nil || !val.HasValue() {
		return nil
	}
	maxCommitDelay, _ := val.GetValue()
	duration := maxCommitDelay.(time.Duration)
	return &duration
}

func (c *conn) SetMaxCommitDelay(delay time.Duration) error {
	return propertyMaxCommitDelay.SetValue(c.state, delay, connectionstate.ContextUser)
}

func (c *conn) ExcludeTxnFromChangeStreams() bool {
	return propertyExcludeTxnFromChangeStreams.GetValueOrDefault(c.state)
}

func (c *conn) SetExcludeTxnFromChangeStreams(excludeTxnFromChangeStreams bool) error {
	return propertyExcludeTxnFromChangeStreams.SetValue(c.state, excludeTxnFromChangeStreams, connectionstate.ContextUser)
}

func (c *conn) DecodeToNativeArrays() bool {
	return propertyDecodeToNativeArrays.GetValueOrDefault(c.state)
}

func (c *conn) SetDecodeToNativeArrays(decodeToNativeArrays bool) error {
	return propertyDecodeToNativeArrays.SetValue(c.state, decodeToNativeArrays, connectionstate.ContextUser)
}

func (c *conn) TransactionTag() string {
	return propertyTransactionTag.GetValueOrDefault(c.state)
}

func (c *conn) SetTransactionTag(transactionTag string) error {
	return propertyTransactionTag.SetValue(c.state, transactionTag, connectionstate.ContextUser)
}

func (c *conn) StatementTag() string {
	return propertyStatementTag.GetValueOrDefault(c.state)
}

func (c *conn) SetStatementTag(statementTag string) error {
	return propertyStatementTag.SetValue(c.state, statementTag, connectionstate.ContextUser)
}

func (c *conn) AutoBatchDml() bool {
	return propertyAutoBatchDml.GetValueOrDefault(c.state)
}

func (c *conn) SetAutoBatchDml(autoBatch bool) error {
	return propertyAutoBatchDml.SetValue(c.state, autoBatch, connectionstate.ContextUser)
}

func (c *conn) AutoBatchDmlUpdateCount() int64 {
	return propertyAutoBatchDmlUpdateCount.GetValueOrDefault(c.state)
}

func (c *conn) SetAutoBatchDmlUpdateCount(updateCount int64) error {
	return propertyAutoBatchDmlUpdateCount.SetValue(c.state, updateCount, connectionstate.ContextUser)
}

func (c *conn) AutoBatchDmlUpdateCountVerification() bool {
	return propertyAutoBatchDmlUpdateCountVerification.GetValueOrDefault(c.state)
}

func (c *conn) SetAutoBatchDmlUpdateCountVerification(verify bool) error {
	return propertyAutoBatchDmlUpdateCountVerification.SetValue(c.state, verify, connectionstate.ContextUser)
}

func (c *conn) StartBatchDDL() error {
	_, err := c.startBatchDDL()
	return checkAndEnrichError(c.isPostgreSQL(), err)
}

func (c *conn) StartBatchDML() error {
	_, err := c.startBatchDML( /* automatic = */ false)
	return checkAndEnrichError(c.isPostgreSQL(), err)
}

// StartBatchDMLWithOptions is not part of the public API of the database/sql driver.
// It is exported for internal reasons, and may receive breaking changes without prior notice.
//
// StartBatchDMLWithOptions starts a DML batch on the connection with the given execution options.
func (c *conn) StartBatchDMLWithOptions(options *ExecOptions) error {
	_, err := c.startBatchDMLWithOptions( /* automatic = */ false, options)
	return checkAndEnrichError(c.isPostgreSQL(), err)
}

func (c *conn) RunBatch(ctx context.Context) error {
	_, err := c.runBatch(ctx)
	return checkAndEnrichError(c.isPostgreSQL(), err)
}

func (c *conn) RunDmlBatch(ctx context.Context) (SpannerResult, error) {
	res, err := c.runBatch(ctx)
	if err != nil {
		if spannerRes, ok := res.(SpannerResult); ok {
			return spannerRes, checkAndEnrichError(c.isPostgreSQL(), err)
		}
		return nil, checkAndEnrichError(c.isPostgreSQL(), err)
	}
	spannerRes, ok := res.(SpannerResult)
	if !ok {
		err := spanner.ToSpannerError(status.Errorf(codes.FailedPrecondition, "not a DML batch"))
		return nil, checkAndEnrichError(c.isPostgreSQL(), err)
	}
	return spannerRes, nil
}

func (c *conn) AbortBatch() error {
	_, err := c.abortBatch()
	return checkAndEnrichError(c.isPostgreSQL(), err)
}

func (c *conn) InDDLBatch() bool {
	return c.batch != nil && c.batch.tp == parser.BatchTypeDdl
}

func (c *conn) InDMLBatch() bool {
	return (c.batch != nil && c.batch.tp == parser.BatchTypeDml) || (c.inTransaction() && c.tx.IsInBatch())
}

func (c *conn) GetBatchedStatements() []spanner.Statement {
	if c.batch == nil || c.batch.statements == nil {
		return []spanner.Statement{}
	}
	return slices.Clone(c.batch.statements)
}

func (c *conn) inBatch() bool {
	return c.InDDLBatch() || c.InDMLBatch()
}

func (c *conn) startBatchDDL() (driver.Result, error) {
	if c.batch != nil {
		return nil, spanner.ToSpannerError(status.Errorf(codes.FailedPrecondition, "This connection already has an active batch."))
	}
	if c.inTransaction() {
		return nil, spanner.ToSpannerError(status.Errorf(codes.FailedPrecondition, "This connection has an active transaction. DDL batches in transactions are not supported."))
	}
	c.logger.Debug("started ddl batch")
	c.batch = &batch{tp: parser.BatchTypeDdl}
	return driver.ResultNoRows, nil
}

func (c *conn) startBatchDML(automatic bool) (driver.Result, error) {
	return c.startBatchDMLWithOptions(automatic, nil)
}

func (c *conn) withBatchExecOptions(options *ExecOptions, fn func() error) error {
	restore := c.state.PushStatementScopedValues(false)
	defer restore()
	if err := c.applyExecOptionsToState(options); err != nil {
		return err
	}
	return fn()
}

func (c *conn) startBatchDMLWithOptions(automatic bool, tempOptions *ExecOptions) (driver.Result, error) {
	if c.inTransaction() {
		if err := c.checkInErrorTxState(nil); err != nil {
			return nil, err
		}
		if c.tx.IsInBatch() {
			return nil, spanner.ToSpannerError(status.Errorf(codes.FailedPrecondition, "This transaction already has an active batch."))
		}
		if propertyTransactionReadOnly.GetValueOrDefault(c.state) {
			return nil, spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "read-only transactions cannot write"))
		}
	} else if c.batch != nil {
		return nil, spanner.ToSpannerError(status.Errorf(codes.FailedPrecondition, "This connection already has an active batch."))
	}

	if tempOptions != nil {
		restore := c.state.PushStatementScopedValues(false)
		defer restore()
		if err := c.applyExecOptionsToState(tempOptions); err != nil {
			return nil, err
		}
	}
	execOptions, err := c.options( /* reset = */ true)
	if err != nil {
		return nil, err
	}
	if c.inTransaction() {
		return c.tx.StartBatchDML(execOptions, automatic)
	}
	c.logger.Debug("starting dml batch outside transaction")
	c.batch = &batch{tp: parser.BatchTypeDml, options: execOptions}
	return driver.ResultNoRows, nil
}

func (c *conn) runBatch(ctx context.Context) (driver.Result, error) {
	if c.inTransaction() {
		return c.tx.RunBatch(ctx)
	}

	if c.batch == nil {
		return nil, spanner.ToSpannerError(status.Errorf(codes.FailedPrecondition, "This connection does not have an active batch"))
	}
	switch c.batch.tp {
	case parser.BatchTypeDdl:
		return c.runDDLBatch(ctx)
	case parser.BatchTypeDml:
		return c.runDMLBatch(ctx)
	default:
		return nil, spanner.ToSpannerError(status.Errorf(codes.InvalidArgument, "Unknown batch type: %d", c.batch.tp))
	}
}

func (c *conn) runDDLBatch(ctx context.Context) (driver.Result, error) {
	statements := c.batch.statements
	c.batch = nil
	return c.execDDL(ctx, statements...)
}

func (c *conn) runDMLBatch(ctx context.Context) (SpannerResult, error) {
	if c.inTransaction() {
		return c.tx.RunDmlBatch(ctx)
	}

	statements := c.batch.statements
	options := c.batch.options
	if options == nil {
		options = &ExecOptions{}
	}
	localOptions := *options
	localOptions.QueryOptions.LastStatement = true
	localOptions.QueryOptions.DirectedReadOptions = nil
	c.batch = nil
	return c.execBatchDML(ctx, statements, &localOptions)
}

func (c *conn) abortBatch() (driver.Result, error) {
	if c.inTransaction() {
		return c.tx.AbortBatch()
	}

	c.batch = nil
	return driver.ResultNoRows, nil
}

func (c *conn) execDDL(ctx context.Context, statements ...spanner.Statement) (driver.Result, error) {
	if c.batch != nil && c.batch.tp == parser.BatchTypeDml {
		return nil, spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "This connection has an active DML batch"))
	}
	if c.batch != nil && c.batch.tp == parser.BatchTypeDdl {
		c.batch.statements = append(c.batch.statements, statements...)
		return driver.ResultNoRows, nil
	}

	if len(statements) > 0 {
		ddlStatements := make([]string, len(statements))
		for i, s := range statements {
			ddlStatements[i] = s.SQL
		}
		if c.parser.IsCreateDatabaseStatement(ddlStatements[0]) {
			op, err := c.adminClient.CreateDatabase(ctx, &adminpb.CreateDatabaseRequest{
				CreateStatement: ddlStatements[0],
				DatabaseDialect: c.createDatabaseDialect(),
				Parent:          c.instance,
				ExtraStatements: ddlStatements[1:],
			})
			if err != nil {
				return nil, err
			}
			c.setLastDDLOperationID(op.Name())

			if err := c.waitForDDLOperation(ctx, op.Name(), func(ctx context.Context) error {
				_, err := op.Wait(ctx)
				return err
			}); err != nil {
				return nil, err
			}
			mode := propertyDDLExecutionMode.GetValueOrDefault(c.state)
			if mode == DDLExecutionModeAsync || mode == DDLExecutionModeAsyncWait {
				return &result{operationID: op.Name()}, nil
			}
			return driver.ResultNoRows, nil
		} else if c.parser.IsDropDatabaseStatement(ddlStatements[0]) {
			if len(ddlStatements) > 1 {
				return nil, spanner.ToSpannerError(status.Error(codes.InvalidArgument, "DROP DATABASE cannot be used in a batch with other statements"))
			}
			stmt := &parser.ParsedDropDatabaseStatement{}
			if err := stmt.Parse(c.parser, ddlStatements[0]); err != nil {
				return nil, err
			}
			return (&executableDropDatabaseStatement{stmt}).execContext(ctx, c, nil, []driver.NamedValue{})
		}

		return c.executeDDLWithDefaultSequenceKindRetry(ctx, statements, ddlStatements)
	}
	return driver.ResultNoRows, nil
}

func (c *conn) waitForDDLOperation(ctx context.Context, opName string, waitFunc func(context.Context) error) error {
	mode := propertyDDLExecutionMode.GetValueOrDefault(c.state)
	switch mode {
	case DDLExecutionModeAsync:
		return nil
	case DDLExecutionModeAsyncWait:
		// Create a context with a timeout.
		ddlAsyncWaitTimeout := propertyDDLAsyncWaitTimeout.GetValueOrDefault(c.state)
		waitCtx, cancel := context.WithTimeout(ctx, ddlAsyncWaitTimeout)
		defer cancel()
		err := waitFunc(waitCtx)
		if err != nil {
			// If the error is DeadlineExceeded, then we return success.
			if status.Code(err) == codes.DeadlineExceeded || errors.Is(err, context.DeadlineExceeded) {
				return nil
			}
		}
		return err
	default:
		return waitFunc(ctx)
	}
}

func (c *conn) execBatchDML(ctx context.Context, statements []spanner.Statement, options *ExecOptions) (SpannerResult, error) {
	if len(statements) == 0 {
		return &result{}, nil
	}

	var affected []int64
	var err error
	if c.inTransaction() && c.tx.contextTransaction != nil {
		tx, ok := c.tx.contextTransaction.(*readWriteTransaction)
		if !ok {
			return nil, status.Errorf(codes.FailedPrecondition, "connection is in a transaction that is not a read/write transaction")
		}
		affected, err = tx.rwTx.BatchUpdateWithOptions(ctx, statements, options.QueryOptions)
	} else {
		_, err = c.client.ReadWriteTransactionWithOptions(ctx, func(ctx context.Context, transaction *spanner.ReadWriteTransaction) error {
			affected, err = transaction.BatchUpdateWithOptions(ctx, statements, options.QueryOptions)
			return err
		}, options.TransactionOptions)
	}
	res := &result{rowsAffected: sum(affected), batchUpdateCounts: affected}
	ba := toBatchError(res, err)
	return res, ba
}

func sum(affected []int64) int64 {
	sum := int64(0)
	for _, c := range affected {
		sum += c
	}
	return sum
}

// WriteMutationsWithOptions is not part of the public API of the database/sql driver.
// It is exported for internal reasons, and may receive breaking changes without prior notice.
//
// WriteMutationsWithOptions writes mutations using this connection with the given request options.
// The mutations are either buffered in the current transaction, or written directly to Spanner using
// a new read/write transaction if the connection does not have a transaction.
// When called inside a transaction before any statement has activated it on Spanner, non-empty
// TransactionTag and Priority apply to the transaction; once activated, transaction options are fixed.
//
// The function returns an error if the connection currently has a read-only transaction.
//
// The returned CommitResponse is nil if the connection currently has a transaction, as the mutations will only be
// applied to Spanner when the transaction commits.
func (c *conn) WriteMutationsWithOptions(ctx context.Context, ms []*spanner.Mutation, requestOptions *spannerpb.RequestOptions) (*spanner.CommitResponse, error) {
	if c.inTransaction() {
		if err := c.checkInErrorTxState(nil); err != nil {
			return nil, err
		}
		var prevTag string
		var restoreTag bool
		var prevPriority spannerpb.RequestOptions_Priority
		var restorePriority bool
		if requestOptions != nil && !propertyTransactionReadOnly.GetValueOrDefault(c.state) {
			if requestOptions.TransactionTag != "" {
				prevTag = propertyTransactionTag.GetValueOrDefault(c.state)
				restoreTag = true
				_ = propertyTransactionTag.SetLocalValue(c.state, requestOptions.TransactionTag)
			}
			if requestOptions.Priority != spannerpb.RequestOptions_PRIORITY_UNSPECIFIED {
				prevPriority = propertyCommitPriority.GetValueOrDefault(c.state)
				restorePriority = true
				_ = propertyCommitPriority.SetLocalValue(c.state, requestOptions.Priority)
			}
		}
		if err := c.BufferWrite(ms); err != nil {
			if restoreTag {
				_ = propertyTransactionTag.SetLocalValue(c.state, prevTag)
			}
			if restorePriority {
				_ = propertyCommitPriority.SetLocalValue(c.state, prevPriority)
			}
			return nil, checkAndEnrichError(c.isPostgreSQL(), err)
		}
		return nil, nil
	}
	// Reset transaction_tag after reading options without clearing statement_tag, which Apply does not consume.
	defer func() {
		_ = propertyTransactionTag.ResetValue(c.state, connectionstate.ContextUser)
	}()
	var applyOpts []spanner.ApplyOption
	transactionTag := propertyTransactionTag.GetValueOrDefault(c.state)
	if requestOptions != nil && requestOptions.TransactionTag != "" {
		transactionTag = requestOptions.TransactionTag
	}
	if transactionTag != "" {
		applyOpts = append(applyOpts, spanner.TransactionTag(transactionTag))
	}
	priority := propertyCommitPriority.GetValueOrDefault(c.state)
	if requestOptions != nil && requestOptions.Priority != spannerpb.RequestOptions_PRIORITY_UNSPECIFIED {
		priority = requestOptions.Priority
	}
	if priority != spannerpb.RequestOptions_PRIORITY_UNSPECIFIED {
		applyOpts = append(applyOpts, spanner.Priority(priority))
	}
	ts, err := c.Apply(ctx, ms, applyOpts...)
	if err != nil {
		return nil, checkAndEnrichError(c.isPostgreSQL(), err)
	}
	return &spanner.CommitResponse{CommitTs: ts}, nil
}

func (c *conn) Apply(ctx context.Context, ms []*spanner.Mutation, opts ...spanner.ApplyOption) (commitTimestamp time.Time, err error) {
	if c.inTransaction() {
		return time.Time{}, checkAndEnrichError(c.isPostgreSQL(), spanner.ToSpannerError(
			status.Error(
				codes.FailedPrecondition,
				"Apply may not be called while the connection is in a transaction. Use BufferWrite to write mutations in a transaction.")))
	}
	ts, err := c.client.Apply(ctx, ms, opts...)
	return ts, checkAndEnrichError(c.isPostgreSQL(), err)
}

func (c *conn) BufferWrite(ms []*spanner.Mutation) error {
	if err := c.checkInErrorTxState(nil); err != nil {
		return err
	}
	if !c.inTransaction() {
		return checkAndEnrichError(c.isPostgreSQL(), spanner.ToSpannerError(
			status.Error(
				codes.FailedPrecondition,
				"BufferWrite may not be called while the connection is not in a transaction. Use Apply to write mutations outside a transaction.")))
	}
	return c.handleTxError(c.tx.BufferWrite(ms))
}

// Ping implements the driver.Pinger interface.
// returns ErrBadConn if the connection is no longer valid.
func (c *conn) Ping(ctx context.Context) error {
	if c.closed {
		return driver.ErrBadConn
	}
	rows, err := c.QueryContext(ctx, "SELECT 1", []driver.NamedValue{})
	if err != nil {
		return driver.ErrBadConn
	}
	defer func() { _ = rows.Close() }()
	values := make([]driver.Value, 1)
	if err := rows.Next(values); err != nil {
		return driver.ErrBadConn
	}
	if values[0] != int64(1) {
		return driver.ErrBadConn
	}
	return nil
}

// ResetSession implements the driver.SessionResetter interface.
// returns ErrBadConn if the connection is no longer valid.
func (c *conn) ResetSession(_ context.Context) error {
	if c.closed {
		return driver.ErrBadConn
	}
	if c.inTransaction() {
		if err := c.tx.Rollback(); err != nil {
			return driver.ErrBadConn
		}
	}
	c.batch = nil
	c.resetForRetry = false

	_ = c.state.Reset(connectionstate.ContextUser)
	return nil
}

// IsValid implements the driver.Validator interface.
func (c *conn) IsValid() bool {
	// Mark the connection as invalid if it is still in a read/write transaction.
	// This ensures that the database/sql package discards the connection and releases
	// any locks this connection might hold.
	return !c.closed && !c.inReadWriteTransaction()
}

func (c *conn) CheckNamedValue(value *driver.NamedValue) error {
	if value == nil {
		return nil
	}

	if _, ok := value.Value.(ExecOptions); ok {
		return nil
	}
	if _, ok := value.Value.(*ExecOptions); ok {
		return nil
	}

	if checkIsValidType(value.Value) {
		return nil
	}

	// Convert directly if the value implements driver.Valuer. Although this
	// is also done by the default converter in the sql driver, that conversion
	// requires the value that is returned by Value() to be one of the base
	// types that is supported by database/sql. By doing this check here first,
	// we also support driver.Valuer types that return a Spanner-supported type,
	// such as for example []string.
	if valuer, ok := value.Value.(driver.Valuer); ok {
		if v, err := callValuerValue(valuer); err == nil {
			if checkIsValidType(v) {
				value.Value = v
				return nil
			}
		}
	}

	// Convert the value using the default sql driver. This uses driver.Valuer,
	// if implemented, and falls back to reflection. If the converted value is
	// a supported spanner type, use it. Otherwise, ignore any errors and
	// continue checking other supported spanner specific types.
	if v, err := driver.DefaultParameterConverter.ConvertValue(value.Value); err == nil {
		if checkIsValidType(v) {
			value.Value = v
			return nil
		}
	}

	// google-cloud-go/spanner knows how to deal with these
	if isStructOrArrayOfStructValue(value.Value) || isAnArrayOfProtoColumn(value.Value) {
		return nil
	}

	return spanner.ToSpannerError(status.Errorf(codes.InvalidArgument, "unsupported value type: %T", value.Value))
}

func (c *conn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

func (c *conn) PrepareContext(_ context.Context, query string) (driver.Stmt, error) {
	execOptions, err := c.options( /* reset = */ true)
	if err != nil {
		return nil, c.handleTxError(err)
	}
	_, args, _, err := c.parser.ParseParameters(query)
	if err != nil {
		return nil, checkAndEnrichError(c.isPostgreSQL(), c.handleTxError(err))
	}
	info := c.parser.DetectStatementType(query)
	parsedStatement, err := c.parser.ParseClientSideStatement(query)
	if err != nil {
		return nil, checkAndEnrichError(c.isPostgreSQL(), c.handleTxError(err))
	}
	return &stmt{conn: c, query: query, numArgs: len(args), execOptions: execOptions, statementInfo: info, parsedStatement: parsedStatement}, nil
}

// Adds any statement or transaction timeout to the given context. The deadline of the returned
// context will be the earliest of:
// 1. Any existing deadline on the input context.
// 2. Any existing transaction deadline.
// 3. A deadline calculated from the current time + the value of statement_timeout.
func (c *conn) addStatementAndTransactionTimeout(ctx context.Context) (context.Context, context.CancelFunc, error) {
	var statementDeadline time.Time
	var transactionDeadline time.Time
	var deadline time.Time
	var hasStatementDeadline bool
	var hasTransactionDeadline bool

	// Check if the connection has a value for statement_timeout.
	statementTimeout := propertyStatementTimeout.GetValueOrDefault(c.state)
	if statementTimeout != time.Duration(0) {
		hasStatementDeadline = true
		statementDeadline = time.Now().Add(statementTimeout)
	}
	// Check if the current transaction has a deadline.
	transactionDeadline, hasTransactionDeadline, err := c.transactionDeadline()
	if err != nil {
		return nil, nil, err
	}

	// If there is no statement_timeout and no current transaction deadline,
	// then can just use the input context as-is.
	if !hasStatementDeadline && !hasTransactionDeadline {
		return ctx, func() {}, nil
	}

	// If there is both a transaction and a statement deadline, then we use the earliest
	// of those two.
	if hasTransactionDeadline && hasStatementDeadline {
		if statementDeadline.Before(transactionDeadline) {
			deadline = statementDeadline
		} else {
			deadline = transactionDeadline
		}
	} else if hasStatementDeadline {
		deadline = statementDeadline
	} else {
		deadline = transactionDeadline
	}
	// context.WithDeadline automatically selects the earliest deadline of
	// the existing deadline on the context and the given deadline.
	newCtx, cancel := context.WithDeadline(ctx, deadline)
	return newCtx, cancel, nil
}

// transactionDeadline returns the deadline of the current transaction
// on the connection. This also activates the transaction if it is not
// yet activated.
func (c *conn) transactionDeadline() (time.Time, bool, error) {
	if c.tx == nil {
		return time.Time{}, false, nil
	}
	if err := c.tx.ensureActivated(); err != nil {
		return time.Time{}, false, err
	}
	deadline, hasDeadline := c.tx.deadline()
	return deadline, hasDeadline, nil
}

func (c *conn) applyStatementScopedValues(execOptions *ExecOptions) (cleanup func(), returnedErr error) {
	if execOptions == nil {
		return func() {}, nil
	}

	defer func() {
		if returnedErr != nil {
			// Clear any statement values that might have been set if we return an error, as that also means that we
			// are not returning a cleanup function.
			c.state.ClearStatementScopedValues()
		}
	}()
	values := execOptions.PropertyValues
	for _, value := range values {
		if err := c.setConnectionVariable(value.Identifier, value.Value /*local=*/, false /*transaction=*/, false /*statementScoped=*/, true); err != nil {
			return func() {}, err
		}
	}
	return c.state.ClearStatementScopedValues, nil
}

func (c *conn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	args, execOpts := extractExecOptions(args)
	if err := c.applyExecOptionsToState(execOpts); err != nil {
		return nil, c.handleTxError(err)
	}
	defer c.state.ClearStatementScopedValues()

	ok, statements, _ := c.parser.Split(query)
	if meta := propertyQueryMetadata.GetValueOrDefault(c.state); meta != nil {
		meta.IsMulti = ok
	}
	var rows driver.Rows
	var err error
	if ok {
		rows, err = queryMultiple(ctx, c, statements, args)
	} else {
		rows, err = c.querySingle(ctx, query /* isPartOfMultiStatementString = */, false, args)
	}
	return rows, checkAndEnrichError(c.isPostgreSQL(), err)
}

func (c *conn) querySingle(ctx context.Context, query string, isPartOfMultiStatementString bool, args []driver.NamedValue) (driver.Rows, error) {
	// Execute client side statement if it is one.
	clientStmt, err := c.parser.ParseClientSideStatement(query)
	if err != nil {
		return nil, c.handleTxError(err)
	}
	execOptions, err := c.options( /* reset = */ clientStmt == nil)
	if err != nil {
		return nil, c.handleTxError(err)
	}
	if isPartOfMultiStatementString {
		// Statements in a multi-statement SQL string must always be executed directly to ensure that the effects of the
		// statement is visible to the next statement in the SQL string.
		execOptions.DirectExecuteQuery = true
	}
	statementInfo := c.parser.DetectStatementType(query)
	return c.queryParsed(ctx, query, clientStmt, statementInfo, execOptions, args)
}

func (c *conn) checkInErrorTxState(clientStmt parser.ParsedStatement) error {
	isCommitOrRollback := false
	if clientStmt != nil {
		switch clientStmt.(type) {
		case *parser.ParsedCommitStatement, *parser.ParsedRollbackStatement, *parser.ParsedRollbackToSavepointStatement:
			isCommitOrRollback = true
		}
	}
	if err := c.state.CheckInErrorTxState(isCommitOrRollback); err != nil {
		return checkAndEnrichError(c.isPostgreSQL(), err)
	}
	return nil
}

func (c *conn) handleTxError(err error) error {
	if err == nil || err == io.EOF || err == iterator.Done || err == driver.ErrBadConn || err == driver.ErrSkip {
		return err
	}
	if c.inTransaction() {
		c.state.SetTransactionFailed()
		if c.state.InErrorTxBehavior() == connectionstate.InErrorTxBehaviorEnforceInErrorState && c.tx != nil {
			c.tx.rollbackBackendTransaction()
		}
	}
	return checkAndEnrichError(c.isPostgreSQL(), err)
}

func (c *conn) queryParsed(ctx context.Context, query string, clientStmt parser.ParsedStatement, statementInfo *parser.StatementInfo, execOptions *ExecOptions, args []driver.NamedValue) (driver.Rows, error) {
	if err := c.checkInErrorTxState(clientStmt); err != nil {
		return nil, err
	}
	if clientStmt != nil {
		execStmt, err := createExecutableStatement(clientStmt)
		if err != nil {
			return nil, c.handleTxError(err)
		}
		rows, err := execStmt.queryContext(ctx, c, execOptions, args)
		if err != nil {
			return nil, c.handleTxError(err)
		}
		return rows, nil
	}
	rows, err := c.queryContext(ctx, query, statementInfo, execOptions, args)
	if err != nil {
		return nil, c.handleTxError(err)
	}
	return rows, nil
}

func (c *conn) queryContext(ctx context.Context, query string, statementInfo *parser.StatementInfo, execOptions *ExecOptions, args []driver.NamedValue) (returnedRows driver.Rows, returnedErr error) {
	ctx, cancelCause := context.WithCancelCause(ctx)
	cancel := func() {
		cancelCause(nil)
	}
	defer func() {
		if returnedErr != nil {
			cancel()
		}
	}()
	// Clear the commit timestamp of this connection before we execute the query.
	c.clearCommitResponse()

	// Check if the execution options contains an instruction to execute
	// a specific partition of a PartitionedQuery.
	if pq := execOptions.PartitionedQueryOptions.ExecutePartition.PartitionedQuery; pq != nil {
		return pq.execute(ctx, cancel, execOptions.PartitionedQueryOptions.ExecutePartition.Index)
	}

	stmt, err := prepareSpannerStmt(c.state, c.parser, query, args)
	if err != nil {
		return nil, err
	}

	// TODO: Refactor queryContext and execContext into one unified method.
	// DDL statements are not supported in QueryContext so use the execContext method for the execution.
	// DML statements that are executed during a DML batch should also be re-routed to execContext for execution.
	isPlainDml := statementInfo.StatementType == parser.StatementTypeDml && !statementInfo.HasThenReturn
	shouldUseDmlBatch := c.InDMLBatch() && isPlainDml
	// DML statements that should use a Partitioned DML transaction should also be re-routed to execContext.
	shouldUsePDML := !c.inTransaction() && c.AutocommitDMLMode() == PartitionedNonAtomic && isPlainDml
	if statementInfo.StatementType == parser.StatementTypeDdl || shouldUseDmlBatch || shouldUsePDML {
		res, err := c.execContext(ctx, query, statementInfo, execOptions, args)
		if err != nil {
			return nil, err
		}
		return createDriverResultRows(res, shouldUsePDML, cancel, execOptions), nil
	}

	var iter rowIterator
	if c.tx == nil {
		if statementInfo.StatementType == parser.StatementTypeDml {
			// Use a read/write transaction to execute the statement.
			var commitResponse *spanner.CommitResponse
			iter, commitResponse, err = c.execSingleQueryTransactional(ctx, c.client, stmt, statementInfo, execOptions)
			if err != nil {
				return nil, err
			}
			c.setCommitResponse(commitResponse)
		} else if execOptions.PartitionedQueryOptions.PartitionQuery {
			return nil, spanner.ToSpannerError(status.Errorf(codes.FailedPrecondition, "PartitionQuery is only supported in batch read-only transactions"))
		} else if execOptions.PartitionedQueryOptions.AutoPartitionQuery || propertyAutoPartitionMode.GetValueOrDefault(c.state) {
			return c.executeAutoPartitionedQuery(ctx, cancel, query, statementInfo, execOptions, args)
		} else {
			// The statement was either detected as being a query, or potentially not recognized at all.
			// In that case, just default to using a single-use read-only transaction and let Spanner
			// return an error if the statement is not suited for that type of transaction.
			iter = &readOnlyRowIterator{c.execSingleQuery(ctx, c.client, stmt, statementInfo, c.ReadOnlyStaleness(), execOptions), statementInfo.StatementType}
		}
	} else {
		if execOptions.PartitionedQueryOptions.PartitionQuery {
			// The driver.Rows instance that is returned for partitionQuery does not
			// contain a context, and therefore also does not cancel the context when it is closed.
			defer cancel()
			return c.tx.partitionQuery(ctx, stmt, execOptions)
		}
		iter, err = c.tx.Query(ctx, stmt, statementInfo.StatementType, execOptions)
		if err != nil {
			return nil, err
		}
	}
	res := createRows(c.state, iter, cancel, execOptions, c.handleTxError)
	if execOptions.DirectExecuteQuery {
		if err := c.directExecuteQuery(ctx, cancelCause, res, execOptions); err != nil {
			return nil, err
		}
	}
	return res, nil
}

// directExecuteQuery blocks until the first PartialResultSet has been returned by Spanner. Any statement_timeout and/or
// transaction_timeout is used while waiting for the first result to be returned.
func (c *conn) directExecuteQuery(ctx context.Context, cancelQuery context.CancelCauseFunc, res *rows, execOptions *ExecOptions) error {
	statementCtx := ctx
	if execOptions.DirectExecuteContext != nil {
		statementCtx = execOptions.DirectExecuteContext
	}
	// Add the statement or transaction deadline to the context.
	statementCtx, cancelStatement, err := c.addStatementAndTransactionTimeout(statementCtx)
	if err != nil {
		return err
	}
	defer cancelStatement()

	// Asynchronously fetch the first partial result set from Spanner.
	done := make(chan struct{})
	go func() {
		// Calling res.getColumns() ensures that the first PartialResultSet has been returned, as it contains the
		// metadata of the query.
		defer close(done)
		res.getColumns()
	}()
	// Wait until either the done channel is closed or the context is done.
	var statementErr error
	select {
	case <-statementCtx.Done():
		statementErr = statementCtx.Err()
		// Cancel the query execution.
		cancelQuery(statementCtx.Err())
	case <-done:
	}

	// Now wait until done channel is closed. This could be because the execution finished
	// successfully, or because the context was cancelled, which again causes the execution
	// to (eventually) fail.
	<-done
	if res.dirtyErr != nil && !errors.Is(res.dirtyErr, iterator.Done) {
		_ = res.Close()
		if statementErr != nil {
			// Create a status error from the statement error and wrap both the Spanner error and the status error into
			// one error. This will preserve the DeadlineExceeded error code from statementErr, and include the request
			// ID from the Spanner error.
			s := status.FromContextError(statementErr)
			return errors.Join(s.Err(), res.dirtyErr)
		}
		return res.dirtyErr
	}
	return nil
}

func (c *conn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	// TODO: Implement support for multi-statement SQL strings.
	args, execOpts := extractExecOptions(args)
	if err := c.applyExecOptionsToState(execOpts); err != nil {
		return nil, c.handleTxError(err)
	}
	defer c.state.ClearStatementScopedValues()

	res, err := c.execSingle(ctx, query, args)
	return res, checkAndEnrichError(c.isPostgreSQL(), err)
}

func (c *conn) execSingle(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	// Execute client side statement if it is one.
	stmt, err := c.parser.ParseClientSideStatement(query)
	if err != nil {
		return nil, c.handleTxError(err)
	}
	execOptions, err := c.options( /*reset = */ stmt == nil)
	if err != nil {
		return nil, c.handleTxError(err)
	}
	statementInfo := c.parser.DetectStatementType(query)
	return c.execParsed(ctx, query, stmt, statementInfo, execOptions, args)
}

func (c *conn) execParsed(ctx context.Context, query string, stmt parser.ParsedStatement, statementInfo *parser.StatementInfo, execOptions *ExecOptions, args []driver.NamedValue) (driver.Result, error) {
	if err := c.checkInErrorTxState(stmt); err != nil {
		return nil, err
	}
	if stmt != nil {
		execStmt, err := createExecutableStatement(stmt)
		if err != nil {
			return nil, c.handleTxError(err)
		}
		res, err := execStmt.execContext(ctx, c, execOptions, args)
		if err != nil {
			return nil, c.handleTxError(err)
		}
		return res, nil
	}
	res, err := c.execContext(ctx, query, statementInfo, execOptions, args)
	if err != nil {
		return nil, c.handleTxError(err)
	}
	return res, nil
}

func (c *conn) execContext(ctx context.Context, query string, statementInfo *parser.StatementInfo, execOptions *ExecOptions, args []driver.NamedValue) (returnedResult driver.Result, returnedErr error) {
	// Add the statement/transaction deadline to the context.
	ctx, cancel, err := c.addStatementAndTransactionTimeout(ctx)
	if err != nil {
		return nil, err
	}
	defer cancel()
	// Clear the commit timestamp of this connection before we execute the statement.
	c.clearCommitResponse()

	// Use admin API if DDL statement is provided.
	if statementInfo.StatementType == parser.StatementTypeDdl {
		// Spanner does not support DDL in transactions, and although it is technically possible to execute DDL
		// statements while a transaction is active, we return an error to avoid any confusion whether the DDL
		// statement is executed as part of the active transaction or not.
		if c.inTransaction() {
			return nil, spanner.ToSpannerError(status.Errorf(codes.FailedPrecondition, "cannot execute DDL as part of a transaction"))
		}
		return c.execDDL(ctx, spanner.NewStatement(query))
	}

	ss, err := prepareSpannerStmt(c.state, c.parser, query, args)
	if err != nil {
		return nil, err
	}

	// Start an automatic DML batch.
	if c.AutoBatchDml() && !c.inBatch() && c.inTransaction() && statementInfo.StatementType == parser.StatementTypeDml && !statementInfo.HasThenReturn {
		if _, err := c.startBatchDML( /* automatic = */ true); err != nil {
			return nil, err
		}
	}

	var res *result
	var commitResponse *spanner.CommitResponse
	if c.tx == nil {
		if c.InDMLBatch() {
			c.batch.statements = append(c.batch.statements, ss)
			res = &result{}
		} else {
			dmlMode := c.AutocommitDMLMode()
			if execOptions.AutocommitDMLMode != Unspecified {
				dmlMode = execOptions.AutocommitDMLMode
			}
			if dmlMode == Transactional {
				res, commitResponse, err = c.execSingleDMLTransactional(ctx, c.client, ss, statementInfo, execOptions)
				if err == nil {
					c.setCommitResponse(commitResponse)
				}
			} else if dmlMode == PartitionedNonAtomic {
				var rowsAffected int64
				rowsAffected, err = c.execSingleDMLPartitioned(ctx, c.client, ss, execOptions)
				res = &result{rowsAffected: rowsAffected}
			} else {
				return nil, status.Errorf(codes.FailedPrecondition, "invalid dml mode: %s", dmlMode.String())
			}
		}
	} else {
		res, err = c.tx.ExecContext(ctx, ss, statementInfo, execOptions.QueryOptions)
	}
	if err != nil {
		return nil, err
	}
	return res, nil
}

// options returns and optionally resets the ExecOptions for the next statement.
func (c *conn) options(resetTags bool) (*ExecOptions, error) {
	if resetTags {
		defer func() {
			// Only reset the transaction tag if there is no active transaction on the connection.
			if !c.inTransaction() {
				_ = propertyTransactionTag.ResetValue(c.state, connectionstate.ContextUser)
			}
			_ = propertyStatementTag.ResetValue(c.state, connectionstate.ContextUser)
		}()
	}

	partitionedQueryOpts := PartitionedQueryOptions{
		PartitionQuery: propertyPartitionQuery.GetValueOrDefault(c.state),
		PartitionOptions: spanner.PartitionOptions{
			PartitionBytes: propertyPartitionBytes.GetValueOrDefault(c.state),
		},
		ExecutePartition: propertyExecutePartition.GetValueOrDefault(c.state),
	}
	if c.state.HasStatementScopedValue(propertyAutoPartitionMode) {
		partitionedQueryOpts.AutoPartitionQuery = propertyAutoPartitionMode.GetValueOrDefault(c.state)
	}
	if c.state.HasStatementScopedValue(propertyMaxPartitionedParallelism) {
		partitionedQueryOpts.MaxParallelism = propertyMaxPartitionedParallelism.GetValueOrDefault(c.state)
	}
	if c.state.HasStatementScopedValue(propertyMaxPartitions) {
		partitionedQueryOpts.PartitionOptions.MaxPartitions = int64(propertyMaxPartitions.GetValueOrDefault(c.state))
	}

	txOpts := c.buildTransactionOptions()
	if !c.state.HasStatementScopedValue(propertyBeginTransactionOption) {
		// Leave BeginTransactionOption unspecified unless overridden for this statement so
		// conn.options() does not freeze the session default onto prepared statements (instead
		// of resolving it later via getTransactionOptions) or populate it on autocommit
		// ReadWriteTransactionWithOptions calls.
		txOpts.BeginTransactionOption = spanner.DefaultBeginTransaction
	}

	effectiveOptions := &ExecOptions{
		DecodeOption:            propertyDecodeOption.GetValueOrDefault(c.state),
		DecodeToNativeArrays:    propertyDecodeToNativeArrays.GetValueOrDefault(c.state),
		AutocommitDMLMode:       propertyAutocommitDmlMode.GetValueOrDefault(c.state),
		ReturnResultSetMetadata: propertyReturnResultSetMetadata.GetValueOrDefault(c.state),
		ReturnResultSetStats:    propertyReturnResultSetStats.GetValueOrDefault(c.state),
		DirectExecuteQuery:      propertyDirectExecuteQuery.GetValueOrDefault(c.state),
		DirectExecuteContext:    propertyDirectExecuteContext.GetValueOrDefault(c.state),
		QueryMetadata:           propertyQueryMetadata.GetValueOrDefault(c.state),
		QueryOptions:            c.buildQueryOptions(),
		TransactionOptions:      txOpts,
		PartitionedQueryOptions: partitionedQueryOpts,
		TimestampBound:          c.readOnlyStalenessPointer(),
	}
	return effectiveOptions, nil
}

func (c *conn) Close() error {
	if c.inTransaction() {
		_ = c.Rollback(context.Background())
	}
	return c.connector.decreaseConnCount()
}

func noTransaction() error {
	return status.Errorf(codes.FailedPrecondition, "connection does not have a transaction")
}

func (c *conn) resetTransactionForRetry(ctx context.Context, errDuringCommit bool) error {
	if errDuringCommit {
		if c.prevTx == nil {
			return noTransaction()
		}
		c.tx = c.prevTx
		c.tx.closed = false
		// If the aborted error happened during the Commit, then the transaction
		// context has been cancelled, and we need to create a new one.
		if rwTx, ok := c.tx.contextTransaction.(*readWriteTransaction); ok {
			rwTx.state = readWriteTxStateActive
			newCtx, cancel := c.addTransactionTimeout(c.tx.ctx)
			rwTx.ctx = newCtx
			// Make sure that we cancel the new context when the transaction is closed.
			origClose := rwTx.close
			rwTx.close = func(result txResult, commitResponse *spanner.CommitResponse, commitErr error) {
				origClose(result, commitResponse, commitErr)
				cancel()
			}
		}
		c.resetForRetry = true
	} else if c.tx == nil {
		return noTransaction()
	}
	return c.tx.resetForRetry(ctx)
}

func (c *conn) setReadWriteTransactionOptions(options *ReadWriteTransactionOptions) {
	if options == nil {
		return
	}
	if options.DisableInternalRetries {
		_ = propertyRetryAbortsInternally.SetLocalValue(c.state, !options.DisableInternalRetries)
	}
	if options.TransactionOptions.BeginTransactionOption != spanner.DefaultBeginTransaction {
		_ = propertyBeginTransactionOption.SetLocalValue(c.state, options.TransactionOptions.BeginTransactionOption)
	}
	if options.TransactionOptions.CommitOptions.MaxCommitDelay != nil {
		_ = propertyMaxCommitDelay.SetLocalValue(c.state, *options.TransactionOptions.CommitOptions.MaxCommitDelay)
	}
	if options.TransactionOptions.CommitOptions.ReturnCommitStats {
		_ = propertyReturnCommitStats.SetLocalValue(c.state, options.TransactionOptions.CommitOptions.ReturnCommitStats)
	}
	if options.TransactionOptions.TransactionTag != "" {
		_ = propertyTransactionTag.SetLocalValue(c.state, options.TransactionOptions.TransactionTag)
	}
	if options.TransactionOptions.ReadLockMode != spannerpb.TransactionOptions_ReadWrite_READ_LOCK_MODE_UNSPECIFIED {
		_ = propertyReadLockMode.SetLocalValue(c.state, options.TransactionOptions.ReadLockMode)
	}
	if options.TransactionOptions.IsolationLevel != spannerpb.TransactionOptions_ISOLATION_LEVEL_UNSPECIFIED {
		_ = propertyIsolationLevel.SetLocalValue(c.state, toSqlIsolationLevelOrDefault(options.TransactionOptions.IsolationLevel))
	}
	if options.TransactionOptions.ExcludeTxnFromChangeStreams {
		_ = propertyExcludeTxnFromChangeStreams.SetLocalValue(c.state, options.TransactionOptions.ExcludeTxnFromChangeStreams)
	}
	if options.TransactionOptions.CommitPriority != spannerpb.RequestOptions_PRIORITY_UNSPECIFIED {
		_ = propertyCommitPriority.SetLocalValue(c.state, options.TransactionOptions.CommitPriority)
	}
}

func (c *conn) getTransactionOptions(execOptions *ExecOptions) ReadWriteTransactionOptions {
	txOpts := ReadWriteTransactionOptions{
		TransactionOptions:     execOptions.TransactionOptions,
		DisableInternalRetries: !c.RetryAbortsInternally(),
	}
	// Only use the default isolation level from the connection if the ExecOptions
	// did not contain a more specific isolation level.
	if txOpts.TransactionOptions.IsolationLevel == spannerpb.TransactionOptions_ISOLATION_LEVEL_UNSPECIFIED {
		// This should never really return an error, but we check just to be absolutely sure.
		level, err := toProtoIsolationLevel(c.IsolationLevel())
		if err == nil {
			txOpts.TransactionOptions.IsolationLevel = level
		}
	}
	if txOpts.TransactionOptions.BeginTransactionOption == spanner.DefaultBeginTransaction {
		txOpts.TransactionOptions.BeginTransactionOption = defaultBeginTransactionOption(propertyBeginTransactionOption.GetValueOrDefault(c.state))
	}
	return txOpts
}

func (c *conn) setReadOnlyTransactionOptions(options *ReadOnlyTransactionOptions) {
	if options == nil {
		return
	}
	if options.BeginTransactionOption != spanner.DefaultBeginTransaction {
		_ = propertyBeginTransactionOption.SetLocalValue(c.state, options.BeginTransactionOption)
	}
	if options.TimestampBound.String() != "(strong)" {
		_ = propertyReadOnlyStaleness.SetLocalValue(c.state, options.TimestampBound)
	}
}

func (c *conn) setBatchReadOnlyTransactionOptions(options *BatchReadOnlyTransactionOptions) {
	if options == nil {
		return
	}
	if options.TimestampBound.String() != "(strong)" {
		_ = propertyReadOnlyStaleness.SetLocalValue(c.state, options.TimestampBound)
	}
}

// BeginReadOnlyTransaction is not part of the public API of the database/sql driver.
// It is exported for internal reasons, and may receive breaking changes without prior notice.
//
// BeginReadOnlyTransaction starts a new read-only transaction on this connection.
func (c *conn) BeginReadOnlyTransaction(ctx context.Context, options *ReadOnlyTransactionOptions, close func()) (driver.Tx, error) {
	implicit := options != nil && options.implicit
	tx, err := c.beginTx(ctx, driver.TxOptions{ReadOnly: true}, close, implicit)
	if err != nil {
		return nil, checkAndEnrichError(c.isPostgreSQL(), err)
	}
	c.setReadOnlyTransactionOptions(options)
	return tx, nil
}

// BeginReadWriteTransaction is not part of the public API of the database/sql driver.
// It is exported for internal reasons, and may receive breaking changes without prior notice.
//
// BeginReadWriteTransaction starts a new read/write transaction on this connection.
func (c *conn) BeginReadWriteTransaction(ctx context.Context, options *ReadWriteTransactionOptions, close func()) (driver.Tx, error) {
	implicit := options != nil && options.implicit
	tx, err := c.beginTx(ctx, driver.TxOptions{}, close, implicit)
	if err != nil {
		return nil, checkAndEnrichError(c.isPostgreSQL(), err)
	}
	c.setReadWriteTransactionOptions(options)
	return tx, nil
}

func (c *conn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *conn) BeginTx(ctx context.Context, driverOpts driver.TxOptions) (driver.Tx, error) {
	tx, err := c.beginTx(ctx, driverOpts, nil, false)
	return tx, checkAndEnrichError(c.isPostgreSQL(), err)
}

func (c *conn) beginTx(ctx context.Context, driverOpts driver.TxOptions, closeFunc func(), implicitBegin bool) (driver.Tx, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.resetForRetry {
		c.resetForRetry = false
		if c.tx == nil {
			return nil, spanner.ToSpannerError(noTransaction())
		}
		return c.tx, nil
	}
	if c.inTransaction() {
		if c.tx.implicit && !implicitBegin {
			// Switch the current transaction block from implicit to explicit.
			c.tx.implicit = false
			return c.tx, nil
		}
		return nil, spanner.ToSpannerError(status.Errorf(codes.FailedPrecondition, "already in a transaction"))
	}
	if c.inBatch() {
		return nil, status.Error(codes.FailedPrecondition, "This connection has an active batch. Run or abort the batch before starting a new transaction.")
	}

	isolationLevelFromTxOpts := spannerpb.TransactionOptions_ISOLATION_LEVEL_UNSPECIFIED
	// Determine whether internal retries have been disabled using a special
	// value for the transaction isolation level.
	disableRetryAborts := false
	batchReadOnly := false
	sil := driverOpts.Isolation >> 8
	driverOpts.Isolation = driverOpts.Isolation - sil<<8
	if driverOpts.Isolation != driver.IsolationLevel(sql.LevelDefault) {
		level, err := toProtoIsolationLevel(sql.IsolationLevel(driverOpts.Isolation))
		if err != nil {
			return nil, err
		}
		isolationLevelFromTxOpts = level
	}
	if sil > 0 {
		switch spannerIsolationLevel(sil) {
		case levelDisableRetryAborts:
			disableRetryAborts = true
		case levelBatchReadOnly:
			batchReadOnly = true
		default:
			// ignore
		}
	}
	if batchReadOnly && !driverOpts.ReadOnly {
		return nil, status.Error(codes.InvalidArgument, "levelBatchReadOnly can only be used for read-only transactions")
	}
	if closeFunc == nil {
		closeFunc = func() {}
	}
	if err := c.state.Begin(); err != nil {
		return nil, err
	}
	c.clearCommitResponse()

	if isolationLevelFromTxOpts != spannerpb.TransactionOptions_ISOLATION_LEVEL_UNSPECIFIED {
		_ = propertyIsolationLevel.SetLocalValue(c.state, sql.IsolationLevel(driverOpts.Isolation))
	}
	// TODO: Figure out how to distinguish between 'use the default' and 'use read/write'.
	if driverOpts.ReadOnly {
		_ = propertyTransactionReadOnly.SetLocalValue(c.state, true)
	}
	if batchReadOnly {
		_ = propertyTransactionBatchReadOnly.SetLocalValue(c.state, true)
	}
	if disableRetryAborts {
		_ = propertyRetryAbortsInternally.SetLocalValue(c.state, false)
	}
	if carrier, ok := ctx.Value(txOptionsContextKey{}).(*txOptionsCarrier); ok && carrier != nil {
		if carrier.readWriteOptions != nil {
			c.setReadWriteTransactionOptions(carrier.readWriteOptions)
		}
		if carrier.readOnlyOptions != nil {
			c.setReadOnlyTransactionOptions(carrier.readOnlyOptions)
		}
		if carrier.batchReadOnlyOptions != nil {
			c.setBatchReadOnlyTransactionOptions(carrier.batchReadOnlyOptions)
		}
		carrier.applied = true
	}

	c.tx = &delegatingTransaction{
		conn: c,
		ctx:  ctx,
		close: func(result txResult) {
			closeFunc()
			if result == txResultCommit {
				_ = c.state.Commit()
			} else {
				_ = c.state.Rollback()
			}
			c.tx = nil
		},
		implicit: implicitBegin,
	}
	return c.tx, nil
}

// addTransactionTimeout creates a new derived context with the current transaction_timeout.
func (c *conn) addTransactionTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	timeout := propertyTransactionTimeout.GetValueOrDefault(c.state)
	if timeout == time.Duration(0) {
		return ctx, func() {}
	}
	// Note that this will set the actual deadline to the earliest of the existing deadline on ctx and the calculated
	// deadline based on the timeout.
	return context.WithTimeout(ctx, timeout)
}

func (c *conn) activateTransaction() (contextTransaction, error) {
	closeFunc := c.tx.close
	if propertyTransactionReadOnly.GetValueOrDefault(c.state) {
		var logger *slog.Logger
		var ro *spanner.ReadOnlyTransaction
		var bo *spanner.BatchReadOnlyTransaction
		if propertyTransactionBatchReadOnly.GetValueOrDefault(c.state) {
			logger = c.logger.With("tx", "batchro")
			var err error
			// BatchReadOnly transactions (currently) do not support inline-begin.
			// This means that the transaction options must be supplied here, and not through a callback.
			bo, err = c.client.BatchReadOnlyTransaction(c.tx.ctx, propertyReadOnlyStaleness.GetValueOrDefault(c.state))
			if err != nil {
				return nil, err
			}
			ro = &bo.ReadOnlyTransaction
		} else {
			logger = c.logger.With("tx", "ro")
			beginTxOpt := defaultBeginTransactionOption(propertyBeginTransactionOption.GetValueOrDefault(c.state))
			ro = c.client.ReadOnlyTransaction().WithBeginTransactionOption(beginTxOpt)
		}
		return &readOnlyTransaction{
			roTx:   ro,
			boTx:   bo,
			logger: logger,
			close:  closeFunc,
			state:  c.state,
		}, nil
	}

	opts := spanner.TransactionOptions{}
	opts.BeginTransactionOption = defaultBeginTransactionOption(propertyBeginTransactionOption.GetValueOrDefault(c.state))

	// Add the current value of transaction_timeout to the context that is registered
	// on the transaction.
	ctx, cancel := c.addTransactionTimeout(c.tx.ctx)
	var cachedOpts spanner.TransactionOptions
	var computeOptsOnce sync.Once
	// Unlike transaction-mode properties (such as transaction_read_only), read-write transaction
	// options (such as transaction_tag, isolation_level, and commit_priority) keep
	// StatementScopeAllowed so ExecOptions passed on the first statement of a transaction—or saved
	// when starting a DML batch—are picked up here when the transaction is lazily started.
	txOptsCallback := func() spanner.TransactionOptions {
		computeOptsOnce.Do(func() {
			defer func() {
				// Reset the transaction_tag after starting the transaction.
				_ = propertyTransactionTag.ResetValue(c.state, connectionstate.ContextUser)
			}()
			execOptions, err := c.options( /*reset=*/ true)
			if err != nil {
				execOptions = &ExecOptions{}
			}
			cachedOpts = c.effectiveTransactionOptions(spannerpb.TransactionOptions_ISOLATION_LEVEL_UNSPECIFIED, execOptions)
		})
		return cachedOpts
	}
	tx, err := spanner.NewReadWriteStmtBasedTransactionWithCallbackForOptions(ctx, c.client, opts, txOptsCallback)
	if err != nil {
		cancel()
		return nil, err
	}
	logger := c.logger.With("tx", "rw")
	return &readWriteTransaction{
		ctx:               ctx,
		conn:              c,
		logger:            logger,
		rwTx:              tx,
		txOptions:         opts,
		txOptionsCallback: txOptsCallback,
		close: func(result txResult, commitResponse *spanner.CommitResponse, commitErr error) {
			c.prevTx = c.tx
			if commitErr == nil {
				c.setCommitResponse(commitResponse)
				closeFunc(result)
			} else {
				closeFunc(txResultRollback)
			}
			cancel()
		},
		retryAborts: sync.OnceValue(func() bool {
			return propertyRetryAbortsInternally.GetValueOrDefault(c.state)
		}),
	}, nil
}

func (c *conn) effectiveTransactionOptions(isolationLevelFromTxOpts spannerpb.TransactionOptions_IsolationLevel, execOptions *ExecOptions) spanner.TransactionOptions {
	readWriteTransactionOptions := c.getTransactionOptions(execOptions)
	res := readWriteTransactionOptions.TransactionOptions
	if isolationLevelFromTxOpts != spannerpb.TransactionOptions_ISOLATION_LEVEL_UNSPECIFIED {
		res.IsolationLevel = isolationLevelFromTxOpts
	}
	return res
}

func defaultBeginTransactionOption(opt spanner.BeginTransactionOption) spanner.BeginTransactionOption {
	if opt == spanner.DefaultBeginTransaction {
		return spanner.InlinedBeginTransaction
	}
	return opt
}

func (c *conn) inTransaction() bool {
	return c.tx != nil
}

func (c *conn) inReadWriteTransaction() bool {
	if c.tx != nil {
		_, ok := c.tx.contextTransaction.(*readWriteTransaction)
		return ok
	}
	return false
}

func (c *conn) inImplicitTransaction() bool {
	return c.tx != nil && c.tx.implicit
}

// Commit is not part of the public API of the database/sql driver.
// It is exported for internal reasons, and may receive breaking changes without prior notice.
//
// Commit commits the current transaction on this connection.
func (c *conn) Commit(ctx context.Context) (*spanner.CommitResponse, error) {
	if !c.inTransaction() {
		return nil, checkAndEnrichError(c.isPostgreSQL(), status.Errorf(codes.FailedPrecondition, "this connection does not have a transaction"))
	}
	// TODO: Pass in context to the tx.Commit() function.
	if err := checkAndEnrichError(c.isPostgreSQL(), c.tx.Commit()); err != nil {
		return nil, err
	}

	// This will return either the commit response or nil, depending on whether the transaction was a
	// read/write transaction or a read-only transaction.
	return propertyCommitResponse.GetValueOrDefault(c.state), nil
}

// Rollback is not part of the public API of the database/sql driver.
// It is exported for internal reasons, and may receive breaking changes without prior notice.
//
// Rollback rollbacks the current transaction on this connection.
func (c *conn) Rollback(ctx context.Context) error {
	if !c.inTransaction() {
		return checkAndEnrichError(c.isPostgreSQL(), status.Errorf(codes.FailedPrecondition, "this connection does not have a transaction"))
	}
	// TODO: Pass in context to the tx.Rollback() function.
	return checkAndEnrichError(c.isPostgreSQL(), c.tx.Rollback())
}

func queryInSingleUse(ctx context.Context, c *spanner.Client, statement spanner.Statement, statementInfo *parser.StatementInfo, tb spanner.TimestampBound, options *ExecOptions) *spanner.RowIterator {
	if options.TimestampBound != nil {
		tb = *options.TimestampBound
	}
	return c.Single().WithTimestampBound(tb).QueryWithOptions(ctx, statement, options.QueryOptions)
}

func (c *conn) executeAutoPartitionedQuery(ctx context.Context, cancel context.CancelFunc, query string, statementInfo *parser.StatementInfo, execOptions *ExecOptions, args []driver.NamedValue) (returnedRows driver.Rows, returnedErr error) {
	// The cancel() function is called by the returned Rows object when it is closed.
	// However, if an error is returned instead of a Rows instance, we need to cancel
	// the context when we return from this function.
	defer func() {
		if returnedErr != nil {
			cancel()
		}
	}()
	tx, err := c.BeginTx(ctx, driver.TxOptions{ReadOnly: true, Isolation: withBatchReadOnly(driver.IsolationLevel(sql.LevelDefault))})
	if err != nil {
		return nil, err
	}
	r, err := c.queryContext(ctx, query, statementInfo, execOptions, args)
	if err != nil {
		_ = tx.Rollback()
		return nil, err
	}
	if rows, ok := r.(*rows); ok {
		rows.close = func() error {
			defer cancel()
			return tx.Commit()
		}
	}
	return r, nil
}

func queryInNewRWTransaction(ctx context.Context, c *spanner.Client, statement spanner.Statement, statementInfo *parser.StatementInfo, options *ExecOptions) (rowIterator, *spanner.CommitResponse, error) {
	var result *wrappedRowIterator
	queryOptions := options.QueryOptions
	queryOptions.LastStatement = true
	queryOptions.DirectedReadOptions = nil
	fn := func(ctx context.Context, tx *spanner.ReadWriteTransaction) error {
		if result != nil {
			// in case of a retry
			result.Stop()
		}
		it := tx.QueryWithOptions(ctx, statement, queryOptions)
		row, err := it.Next()
		if err == iterator.Done {
			result = &wrappedRowIterator{
				RowIterator: it,
				stmtType:    statementInfo.StatementType,
				noRows:      true,
			}
		} else if err != nil {
			it.Stop()
			return err
		} else {
			result = &wrappedRowIterator{
				RowIterator: it,
				stmtType:    statementInfo.StatementType,
				firstRow:    row,
			}
		}
		return nil
	}
	resp, err := c.ReadWriteTransactionWithOptions(ctx, fn, options.TransactionOptions)
	if err != nil {
		if result != nil {
			result.Stop()
		}
		return nil, nil, err
	}
	return result, &resp, nil
}

var errInvalidDmlForExecContext = spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "Exec and ExecContext can only be used with INSERT statements with a THEN RETURN clause that return exactly one row with one column of type INT64. Use Query or QueryContext for DML statements other than INSERT and/or with THEN RETURN clauses that return other/more data."))

func execInNewRWTransaction(ctx context.Context, c *spanner.Client, statement spanner.Statement, statementInfo *parser.StatementInfo, options *ExecOptions) (*result, *spanner.CommitResponse, error) {
	var res *result
	queryOptions := options.QueryOptions
	queryOptions.LastStatement = true
	queryOptions.DirectedReadOptions = nil
	fn := func(ctx context.Context, tx *spanner.ReadWriteTransaction) error {
		var err error
		res, err = execTransactionalDML(ctx, tx, statement, statementInfo, queryOptions)
		if err != nil {
			return err
		}
		return nil
	}
	resp, err := c.ReadWriteTransactionWithOptions(ctx, fn, options.TransactionOptions)
	if err != nil {
		return &result{}, nil, err
	}
	return res, &resp, nil
}

func execTransactionalDML(ctx context.Context, tx spannerTransaction, statement spanner.Statement, statementInfo *parser.StatementInfo, options spanner.QueryOptions) (*result, error) {
	var rowsAffected int64
	var lastInsertId int64
	var hasLastInsertId bool
	it := tx.QueryWithOptions(ctx, statement, options)
	defer it.Stop()
	row, err := it.Next()
	if err != nil && err != iterator.Done {
		return nil, err
	}
	if len(it.Metadata.RowType.Fields) != 0 && !(len(it.Metadata.RowType.Fields) == 1 &&
		it.Metadata.RowType.Fields[0].Type.Code == spannerpb.TypeCode_INT64 &&
		statementInfo.DmlType == parser.DmlTypeInsert) {
		return nil, errInvalidDmlForExecContext
	}
	if err != iterator.Done {
		if err := row.Column(0, &lastInsertId); err != nil {
			return nil, err
		}
		// Verify that the result set only contains one row.
		_, err = it.Next()
		if err == iterator.Done {
			hasLastInsertId = true
		} else {
			// Statement returned more than one row.
			return nil, errInvalidDmlForExecContext
		}
	}
	rowsAffected = it.RowCount
	return &result{rowsAffected: rowsAffected, lastInsertId: lastInsertId, hasLastInsertId: hasLastInsertId}, nil
}

func execAsPartitionedDML(ctx context.Context, c *spanner.Client, statement spanner.Statement, options *ExecOptions) (int64, error) {
	queryOptions := options.QueryOptions
	queryOptions.DirectedReadOptions = nil
	queryOptions.ExcludeTxnFromChangeStreams = options.TransactionOptions.ExcludeTxnFromChangeStreams
	return c.PartitionedUpdateWithOptions(ctx, statement, queryOptions)
}
