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
	"crypto/sha256"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/spanner"
	sppb "cloud.google.com/go/spanner/apiv1/spannerpb"
	"github.com/googleapis/gax-go/v2"
	"github.com/googleapis/go-sql-spanner/connectionstate"
	"github.com/googleapis/go-sql-spanner/parser"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

// spannerTransaction is the generic interface for both spanner.ReadWriteTransaction
// and spanner.ReadWriteStmtBasedTransaction.
type spannerTransaction interface {
	QueryWithOptions(ctx context.Context, statement spanner.Statement, opts spanner.QueryOptions) *spanner.RowIterator
}

// contextTransaction is the combination of both read/write and read-only
// transactions.
type contextTransaction interface {
	deadline() (time.Time, bool)
	Commit() error
	Rollback() error
	resetForRetry(ctx context.Context) error
	Query(ctx context.Context, stmt spanner.Statement, stmtType parser.StatementType, execOptions *ExecOptions) (rowIterator, error)
	partitionQuery(ctx context.Context, stmt spanner.Statement, execOptions *ExecOptions) (driver.Rows, error)
	ExecContext(ctx context.Context, stmt spanner.Statement, statementInfo *parser.StatementInfo, options spanner.QueryOptions) (*result, error)

	StartBatchDML(options *ExecOptions, automatic bool) (driver.Result, error)
	RunBatch(ctx context.Context) (driver.Result, error)
	RunDmlBatch(ctx context.Context) (SpannerResult, error)
	AbortBatch() (driver.Result, error)
	IsInBatch() bool

	BufferWrite(ms []*spanner.Mutation) error
	ReadOnlyTransactionTimestamp() (time.Time, error)
}

type savepointAction int

const (
	savepointActionCreate savepointAction = iota
	savepointActionRollback
	savepointActionRelease
)

func (a savepointAction) String() string {
	switch a {
	case savepointActionCreate:
		return "create"
	case savepointActionRollback:
		return "rollback to"
	case savepointActionRelease:
		return "release"
	default:
		return "use"
	}
}

type savepointTransaction interface {
	canUseSavepoints(action savepointAction) error
	savepointCheckpoint() (int, int, error)
	rollbackToSavepointCheckpoint(ctx context.Context, statementCount, mutationCount int) error
}

type rowIterator interface {
	Next() (*spanner.Row, error)
	Stop()
	Metadata() (*sppb.ResultSetMetadata, error)
	ResultSetStats() *sppb.ResultSetStats
}

var _ rowIterator = &readOnlyRowIterator{}

type readOnlyRowIterator struct {
	*spanner.RowIterator
	stmtType parser.StatementType
}

func (ri *readOnlyRowIterator) Next() (*spanner.Row, error) {
	return ri.RowIterator.Next()
}

func (ri *readOnlyRowIterator) Stop() {
	ri.RowIterator.Stop()
}

func (ri *readOnlyRowIterator) Metadata() (*sppb.ResultSetMetadata, error) {
	return ri.RowIterator.Metadata, nil
}

func (ri *readOnlyRowIterator) ResultSetStats() *sppb.ResultSetStats {
	return createResultSetStats(ri.RowIterator, ri.stmtType)
}

func createResultSetStats(it *spanner.RowIterator, stmtType parser.StatementType) *sppb.ResultSetStats {
	// TODO: The Spanner client library should offer an option to get the full
	//       ResultSetStats proto object.
	stats := &sppb.ResultSetStats{
		QueryPlan: it.QueryPlan,
	}
	// Get QueryStats from the RowIterator.
	if len(it.QueryStats) > 0 {
		if s, err := structpb.NewStruct(it.QueryStats); err != nil {
			slog.Warn("failed to convert QueryStats to structpb.Struct", "err", err)
		} else {
			stats.QueryStats = s
		}
	}
	if stmtType == parser.StatementTypeDml {
		stats.RowCount = &sppb.ResultSetStats_RowCountExact{RowCountExact: it.RowCount}
	}
	return stats
}

type txResult int

const (
	txResultCommit txResult = iota
	txResultRollback
)

type savepoint struct {
	name           string
	statementCount int
	mutationCount  int
}

var _ contextTransaction = &delegatingTransaction{}

// delegatingTransaction wraps a read/write or read-only transaction and delegates
// all calls to the underlying transaction. The underlying transaction is automatically
// created when the first query or DML statement is executed. The type of transaction is
// determined at the moment that the underlying transaction is created. This allows an
// application to execute statements like `set transaction read only` at the start of a
// transaction to set the type of transaction.
type delegatingTransaction struct {
	conn               *conn
	ctx                context.Context
	close              func(result txResult)
	implicit           bool
	contextTransaction contextTransaction
	savepoints         []savepoint
	closed             bool
}

func (d *delegatingTransaction) deadline() (time.Time, bool) {
	if d.contextTransaction != nil {
		return d.contextTransaction.deadline()
	}
	return d.ctx.Deadline()
}

func (d *delegatingTransaction) ensureActivated() error {
	if d.closed {
		return status.Error(codes.FailedPrecondition, "transaction is closed")
	}
	if d.contextTransaction != nil {
		return nil
	}
	if d.conn == nil || d.conn.tx != d {
		return status.Error(codes.FailedPrecondition, "transaction is closed")
	}
	tx, err := d.conn.activateTransaction()
	if err != nil {
		return err
	}
	d.contextTransaction = tx
	return nil
}

func (d *delegatingTransaction) isPG() bool {
	return d.conn != nil && d.conn.isPostgreSQL()
}

func (d *delegatingTransaction) rollbackBackendTransaction() {
	if d.contextTransaction != nil {
		switch tx := d.contextTransaction.(type) {
		case *readWriteTransaction:
			tx.rollbackBackendTransaction()
		case *readOnlyTransaction:
			if tx.boTx != nil {
				tx.boTx.Close()
				tx.boTx = nil
				tx.roTx = nil
			} else if tx.roTx != nil {
				tx.roTx.Close()
				tx.roTx = nil
			}
		}
	}
}

func (d *delegatingTransaction) Commit() error {
	if d == nil {
		return noTransaction()
	}
	d.closed = true
	if d.conn != nil && d.conn.state.TransactionState() == connectionstate.TransactionStateFailed &&
		d.conn.state.InErrorTxBehavior() == connectionstate.InErrorTxBehaviorEnforceInErrorState {
		_ = d.conn.state.Rollback()
		if rwTx, ok := d.contextTransaction.(*readWriteTransaction); ok && rwTx != nil {
			rwTx.state = readWriteTxStateClosed
			rwTx.close(txResultRollback, nil, nil)
		} else {
			d.close(txResultRollback)
		}
		return nil
	}
	if d.contextTransaction == nil {
		d.close(txResultCommit)
		return nil
	}
	return checkAndEnrichError(d.isPG(), d.contextTransaction.Commit())
}

func (d *delegatingTransaction) Rollback() error {
	if d == nil {
		return noTransaction()
	}
	d.closed = true
	if d.conn != nil && d.conn.state.TransactionState() == connectionstate.TransactionStateFailed &&
		d.conn.state.InErrorTxBehavior() == connectionstate.InErrorTxBehaviorEnforceInErrorState {
		_ = d.conn.state.Rollback()
		if rwTx, ok := d.contextTransaction.(*readWriteTransaction); ok && rwTx != nil {
			rwTx.state = readWriteTxStateClosed
			rwTx.close(txResultRollback, nil, nil)
		} else {
			d.close(txResultRollback)
		}
		return nil
	}
	if d.contextTransaction == nil {
		d.close(txResultRollback)
		return nil
	}
	return checkAndEnrichError(d.isPG(), d.contextTransaction.Rollback())
}

func (d *delegatingTransaction) ReadOnlyTransactionTimestamp() (time.Time, error) {
	if err := d.ensureActivated(); err != nil {
		return time.Time{}, err
	}
	return d.contextTransaction.ReadOnlyTransactionTimestamp()
}

func (d *delegatingTransaction) resetForRetry(ctx context.Context) error {
	d.closed = false
	if d.contextTransaction == nil {
		return status.Error(codes.FailedPrecondition, "a transaction can only be reset after it has been activated")
	}
	return d.contextTransaction.resetForRetry(ctx)
}

func (d *delegatingTransaction) Query(ctx context.Context, stmt spanner.Statement, stmtType parser.StatementType, execOptions *ExecOptions) (rowIterator, error) {
	if err := d.ensureActivated(); err != nil {
		return nil, err
	}
	return d.contextTransaction.Query(ctx, stmt, stmtType, execOptions)
}

func (d *delegatingTransaction) partitionQuery(ctx context.Context, stmt spanner.Statement, execOptions *ExecOptions) (driver.Rows, error) {
	if err := d.ensureActivated(); err != nil {
		return nil, err
	}
	return d.contextTransaction.partitionQuery(ctx, stmt, execOptions)
}

func (d *delegatingTransaction) ExecContext(ctx context.Context, stmt spanner.Statement, statementInfo *parser.StatementInfo, options spanner.QueryOptions) (*result, error) {
	if err := d.ensureActivated(); err != nil {
		return nil, err
	}
	return d.contextTransaction.ExecContext(ctx, stmt, statementInfo, options)
}

func (d *delegatingTransaction) StartBatchDML(options *ExecOptions, automatic bool) (driver.Result, error) {
	if err := d.ensureActivated(); err != nil {
		return nil, err
	}
	return d.contextTransaction.StartBatchDML(options, automatic)
}

func (d *delegatingTransaction) RunBatch(ctx context.Context) (driver.Result, error) {
	if err := d.ensureActivated(); err != nil {
		return nil, err
	}
	return d.contextTransaction.RunBatch(ctx)
}

func (d *delegatingTransaction) RunDmlBatch(ctx context.Context) (SpannerResult, error) {
	if err := d.ensureActivated(); err != nil {
		return nil, err
	}
	return d.contextTransaction.RunDmlBatch(ctx)
}

func (d *delegatingTransaction) AbortBatch() (driver.Result, error) {
	if err := d.ensureActivated(); err != nil {
		return nil, err
	}
	return d.contextTransaction.AbortBatch()
}

func (d *delegatingTransaction) IsInBatch() bool {
	return d.contextTransaction != nil && d.contextTransaction.IsInBatch()
}

func (d *delegatingTransaction) BufferWrite(ms []*spanner.Mutation) error {
	if err := d.ensureActivated(); err != nil {
		return err
	}
	return d.contextTransaction.BufferWrite(ms)
}

func (d *delegatingTransaction) nameMatches(s1, s2 string) bool {
	if d.isPG() {
		return s1 == s2
	}
	return strings.EqualFold(s1, s2)
}

func (d *delegatingTransaction) findSavepoint(name string) (int, error) {
	for i := len(d.savepoints) - 1; i >= 0; i-- {
		if d.nameMatches(d.savepoints[i].name, name) {
			return i, nil
		}
	}
	return -1, spannerErrorfWithSQLState(codes.FailedPrecondition, "3B001", "savepoint %q does not exist", name)
}

func (d *delegatingTransaction) validateSavepointName(name string) error {
	if strings.TrimSpace(name) == "" {
		return checkAndEnrichError(d.isPG(), status.Error(codes.InvalidArgument, "savepoint name cannot be empty"))
	}
	return nil
}

func (d *delegatingTransaction) savepointTransaction() (savepointTransaction, error) {
	if err := d.ensureActivated(); err != nil {
		return nil, err
	}
	if st, ok := d.contextTransaction.(savepointTransaction); ok {
		return st, nil
	}
	return nil, spanner.ToSpannerError(status.Errorf(codes.FailedPrecondition, "transaction type does not support savepoints"))
}

func (d *delegatingTransaction) Savepoint(name string) error {
	if d.implicit {
		return checkAndEnrichError(d.isPG(), spannerErrorfWithSQLState(codes.FailedPrecondition, "25P01", "SAVEPOINT can only be used in a transaction"))
	}
	if err := d.validateSavepointName(name); err != nil {
		return err
	}
	st, err := d.savepointTransaction()
	if err != nil {
		return checkAndEnrichError(d.isPG(), err)
	}
	if err := st.canUseSavepoints(savepointActionCreate); err != nil {
		return checkAndEnrichError(d.isPG(), err)
	}
	if !d.isPG() {
		// GoogleSQL does not support duplicate savepoint names.
		// PostgreSQL does allow it and treats them like a stack.
		if _, err := d.findSavepoint(name); err == nil {
			return status.Errorf(codes.InvalidArgument, "savepoint with name %q already exists", name)
		}
	}
	statementCount, mutationCount, err := st.savepointCheckpoint()
	if err != nil {
		return checkAndEnrichError(d.isPG(), err)
	}
	d.savepoints = append(d.savepoints, savepoint{
		name:           name,
		statementCount: statementCount,
		mutationCount:  mutationCount,
	})
	return nil
}

func (d *delegatingTransaction) RollbackToSavepoint(ctx context.Context, name string) error {
	if d.implicit {
		return checkAndEnrichError(d.isPG(), spannerErrorfWithSQLState(codes.FailedPrecondition, "25P01", "ROLLBACK TO SAVEPOINT can only be used in a transaction"))
	}
	if err := d.validateSavepointName(name); err != nil {
		return err
	}
	st, err := d.savepointTransaction()
	if err != nil {
		return checkAndEnrichError(d.isPG(), err)
	}
	if err := st.canUseSavepoints(savepointActionRollback); err != nil {
		return checkAndEnrichError(d.isPG(), err)
	}
	targetIndex, err := d.findSavepoint(name)
	if err != nil {
		return checkAndEnrichError(d.isPG(), err)
	}
	targetSavepoint := d.savepoints[targetIndex]
	// In SQL semantics, rolling back to a savepoint invalidates all savepoints established after it.
	for i := targetIndex + 1; i < len(d.savepoints); i++ {
		d.savepoints[i] = savepoint{}
	}
	d.savepoints = d.savepoints[:targetIndex+1]
	if err := st.rollbackToSavepointCheckpoint(ctx, targetSavepoint.statementCount, targetSavepoint.mutationCount); err != nil {
		if d.conn != nil && d.conn.state != nil {
			d.conn.state.SetTransactionFailed()
		}
		return checkAndEnrichError(d.isPG(), err)
	}
	if d.conn != nil && d.conn.state != nil {
		d.conn.state.SetTransactionActive()
	}
	return nil
}

func (d *delegatingTransaction) ReleaseSavepoint(name string) error {
	if d.implicit {
		return checkAndEnrichError(d.isPG(), spannerErrorfWithSQLState(codes.FailedPrecondition, "25P01", "RELEASE SAVEPOINT can only be used in a transaction"))
	}
	if err := d.validateSavepointName(name); err != nil {
		return err
	}
	st, err := d.savepointTransaction()
	if err != nil {
		return checkAndEnrichError(d.isPG(), err)
	}
	if err := st.canUseSavepoints(savepointActionRelease); err != nil {
		return checkAndEnrichError(d.isPG(), err)
	}
	targetIndex, err := d.findSavepoint(name)
	if err != nil {
		return checkAndEnrichError(d.isPG(), err)
	}
	for i := targetIndex; i < len(d.savepoints); i++ {
		d.savepoints[i] = savepoint{}
	}
	d.savepoints = d.savepoints[:targetIndex]
	return nil
}

var _ contextTransaction = &readOnlyTransaction{}
var _ savepointTransaction = &readOnlyTransaction{}

type readOnlyTransaction struct {
	roTx   *spanner.ReadOnlyTransaction
	boTx   *spanner.BatchReadOnlyTransaction
	logger *slog.Logger
	close  func(result txResult)
	closed bool

	timestampBoundMu  sync.Mutex
	timestampBoundSet bool
	state             *connectionstate.ConnectionState
}

func (tx *readOnlyTransaction) deadline() (time.Time, bool) {
	return time.Time{}, false
}

func (tx *readOnlyTransaction) Commit() error {
	tx.logger.Debug("committing transaction")
	if tx.closed {
		return spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "transaction is closed"))
	}
	tx.closed = true
	// Read-only transactions don't really commit, but closing the transaction
	// will return the session to the pool.
	if tx.boTx != nil {
		tx.boTx.Close()
	} else if tx.roTx != nil {
		tx.roTx.Close()
	}
	tx.close(txResultCommit)
	return nil
}

func (tx *readOnlyTransaction) Rollback() error {
	tx.logger.Debug("rolling back transaction")
	if tx.closed {
		return spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "transaction is closed"))
	}
	tx.closed = true
	// Read-only transactions don't really roll back, but closing the transaction
	// will return the session to the pool.
	if tx.boTx != nil {
		tx.boTx.Close()
	} else if tx.roTx != nil {
		tx.roTx.Close()
	}
	tx.close(txResultRollback)
	return nil
}

func (tx *readOnlyTransaction) resetForRetry(ctx context.Context) error {
	// no-op
	return nil
}

func (tx *readOnlyTransaction) Query(ctx context.Context, stmt spanner.Statement, stmtType parser.StatementType, execOptions *ExecOptions) (rowIterator, error) {
	tx.logger.DebugContext(ctx, "Query", "stmt", stmt.SQL)
	if tx.roTx == nil && tx.boTx == nil {
		return nil, spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "underlying read-only transaction is closed or aborted"))
	}
	if execOptions.PartitionedQueryOptions.AutoPartitionQuery || propertyAutoPartitionMode.GetValueOrDefault(tx.state) {
		if tx.boTx == nil {
			return nil, spanner.ToSpannerError(status.Errorf(codes.FailedPrecondition, "AutoPartitionQuery is only supported for batch read-only transactions"))
		}
		pq, err := tx.createPartitionedQuery(ctx, stmt, execOptions)
		if err != nil {
			return nil, err
		}
		maxParallelism := execOptions.PartitionedQueryOptions.MaxParallelism
		if maxParallelism == 0 {
			maxParallelism = propertyMaxPartitionedParallelism.GetValueOrDefault(tx.state)
		}
		mi := createMergedIterator(tx.logger, pq, maxParallelism)
		if err := mi.run(ctx); err != nil {
			mi.Stop()
			return nil, err
		}
		return mi, nil
	}
	if tx.roTx == nil {
		return nil, spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "underlying read-only transaction is closed or aborted"))
	}
	tx.timestampBoundMu.Lock()
	if !tx.timestampBoundSet {
		tx.roTx.WithTimestampBound(propertyReadOnlyStaleness.GetValueOrDefault(tx.state))
		tx.timestampBoundSet = true
	}
	tx.timestampBoundMu.Unlock()
	return &readOnlyRowIterator{tx.roTx.QueryWithOptions(ctx, stmt, execOptions.QueryOptions), stmtType}, nil
}

func (tx *readOnlyTransaction) partitionQuery(ctx context.Context, stmt spanner.Statement, execOptions *ExecOptions) (driver.Rows, error) {
	pq, err := tx.createPartitionedQuery(ctx, stmt, execOptions)
	if err != nil {
		return nil, err
	}
	return &partitionedQueryRows{partitionedQuery: pq}, nil
}

func (tx *readOnlyTransaction) createPartitionedQuery(ctx context.Context, stmt spanner.Statement, execOptions *ExecOptions) (*PartitionedQuery, error) {
	if tx.boTx == nil {
		return nil, spanner.ToSpannerError(status.Errorf(codes.FailedPrecondition, "partitionQuery is only supported for batch read-only transactions"))
	}
	partitionOptions := execOptions.PartitionedQueryOptions.PartitionOptions
	if partitionOptions.MaxPartitions == 0 && partitionOptions.PartitionBytes == 0 {
		partitionOptions.MaxPartitions = int64(propertyMaxPartitions.GetValueOrDefault(tx.state))
	}
	execOptions.QueryOptions.DataBoostEnabled = execOptions.QueryOptions.DataBoostEnabled || propertyDataBoostEnabled.GetValueOrDefault(tx.state)
	partitions, err := tx.boTx.PartitionQueryWithOptions(ctx, stmt, partitionOptions, execOptions.QueryOptions)
	if err != nil {
		return nil, err
	}
	return &PartitionedQuery{
		stmt:        stmt,
		execOptions: execOptions,
		tx:          tx.boTx,
		Partitions:  partitions,
	}, nil
}

func (tx *readOnlyTransaction) ExecContext(_ context.Context, _ spanner.Statement, _ *parser.StatementInfo, _ spanner.QueryOptions) (*result, error) {
	return nil, spanner.ToSpannerError(status.Errorf(codes.FailedPrecondition, "read-only transactions cannot write"))
}

func (tx *readOnlyTransaction) StartBatchDML(_ *ExecOptions, _ bool) (driver.Result, error) {
	return nil, spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "read-only transactions cannot write"))
}

func (tx *readOnlyTransaction) RunBatch(_ context.Context) (driver.Result, error) {
	return nil, spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "read-only transactions cannot write"))
}

func (tx *readOnlyTransaction) RunDmlBatch(_ context.Context) (SpannerResult, error) {
	return nil, spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "read-only transactions cannot write"))
}

func (tx *readOnlyTransaction) AbortBatch() (driver.Result, error) {
	return driver.ResultNoRows, nil
}

func (tx *readOnlyTransaction) IsInBatch() bool {
	return false
}

func (tx *readOnlyTransaction) BufferWrite([]*spanner.Mutation) error {
	return spanner.ToSpannerError(status.Errorf(codes.FailedPrecondition, "read-only transactions cannot write"))
}

func (tx *readOnlyTransaction) ReadOnlyTransactionTimestamp() (time.Time, error) {
	if tx.roTx != nil {
		return tx.roTx.Timestamp()
	}
	return time.Time{}, spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "underlying read-only transaction is not initialized"))
}

func (tx *readOnlyTransaction) canUseSavepoints(_ savepointAction) error {
	if tx.closed || (tx.roTx == nil && tx.boTx == nil) {
		return spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "underlying read-only transaction is closed or aborted"))
	}
	return nil
}

func (tx *readOnlyTransaction) savepointCheckpoint() (int, int, error) {
	return 0, 0, tx.canUseSavepoints(savepointActionCreate)
}

func (tx *readOnlyTransaction) rollbackToSavepointCheckpoint(_ context.Context, _, _ int) error {
	return tx.canUseSavepoints(savepointActionRollback)
}

// ErrAbortedDueToConcurrentModification is returned by a read/write transaction
// that was aborted by Cloud Spanner, and where the internal retry attempt
// failed because it detected that the results during the retry were different
// from the initial attempt.
//
// Use the RunTransaction function to execute a read/write transaction in a
// retry loop. This function will never return ErrAbortedDueToConcurrentModification.
var ErrAbortedDueToConcurrentModification = status.Error(codes.Aborted, "Transaction was aborted due to a concurrent modification")

// readWriteTxState represents the lifecycle state of a readWriteTransaction.
type readWriteTxState int

const (
	// readWriteTxStateActive indicates a normal active read/write transaction.
	readWriteTxStateActive readWriteTxState = iota
	// readWriteTxStateNeedsReplay indicates the transaction was rolled back to a
	// savepoint and must recreate the underlying Spanner transaction and replay
	// recorded statements before executing any subsequent statement, commit, or batch.
	readWriteTxStateNeedsReplay
	// readWriteTxStateReplayFailed indicates that deferred replay failed (e.g. concurrent
	// modification). Statements and mutations cannot be executed, and the transaction can
	// only be rolled back, or recovered by rolling back to an active savepoint.
	readWriteTxStateReplayFailed
	// readWriteTxStateClosed indicates the transaction has been committed or rolled back.
	readWriteTxStateClosed
)

var _ contextTransaction = &readWriteTransaction{}
var _ savepointTransaction = &readWriteTransaction{}

// readWriteTransaction is the internal structure for go/sql read/write
// transactions. These transactions can automatically be retried if the
// underlying Spanner transaction is aborted. This is done by keeping track
// of all statements that are executed on the transaction. If the transaction
// is aborted, the transaction will be replayed using a new read/write
// transaction on Spanner, and the results of the two will be compared with each
// other. If they are equal, the underlying Spanner read/write transaction is
// replaced with the one that was used for the replay, and the user transaction
// can continue as if nothing happened.
type readWriteTransaction struct {
	ctx    context.Context
	conn   *conn
	logger *slog.Logger
	// rwTx is the underlying Spanner read/write transaction. This transaction
	// will be replaced with a new one if the initial transaction is aborted.
	rwTx *spanner.ReadWriteStmtBasedTransaction
	// state is the current lifecycle state of this read/write transaction.
	state readWriteTxState
	// batch is any DML batch that is active for this transaction.
	batch *batch
	close func(result txResult, commitResponse *spanner.CommitResponse, commitErr error)
	// retryAborts indicates whether this transaction will automatically retry
	// the transaction if it is aborted by Spanner. The default is true.
	retryAborts func() bool

	// replayErr records the fatal error that occurred during savepoint rollback replay
	// when state is readWriteTxStateReplayFailed.
	replayErr error

	// statements contains the list of statements that has been executed on this
	// transaction so far. These statements will be replayed on a new read write
	// transaction if the initial attempt is aborted.
	statements []retriableStatement

	// mutations contains the buffered mutations of this transaction. These are
	// added to the next transaction if the transaction executes an internal retry.
	mutations []*spanner.Mutation

	txOptions         spanner.TransactionOptions
	txOptionsCallback func() spanner.TransactionOptions
	sleep             func(context.Context, time.Duration) error
}

// retriableStatement is the interface that is used to keep track of statements
// that have been executed on a read/write transaction. These statements must
// implement a retry method that will be executed during a transaction retry.
type retriableStatement interface {
	// retry retries the statement on a new Spanner transaction. The method must
	// return nil if it receives the same result as during the initial attempt,
	// and otherwise return the error ErrAbortedDueToConcurrentModification.
	//
	// Note: This method does not return any error that is returned by Spanner
	// when the statement is executed. Instead, if the statement returns an
	// error, the returned error should be compared with the result during the
	// initial attempt. If the two errors are equal, the retry of the statement
	// should be considered successful and the method should return nil.
	retry(ctx context.Context, tx *spanner.ReadWriteStmtBasedTransaction) error
}

// retriableUpdate implements retriableStatement for update statements.
type retriableUpdate struct {
	// stmt is the statement that was executed on Spanner.
	stmt     spanner.Statement
	stmtInfo *parser.StatementInfo
	options  spanner.QueryOptions
	// res is the record count and other results that were returned by Spanner.
	res result
	// err is the error that was returned by Spanner.
	err error
}

func (ru *retriableUpdate) String() string {
	return ru.stmt.SQL
}

func retryAbortOrContextError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if spanner.ErrCode(err) == codes.Aborted {
		return err
	}
	if isContextCancelledOrTimedOut(ctx, err) {
		return retryContextError(ctx, nil, err)
	}
	return nil
}

// retry retries an update statement on Spanner. It returns nil if the result
// of the statement during the retry is equal to the result during the initial
// attempt.
func (ru *retriableUpdate) retry(ctx context.Context, tx *spanner.ReadWriteStmtBasedTransaction) error {
	res, err := execTransactionalDML(ctx, tx, ru.stmt, ru.stmtInfo, ru.options)
	if retryErr := retryAbortOrContextError(ctx, err); retryErr != nil {
		return retryErr
	}
	if err != nil && errorsEqualForRetry(err, ru.err) {
		return nil
	}
	if res != nil && res.rowsAffected == ru.res.rowsAffected && res.hasLastInsertId == ru.res.hasLastInsertId && res.lastInsertId == ru.res.lastInsertId {
		return nil
	}
	return ErrAbortedDueToConcurrentModification
}

// retriableBatchUpdate implements retriableStatement for Batch DML.
type retriableBatchUpdate struct {
	// statements are the statement that were executed on Spanner.
	statements []spanner.Statement
	options    spanner.QueryOptions
	// c is the record counts that were returned by Spanner.
	c []int64
	// err is the error that was returned by Spanner.
	err error
}

func (ru *retriableBatchUpdate) String() string {

	return fmt.Sprintf("[%s]", ru.statements)
}

// retry retries an BatchDML statement on Spanner. It returns nil if the result
// of the statement during the retry is equal to the result during the initial
// attempt.
func (ru *retriableBatchUpdate) retry(ctx context.Context, tx *spanner.ReadWriteStmtBasedTransaction) error {
	c, err := tx.BatchUpdateWithOptions(ctx, ru.statements, ru.options)
	if retryErr := retryAbortOrContextError(ctx, err); retryErr != nil {
		return retryErr
	}
	if !errorsEqualForRetry(err, ru.err) {
		return ErrAbortedDueToConcurrentModification
	}
	if len(c) != len(ru.c) {
		return ErrAbortedDueToConcurrentModification
	}
	for i := range ru.c {
		if c[i] != ru.c[i] {
			return ErrAbortedDueToConcurrentModification
		}
	}
	return nil
}

func (tx *readWriteTransaction) deadline() (time.Time, bool) {
	return tx.ctx.Deadline()
}

// runWithRetry executes a statement on a go/sql read/write transaction and
// automatically retries the entire transaction if the statement returns an
// Aborted error. The method will return ErrAbortedDueToConcurrentModification
// if the transaction is aborted and the retry fails because the retry attempt
// returned different results than the initial attempt.
func (tx *readWriteTransaction) runWithRetry(ctx context.Context, f func(ctx context.Context) error) (err error) {
	for {
		err = f(ctx)
		if err == nil {
			return nil
		}
		err = tx.retryUntilSuccess(ctx, err)
		if err != nil {
			return err
		}
	}
}

// retryUntilSuccess retries the transaction if the given error is codes.Aborted
// and internal retries are enabled, looping with backoff until the
// transaction replay succeeds or encounters a non-aborted or concurrent modification error.
func (tx *readWriteTransaction) retryUntilSuccess(ctx context.Context, initialErr error) error {
	err := initialErr
	for {
		if errors.Is(err, ErrAbortedDueToConcurrentModification) {
			tx.logger.Log(ctx, LevelNotice, "transaction retry failed due to a concurrent modification")
			return err
		}
		if !tx.canRetryAborts() || spanner.ErrCode(err) != codes.Aborted {
			return err
		}
		for _, checkCtx := range [2]context.Context{tx.ctx, ctx} {
			if isContextExpiredOrCancelled(checkCtx) {
				tx.rollbackBackendTransaction()
				return retryContextError(checkCtx, nil, nil)
			}
		}
		retryCtx, cleanup := combineContexts(ctx, tx.ctx)
		delay, ok := spanner.ExtractRetryDelay(err)
		if !ok {
			delay = tx.randomRetryDelay()
		}
		sleep := tx.sleep
		if sleep == nil {
			sleep = gax.Sleep
		}
		if sleepErr := sleep(retryCtx, delay); sleepErr != nil {
			sleepErr = retryContextError(tx.ctx, retryCtx, sleepErr)
			cleanup()
			tx.rollbackBackendTransaction()
			return sleepErr
		}
		err = tx.retry(retryCtx)
		cleanup()
		if err == nil {
			return nil
		}
	}
}

func (tx *readWriteTransaction) randomRetryDelay() time.Duration {
	return time.Millisecond*time.Duration(rand.Int31n(30)) + time.Millisecond
}

// retry retries the entire read/write transaction on a new Spanner transaction.
// It will return ErrAbortedDueToConcurrentModification if the retry fails.
func (tx *readWriteTransaction) retry(ctx context.Context) (err error) {
	tx.logger.Log(ctx, LevelNotice, "starting transaction retry")
	if tx.rwTx == nil {
		return spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "underlying read-write transaction is closed or aborted"))
	}
	tx.rwTx, err = tx.rwTx.ResetForRetry(ctx)
	if err != nil {
		tx.logger.Log(ctx, LevelNotice, "failed to reset transaction")
		if isContextCancelledOrTimedOut(ctx, err) {
			return retryContextError(ctx, nil, err)
		}
		return err
	}
	err = tx.replayStatementsAndMutations(ctx)
	if err != nil && (errors.Is(err, ErrAbortedDueToConcurrentModification) || spanner.ErrCode(err) != codes.Aborted) {
		// Rollback the newly created backend transaction if replay fails with a non-Aborted error
		// (e.g., context timeout/cancellation or concurrent modification).
		tx.rollbackBackendTransaction()
		return err
	}
	if err == nil {
		tx.logger.Log(ctx, LevelNotice, "finished transaction retry")
	}
	return err
}

func (tx *readWriteTransaction) replayStatementsAndMutations(ctx context.Context) error {
	if err := tx.rwTx.BufferWrite(tx.mutations); err != nil {
		return err
	}
	for _, stmt := range tx.statements {
		tx.logger.Log(ctx, slog.LevelDebug, "retrying statement", "stmt", stmt)
		if err := stmt.retry(ctx, tx.rwTx); err != nil {
			tx.logger.Log(ctx, slog.LevelDebug, "retrying statement failed", "stmt", stmt)
			return err
		}
	}
	return nil
}

// Commit implements driver.Tx#Commit().
// It will commit the underlying Spanner transaction. If the transaction is
// aborted by Spanner, the entire transaction will automatically be retried,
// unless internal retries have been disabled.
func (tx *readWriteTransaction) Commit() (err error) {
	tx.logger.Debug("committing transaction")
	if tx.state == readWriteTxStateClosed {
		return spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "underlying read-write transaction is closed or aborted"))
	}
	if err := tx.ensureReplayed(tx.ctx); err != nil {
		_ = tx.rollback()
		return err
	}
	if tx.state == readWriteTxStateClosed || tx.rwTx == nil {
		_ = tx.rollback()
		return spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "underlying read-write transaction is closed or aborted"))
	}
	if err := tx.maybeRunAutoDmlBatch(tx.ctx); err != nil {
		_ = tx.rollback()
		return err
	}
	tx.state = readWriteTxStateClosed
	var commitResponse spanner.CommitResponse
	if tx.rwTx != nil {
		if !tx.retryAborts() {
			ts, err := tx.rwTx.CommitWithReturnResp(tx.ctx)
			tx.close(txResultCommit, &ts, err)
			return err
		}

		err = tx.runWithRetry(tx.ctx, func(ctx context.Context) (err error) {
			commitResponse, err = tx.rwTx.CommitWithReturnResp(ctx)
			return err
		})
		if err != nil {
			tx.rollbackBackendTransaction()
		}
	}
	tx.close(txResultCommit, &commitResponse, err)
	return err
}

// Rollback implements driver.Tx#Rollback(). The underlying Spanner transaction
// will be rolled back and the session will be returned to the session pool.
func (tx *readWriteTransaction) Rollback() error {
	tx.logger.Debug("rolling back transaction")
	if tx.batch != nil && tx.batch.automatic {
		_, _ = tx.AbortBatch()
	}
	return tx.rollback()
}

func (tx *readWriteTransaction) rollbackBackendTransaction() {
	if tx.rwTx != nil {
		// Always use context.Background() for rollback invocations to allow them
		// to be executed, even if the transaction has timed out or been cancelled.
		tx.rwTx.Rollback(context.Background())
		tx.rwTx = nil
	}
}

func (tx *readWriteTransaction) rollback() error {
	tx.state = readWriteTxStateClosed
	tx.rollbackBackendTransaction()
	if tx.close != nil {
		tx.close(txResultRollback, nil, nil)
	}
	return nil
}

func (tx *readWriteTransaction) resetForRetry(ctx context.Context) error {
	if tx.state == readWriteTxStateReplayFailed {
		return tx.savepointReplayError()
	}
	if tx.state == readWriteTxStateClosed {
		return spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "underlying read-write transaction is closed or aborted"))
	}
	if tx.state == readWriteTxStateNeedsReplay {
		return nil
	}
	if tx.rwTx == nil {
		return spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "underlying read-write transaction is closed or aborted"))
	}
	t, err := tx.rwTx.ResetForRetry(ctx)
	if err != nil {
		return err
	}
	tx.rwTx = t
	return nil
}

// Query executes a query using the read/write transaction and returns a
// rowIterator that will automatically retry the read/write transaction if the
// transaction is aborted during the query or while iterating the returned rows.
func (tx *readWriteTransaction) Query(ctx context.Context, stmt spanner.Statement, stmtType parser.StatementType, execOptions *ExecOptions) (rowIterator, error) {
	tx.logger.Debug("Query", "stmt", stmt.SQL)
	if err := tx.ensureReplayed(ctx); err != nil {
		return nil, err
	}
	if tx.state == readWriteTxStateClosed || tx.rwTx == nil {
		return nil, spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "underlying read-write transaction is closed or aborted"))
	}
	execOptions.QueryOptions.DirectedReadOptions = nil
	if err := tx.maybeRunAutoDmlBatch(ctx); err != nil {
		return nil, err
	}
	// If internal retries have been disabled, we don't need to keep track of a
	// running checksum for all results that we have seen.
	if !tx.retryAborts() {
		return &readOnlyRowIterator{tx.rwTx.QueryWithOptions(ctx, stmt, execOptions.QueryOptions), stmtType}, nil
	}

	// If retries are enabled, we need to use a row iterator that will keep
	// track of a running checksum of all the results that we see.
	it := &checksumRowIterator{
		RowIterator: tx.rwTx.QueryWithOptions(ctx, stmt, execOptions.QueryOptions),
		ctx:         ctx,
		tx:          tx,
		stmt:        stmt,
		stmtType:    stmtType,
		options:     execOptions.QueryOptions,
		hash:        sha256.New(),
	}
	tx.statements = append(tx.statements, it)
	return it, nil
}

func (tx *readWriteTransaction) partitionQuery(ctx context.Context, stmt spanner.Statement, execOptions *ExecOptions) (driver.Rows, error) {
	return nil, spanner.ToSpannerError(status.Errorf(codes.FailedPrecondition, "read/write transactions cannot partition queries"))
}

func (tx *readWriteTransaction) ExecContext(ctx context.Context, stmt spanner.Statement, statementInfo *parser.StatementInfo, options spanner.QueryOptions) (res *result, err error) {
	tx.logger.Debug("ExecContext", "stmt", stmt.SQL)
	if tx.state == readWriteTxStateClosed {
		return nil, spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "underlying read-write transaction is closed or aborted"))
	}
	if tx.state == readWriteTxStateReplayFailed {
		return nil, tx.savepointReplayError()
	}
	options.DirectedReadOptions = nil
	if tx.batch != nil {
		tx.logger.Debug("adding statement to batch")
		tx.batch.statements = append(tx.batch.statements, stmt)
		updateCount := int64(0)
		if tx.batch.automatic {
			updateCount = tx.conn.AutoBatchDmlUpdateCount()
		}
		tx.batch.returnValues = append(tx.batch.returnValues, updateCount)
		return &result{rowsAffected: updateCount}, nil
	}

	if err := tx.ensureReplayed(ctx); err != nil {
		return nil, err
	}
	if tx.state == readWriteTxStateClosed || tx.rwTx == nil {
		return nil, spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "underlying read-write transaction is closed or aborted"))
	}

	if !tx.retryAborts() {
		return execTransactionalDML(ctx, tx.rwTx, stmt, statementInfo, options)
	}

	err = tx.runWithRetry(ctx, func(ctx context.Context) error {
		res, err = execTransactionalDML(ctx, tx.rwTx, stmt, statementInfo, options)
		return err
	})
	retryableStmt := &retriableUpdate{
		stmt:     stmt,
		stmtInfo: statementInfo,
		options:  options,
		err:      err,
	}
	if res != nil {
		retryableStmt.res = *res
	}
	tx.statements = append(tx.statements, retryableStmt)
	return res, err
}

func (tx *readWriteTransaction) StartBatchDML(options *ExecOptions, automatic bool) (driver.Result, error) {
	if tx.state == readWriteTxStateClosed {
		return nil, spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "underlying read-write transaction is closed or aborted"))
	}
	if tx.state == readWriteTxStateReplayFailed {
		return nil, tx.savepointReplayError()
	}
	if tx.batch != nil {
		return nil, spanner.ToSpannerError(status.Errorf(codes.FailedPrecondition, "This transaction already has an active batch."))
	}
	tx.logger.Debug("starting dml batch in transaction", "automatic", automatic)
	var batchOptions ExecOptions
	if options != nil {
		batchOptions = *options
	}
	batchOptions.QueryOptions.DirectedReadOptions = nil
	tx.batch = &batch{tp: parser.BatchTypeDml, options: &batchOptions, automatic: automatic}
	return driver.ResultNoRows, nil
}

func (tx *readWriteTransaction) RunBatch(ctx context.Context) (driver.Result, error) {
	if err := tx.ensureReplayed(ctx); err != nil {
		return nil, err
	}
	if tx.batch == nil {
		return nil, spanner.ToSpannerError(status.Errorf(codes.FailedPrecondition, "This transaction does not have an active batch"))
	}
	switch tx.batch.tp {
	case parser.BatchTypeDml:
		return tx.runDmlBatch(ctx)
	case parser.BatchTypeDdl:
		fallthrough
	default:
		return nil, spanner.ToSpannerError(status.Errorf(codes.InvalidArgument, "Unknown or unsupported batch type: %d", tx.batch.tp))
	}
}

func (tx *readWriteTransaction) RunDmlBatch(ctx context.Context) (SpannerResult, error) {
	if err := tx.ensureReplayed(ctx); err != nil {
		return nil, err
	}
	if tx.batch == nil {
		return nil, spanner.ToSpannerError(status.Errorf(codes.FailedPrecondition, "this transaction does not have an active batch"))
	}
	if tx.batch.tp != parser.BatchTypeDml {
		return nil, spanner.ToSpannerError(status.Errorf(codes.FailedPrecondition, "batch is not a DML batch"))
	}
	return tx.runDmlBatch(ctx)
}

func (tx *readWriteTransaction) AbortBatch() (driver.Result, error) {
	tx.logger.Debug("aborting batch")
	tx.batch = nil
	return driver.ResultNoRows, nil
}

func (tx *readWriteTransaction) IsInBatch() bool {
	return tx.batch != nil
}

func (tx *readWriteTransaction) maybeRunAutoDmlBatch(ctx context.Context) error {
	if tx.batch == nil || !tx.batch.automatic {
		return nil
	}
	tx.logger.DebugContext(ctx, "running auto-dml-batch")
	batch := tx.batch
	res, err := tx.runDmlBatch(ctx)
	if err != nil {
		return fmt.Errorf("running auto-dml-batch failed: %w", err)
	}
	if !tx.conn.AutoBatchDmlUpdateCountVerification() {
		// Skip verification.
		return nil
	}
	if err := verifyAutoDmlBatch(batch, res.batchUpdateCounts); err != nil {
		return fmt.Errorf("verifying auto-dml-batch failed: %w", err)
	}
	return nil
}

func verifyAutoDmlBatch(batch *batch, batchUpdateCounts []int64) error {
	if len(batch.returnValues) != len(batchUpdateCounts) {
		return spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "batch results length does not match number of update counts"))
	}
	for i := 0; i < len(batch.returnValues); i++ {
		if g, w := batchUpdateCounts[i], batch.returnValues[i]; g != w {
			return spanner.ToSpannerError(status.Errorf(codes.FailedPrecondition, "batch results differ at index %v\n Got: %v\nWant: %v", i, g, w))
		}
	}
	return nil
}

func (tx *readWriteTransaction) runDmlBatch(ctx context.Context) (*result, error) {
	tx.logger.Debug("running dml batch")
	if err := tx.ensureReplayed(ctx); err != nil {
		return nil, err
	}
	if tx.state == readWriteTxStateClosed || tx.rwTx == nil {
		return nil, spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "underlying read-write transaction is closed or aborted"))
	}
	statements := tx.batch.statements
	options := tx.batch.options
	if options == nil {
		options = &ExecOptions{}
	}
	queryOptions := options.QueryOptions
	queryOptions.DirectedReadOptions = nil
	tx.batch = nil

	retryAborts := tx.canRetryAborts()
	runBatchUpdate := func() ([]int64, error) {
		if !retryAborts {
			return tx.rwTx.BatchUpdateWithOptions(ctx, statements, queryOptions)
		}
		var affected []int64
		var err error
		err = tx.runWithRetry(ctx, func(ctx context.Context) error {
			affected, err = tx.rwTx.BatchUpdateWithOptions(ctx, statements, queryOptions)
			return err
		})
		return affected, err
	}

	var affected []int64
	var err error
	if applyErr := tx.conn.withBatchExecOptions(options, func() error {
		affected, err = runBatchUpdate()
		return nil
	}); applyErr != nil {
		return nil, applyErr
	}

	if retryAborts {
		tx.statements = append(tx.statements, &retriableBatchUpdate{
			statements: statements,
			options:    queryOptions,
			c:          affected,
			err:        err,
		})
	}
	res := &result{rowsAffected: sum(affected), batchUpdateCounts: affected}
	ba := toBatchError(res, err)
	return res, ba
}

func (tx *readWriteTransaction) BufferWrite(ms []*spanner.Mutation) error {
	if err := tx.ensureReplayed(tx.ctx); err != nil {
		return err
	}
	if tx.state == readWriteTxStateClosed || tx.rwTx == nil {
		return spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "underlying read-write transaction is closed or aborted"))
	}
	tx.mutations = append(tx.mutations, ms...)
	return tx.rwTx.BufferWrite(ms)
}

func (tx *readWriteTransaction) ReadOnlyTransactionTimestamp() (time.Time, error) {
	return time.Time{}, spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "cannot retrieve read timestamp on a read-write transaction"))
}

func (tx *readWriteTransaction) canRetryAborts() bool {
	if tx.retryAborts == nil {
		return true
	}
	return tx.retryAborts()
}

func (tx *readWriteTransaction) savepointReplayError() error {
	if tx.replayErr == nil {
		return spannerErrorfWithSQLState(codes.FailedPrecondition, "25P02",
			"transaction is in an error state after a failed rollback to savepoint and cannot be used, other than for rollback or rollback to savepoint")
	}
	return spannerErrorfWithSQLState(codes.FailedPrecondition, "25P02",
		"transaction is in an error state after a failed rollback to savepoint and cannot be used, other than for rollback or rollback to savepoint (cause: %v)", tx.replayErr)
}

func (tx *readWriteTransaction) canUseSavepoints(action savepointAction) error {
	if tx.state == readWriteTxStateClosed {
		return spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "underlying read-write transaction is closed or aborted"))
	}
	if action != savepointActionRollback && tx.state == readWriteTxStateReplayFailed {
		return tx.savepointReplayError()
	}
	allowNilBackend := action == savepointActionRollback || tx.state == readWriteTxStateNeedsReplay
	if tx.rwTx == nil && (!allowNilBackend || tx.conn == nil || tx.conn.client == nil) {
		return spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "underlying read-write transaction is closed or aborted"))
	}
	if tx.IsInBatch() && !tx.batch.automatic {
		return spanner.ToSpannerError(status.Errorf(codes.FailedPrecondition, "cannot %s savepoint while a DML batch is active", action))
	}
	if !tx.canRetryAborts() {
		return spanner.ToSpannerError(status.Errorf(codes.FailedPrecondition, "savepoints are not supported when internal retries are disabled"))
	}
	return nil
}

func (tx *readWriteTransaction) savepointCheckpoint() (int, int, error) {
	if err := tx.canUseSavepoints(savepointActionCreate); err != nil {
		return 0, 0, err
	}
	if err := tx.maybeRunAutoDmlBatch(tx.ctx); err != nil {
		return 0, 0, err
	}
	return len(tx.statements), len(tx.mutations), nil
}

func (tx *readWriteTransaction) rollbackToSavepointCheckpoint(ctx context.Context, statementCount, mutationCount int) error {
	if err := tx.canUseSavepoints(savepointActionRollback); err != nil {
		return err
	}
	if statementCount < 0 || statementCount > len(tx.statements) || mutationCount < 0 || mutationCount > len(tx.mutations) {
		return spanner.ToSpannerError(status.Errorf(codes.FailedPrecondition, "cannot rollback to savepoint: statement count %d or mutation count %d is out of range", statementCount, mutationCount))
	}
	if tx.batch != nil && tx.batch.automatic {
		_, _ = tx.AbortBatch()
	}
	for i := statementCount; i < len(tx.statements); i++ {
		if it, ok := tx.statements[i].(interface{ Stop() }); ok {
			it.Stop()
		}
		tx.statements[i] = nil
	}
	tx.statements = tx.statements[:statementCount]
	for i := mutationCount; i < len(tx.mutations); i++ {
		tx.mutations[i] = nil
	}
	tx.mutations = tx.mutations[:mutationCount]

	tx.rollbackBackendTransaction()

	tx.state = readWriteTxStateNeedsReplay
	tx.replayErr = nil
	return nil
}

type replayContextSource uint8

const (
	replayContextNone replayContextSource = iota
	replayContextTransaction
	replayContextStatement
	replayContextOpenQuery
)

func (s replayContextSource) String() string {
	switch s {
	case replayContextTransaction:
		return "transaction"
	case replayContextStatement:
		return "statement"
	case replayContextOpenQuery:
		return "open query"
	default:
		return "unknown"
	}
}

func (tx *readWriteTransaction) ensureReplayed(ctx context.Context) error {
	if tx.state == readWriteTxStateReplayFailed {
		return tx.savepointReplayError()
	}
	if tx.state != readWriteTxStateNeedsReplay {
		return nil
	}
	if source, ctxErr := tx.findReplayContextError(ctx, nil); ctxErr != nil {
		return tx.wrapReplayContextError(ctx, source, false, 0, ctxErr)
	}
	replayCtx, cleanup := combineContexts(ctx, tx.ctx)
	defer cleanup()

	start := time.Now()
	err := tx.recreateAndReplay(replayCtx)
	if err != nil {
		elapsed := time.Since(start)
		if source, ctxErr := tx.findReplayContextError(ctx, err); ctxErr != nil {
			// A context expired or was cancelled mid-replay. Keep NeedsReplay so a later call with
			// a healthy context (or after closing a cancelled query) can still recover; if the
			// transaction or an open query is still cancelled, the checks above will fail immediately.
			tx.state = readWriteTxStateNeedsReplay
			tx.replayErr = nil
			return tx.wrapReplayContextError(ctx, source, true, elapsed, ctxErr)
		}
		tx.log(ctx, LevelNotice, "savepoint replay failed",
			"statements", len(tx.statements),
			"mutations", len(tx.mutations),
			"elapsed", elapsed,
			"err", err,
		)
		tx.state = readWriteTxStateReplayFailed
		tx.replayErr = err
		return err
	}
	tx.state = readWriteTxStateActive
	tx.replayErr = nil
	return nil
}

// findReplayContextError checks tx.ctx, ctx, and any open query iterator
// contexts. When err is nil it checks for already-expired or cancelled
// contexts before replay starts; when err is non-nil it checks whether err was
// caused by one of those contexts ending.
func (tx *readWriteTransaction) findReplayContextError(ctx context.Context, err error) (replayContextSource, error) {
	check := func(targetCtx context.Context) error {
		if err == nil {
			if isContextExpiredOrCancelled(targetCtx) {
				return retryContextError(targetCtx, nil, nil)
			}
			return nil
		}
		if isContextCancelledOrTimedOut(targetCtx, err) {
			return retryContextError(targetCtx, nil, err)
		}
		return nil
	}
	if ctxErr := check(tx.ctx); ctxErr != nil {
		return replayContextTransaction, ctxErr
	}
	if ctxErr := check(ctx); ctxErr != nil {
		return replayContextStatement, ctxErr
	}
	for _, stmt := range tx.statements {
		if it, ok := stmt.(*checksumRowIterator); ok && !it.stopped {
			if ctxErr := check(it.ctx); ctxErr != nil {
				return replayContextOpenQuery, ctxErr
			}
		}
	}
	return replayContextNone, nil
}

func (tx *readWriteTransaction) wrapReplayContextError(ctx context.Context, source replayContextSource, interrupted bool, elapsed time.Duration, ctxErr error) error {
	stmtCount := len(tx.statements)
	mutCount := len(tx.mutations)
	if interrupted {
		tx.log(ctx, LevelNotice, "savepoint replay interrupted by context cancellation or deadline",
			"source", source.String(),
			"statements", stmtCount,
			"mutations", mutCount,
			"elapsed", elapsed,
			"err", ctxErr,
		)
		return fmt.Errorf("savepoint replay (%d statements, %d mutations) interrupted after %s (%s context ended): %w",
			stmtCount, mutCount, elapsed, source, ctxErr)
	}
	tx.log(ctx, LevelNotice, "skipping savepoint replay because context is already cancelled or expired",
		"source", source.String(),
		"statements", stmtCount,
		"mutations", mutCount,
		"err", ctxErr,
	)
	return fmt.Errorf("savepoint replay (%d statements, %d mutations) skipped (%s context ended): %w",
		stmtCount, mutCount, source, ctxErr)
}

func (tx *readWriteTransaction) log(ctx context.Context, level slog.Level, msg string, args ...any) {
	if tx.logger == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	tx.logger.Log(ctx, level, msg, args...)
}

func isContextExpiredOrCancelled(ctx context.Context) bool {
	return expiredOrCancelledErr(ctx) != nil
}

func expiredOrCancelledErr(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

// combineContexts returns a context based on primaryCtx that also cancels or
// expires when secondaryCtx does.
func combineContexts(primaryCtx, secondaryCtx context.Context) (context.Context, context.CancelFunc) {
	if primaryCtx == nil {
		if secondaryCtx == nil {
			return context.Background(), func() {}
		}
		return secondaryCtx, func() {}
	}
	if secondaryCtx == nil || secondaryCtx == primaryCtx {
		return primaryCtx, func() {}
	}
	deadline, hasSecondaryDeadline := secondaryCtx.Deadline()
	if secondaryCtx.Done() == nil && !hasSecondaryDeadline {
		return primaryCtx, func() {}
	}

	var combined context.Context
	var cancel context.CancelFunc
	if hasSecondaryDeadline {
		// context.WithDeadline keeps primaryCtx's deadline if it is already earlier.
		combined, cancel = context.WithDeadline(primaryCtx, deadline)
	} else {
		combined, cancel = context.WithCancel(primaryCtx)
	}

	// Cancel combined immediately if secondaryCtx is already done.
	if err := secondaryCtx.Err(); err != nil {
		if !errors.Is(err, context.DeadlineExceeded) || combined.Err() == nil {
			cancel()
		}
		return combined, cancel
	}
	if secondaryCtx.Done() == nil {
		return combined, cancel
	}

	// Skip cancel() on DeadlineExceeded only when combined has a deadline timer.
	stop := context.AfterFunc(secondaryCtx, func() {
		if !hasSecondaryDeadline || !errors.Is(secondaryCtx.Err(), context.DeadlineExceeded) {
			cancel()
		}
	})
	return combined, func() {
		stop()
		cancel()
	}
}

func isContextCancelledOrTimedOut(ctx context.Context, err error) bool {
	if !isContextExpiredOrCancelled(ctx) || err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	code := spanner.ErrCode(err)
	return code == codes.Canceled || code == codes.DeadlineExceeded
}

// retryContextError returns an error matching the context failure on ctx (or
// fallbackCtx if ctx is still active), preserving both errors.Is for the Go
// context error and spanner.ErrCode for gRPC and PG SQLSTATE mapping.
func retryContextError(ctx, fallbackCtx context.Context, err error) error {
	ctxErr := expiredOrCancelledErr(ctx)
	if ctxErr == nil {
		ctxErr = expiredOrCancelledErr(fallbackCtx)
	}
	if ctxErr == nil {
		if err != nil {
			return err
		}
		return context.Canceled
	}
	wantCode := codes.Canceled
	if errors.Is(ctxErr, context.DeadlineExceeded) {
		wantCode = codes.DeadlineExceeded
	}
	if err != nil && spanner.ErrCode(err) == wantCode {
		if errors.Is(err, ctxErr) {
			return err
		}
		return errors.Join(err, ctxErr)
	}
	return errors.Join(spanner.ToSpannerError(status.FromContextError(ctxErr).Err()), ctxErr)
}

func (tx *readWriteTransaction) recreateAndReplay(ctx context.Context) (err error) {
	if tx.conn == nil || tx.conn.client == nil {
		return spanner.ToSpannerError(status.Error(codes.FailedPrecondition, "transaction is not connected to Spanner"))
	}
	tx.logger.Log(ctx, LevelNotice, "starting transaction retry for savepoint rollback")
	tx.rwTx, err = spanner.NewReadWriteStmtBasedTransactionWithCallbackForOptions(ctx, tx.conn.client, tx.txOptions, tx.txOptionsCallback)
	if err != nil {
		tx.logger.Log(ctx, LevelNotice, "failed to recreate transaction")
		return err
	}
	defer func() {
		if err != nil {
			tx.rollbackBackendTransaction()
		}
	}()

	err = tx.replayStatementsAndMutations(ctx)
	if err != nil {
		err = tx.retryUntilSuccess(ctx, err)
	}
	if err == nil {
		tx.logger.Log(ctx, LevelNotice, "finished transaction retry for savepoint rollback")
	}
	return err
}

// errorsEqualForRetry returns true if the two errors should be considered equal
// when retrying a transaction. This comparison will return true if:
// - The errors are the same instances
// - Both errors have the same gRPC status code, not being one of the codes OK or Unknown.
func errorsEqualForRetry(err1, err2 error) bool {
	if err1 == err2 {
		return true
	}
	// spanner.ErrCode will return codes.OK for nil errors and codes.Unknown for
	// errors that do not have a gRPC code itself or in one of its wrapped errors.
	code1 := spanner.ErrCode(err1)
	code2 := spanner.ErrCode(err2)
	if code1 == code2 && (code1 != codes.OK && code1 != codes.Unknown) {
		return true
	}
	return false
}
