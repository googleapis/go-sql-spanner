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
	"math"

	"cloud.google.com/go/spanner"
	"cloud.google.com/go/spanner/apiv1/spannerpb"
	"github.com/googleapis/go-sql-spanner/connectionstate"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// applyExecOptionsToState copies PropertyValues and explicitly populated fields from opts into
// the statement-scoped layer of c.state, with typed fields taking precedence over PropertyValues.
// Callers must invoke it on a clean statement-scoped frame; if any option fails validation, all
// entries in the active statement-scoped frame are cleared before returning the error.
func (c *conn) applyExecOptionsToState(opts *ExecOptions) (returnedErr error) {
	if opts == nil {
		return nil
	}
	if _, err := c.applyStatementScopedValues(opts); err != nil {
		return err
	}
	defer func() {
		if returnedErr != nil {
			c.state.ClearStatementScopedValues()
		}
	}()

	if opts.DecodeOption != DecodeOptionNormal {
		if err := propertyDecodeOption.SetStatementScopedValue(c.state, opts.DecodeOption); err != nil {
			return err
		}
	}
	if opts.DecodeToNativeArrays {
		if err := propertyDecodeToNativeArrays.SetStatementScopedValue(c.state, true); err != nil {
			return err
		}
	}
	if opts.ReturnResultSetMetadata {
		if err := propertyReturnResultSetMetadata.SetStatementScopedValue(c.state, true); err != nil {
			return err
		}
	}
	if opts.ReturnResultSetStats {
		if err := propertyReturnResultSetStats.SetStatementScopedValue(c.state, true); err != nil {
			return err
		}
	}
	if opts.DirectExecuteQuery {
		if err := propertyDirectExecuteQuery.SetStatementScopedValue(c.state, true); err != nil {
			return err
		}
	}
	if opts.DirectExecuteContext != nil {
		if err := propertyDirectExecuteContext.SetStatementScopedValue(c.state, opts.DirectExecuteContext); err != nil {
			return err
		}
	}
	if opts.AutocommitDMLMode != Unspecified {
		if err := propertyAutocommitDmlMode.SetStatementScopedValue(c.state, opts.AutocommitDMLMode); err != nil {
			return err
		}
	}
	if opts.TimestampBound != nil {
		if err := propertyReadOnlyStaleness.SetStatementScopedValue(c.state, *opts.TimestampBound); err != nil {
			return err
		}
	}
	if opts.QueryMetadata != nil {
		if err := propertyQueryMetadata.SetStatementScopedValue(c.state, opts.QueryMetadata); err != nil {
			return err
		}
	}
	if err := c.applyPartitionedQueryOptionsToState(opts.PartitionedQueryOptions); err != nil {
		return err
	}
	if err := c.applyQueryOptionsToState(opts.QueryOptions); err != nil {
		return err
	}
	return c.applyTransactionOptionsToState(opts.TransactionOptions, opts.QueryOptions.ExcludeTxnFromChangeStreams)
}

func (c *conn) applyPartitionedQueryOptionsToState(opts PartitionedQueryOptions) error {
	if opts.AutoPartitionQuery {
		if err := propertyAutoPartitionMode.SetStatementScopedValue(c.state, true); err != nil {
			return err
		}
	}
	if opts.PartitionQuery {
		if err := propertyPartitionQuery.SetStatementScopedValue(c.state, true); err != nil {
			return err
		}
	}
	if opts.MaxParallelism > 0 {
		if err := propertyMaxPartitionedParallelism.SetStatementScopedValue(c.state, opts.MaxParallelism); err != nil {
			return err
		}
	}
	if opts.PartitionOptions.MaxPartitions > 0 {
		if opts.PartitionOptions.MaxPartitions > int64(math.MaxInt) {
			return spanner.ToSpannerError(status.Errorf(codes.InvalidArgument, "max_partitions exceeds maximum supported value: %d", opts.PartitionOptions.MaxPartitions))
		}
		if err := propertyMaxPartitions.SetStatementScopedValue(c.state, int(opts.PartitionOptions.MaxPartitions)); err != nil {
			return err
		}
	}
	if opts.PartitionOptions.PartitionBytes > 0 {
		if err := propertyPartitionBytes.SetStatementScopedValue(c.state, opts.PartitionOptions.PartitionBytes); err != nil {
			return err
		}
	}
	if opts.ExecutePartition.PartitionedQuery != nil || opts.ExecutePartition.Index != 0 {
		executePartition := propertyExecutePartition.GetValueOrDefault(c.state)
		if opts.ExecutePartition.PartitionedQuery != nil {
			executePartition.PartitionedQuery = opts.ExecutePartition.PartitionedQuery
		}
		if opts.ExecutePartition.Index != 0 {
			executePartition.Index = opts.ExecutePartition.Index
		}
		if err := propertyExecutePartition.SetStatementScopedValue(c.state, executePartition); err != nil {
			return err
		}
	}
	return nil
}

func (c *conn) applyQueryOptionsToState(opts spanner.QueryOptions) error {
	if opts.Mode != nil {
		if err := propertyQueryMode.SetStatementScopedValue(c.state, *opts.Mode); err != nil {
			return err
		}
	}
	if opts.RequestTag != "" {
		if err := propertyStatementTag.SetStatementScopedValue(c.state, opts.RequestTag); err != nil {
			return err
		}
	}
	if opts.Priority != spannerpb.RequestOptions_PRIORITY_UNSPECIFIED {
		if err := propertyRpcPriority.SetStatementScopedValue(c.state, opts.Priority); err != nil {
			return err
		}
	}
	if opts.DataBoostEnabled {
		if err := propertyExecDataBoostEnabled.SetStatementScopedValue(c.state, true); err != nil {
			return err
		}
	}
	if opts.LastStatement {
		if err := propertyLastStatement.SetStatementScopedValue(c.state, true); err != nil {
			return err
		}
	}
	if err := mergeStatementScopedProto(c.state, propertyDirectedRead, opts.DirectedReadOptions); err != nil {
		return err
	}
	return mergeStatementScopedProto(c.state, propertyExecQueryOptions, opts.Options)
}

func (c *conn) applyTransactionOptionsToState(opts spanner.TransactionOptions, excludeFromQueryOptions bool) error {
	if excludeFromQueryOptions || opts.ExcludeTxnFromChangeStreams {
		if err := propertyExcludeTxnFromChangeStreams.SetStatementScopedValue(c.state, true); err != nil {
			return err
		}
	}
	if opts.TransactionTag != "" {
		if err := propertyTransactionTag.SetStatementScopedValue(c.state, opts.TransactionTag); err != nil {
			return err
		}
	}
	if opts.ReadLockMode != spannerpb.TransactionOptions_ReadWrite_READ_LOCK_MODE_UNSPECIFIED {
		if err := propertyReadLockMode.SetStatementScopedValue(c.state, opts.ReadLockMode); err != nil {
			return err
		}
	}
	if opts.IsolationLevel != spannerpb.TransactionOptions_ISOLATION_LEVEL_UNSPECIFIED {
		level, err := toSqlIsolationLevel(opts.IsolationLevel)
		if err != nil {
			return err
		}
		if err := propertyIsolationLevel.SetStatementScopedValue(c.state, level); err != nil {
			return err
		}
	}
	if opts.CommitPriority != spannerpb.RequestOptions_PRIORITY_UNSPECIFIED {
		if err := propertyCommitPriority.SetStatementScopedValue(c.state, opts.CommitPriority); err != nil {
			return err
		}
	}
	if opts.BeginTransactionOption != spanner.DefaultBeginTransaction {
		if err := propertyBeginTransactionOption.SetStatementScopedValue(c.state, opts.BeginTransactionOption); err != nil {
			return err
		}
	}
	if opts.CommitOptions.ReturnCommitStats {
		if err := propertyReturnCommitStats.SetStatementScopedValue(c.state, true); err != nil {
			return err
		}
	}
	if opts.CommitOptions.MaxCommitDelay != nil {
		if err := propertyMaxCommitDelay.SetStatementScopedValue(c.state, *opts.CommitOptions.MaxCommitDelay); err != nil {
			return err
		}
	}
	return nil
}

func mergeStatementScopedProto[T any, M interface {
	*T
	proto.Message
}](state *connectionstate.ConnectionState, property *connectionstate.TypedConnectionProperty[M], override M) error {
	if override == nil {
		return nil
	}
	var merged M
	if existing := property.GetValueOrDefault(state); existing != nil {
		merged = proto.CloneOf(existing)
		proto.Merge(merged, override)
	} else {
		merged = proto.CloneOf(override)
	}
	return property.SetStatementScopedValue(state, merged)
}

func (c *conn) buildQueryOptions() spanner.QueryOptions {
	var directedRead *spannerpb.DirectedReadOptions
	if existingDirectedRead := propertyDirectedRead.GetValueOrDefault(c.state); existingDirectedRead != nil {
		directedRead = proto.CloneOf(existingDirectedRead)
	}
	// ExcludeTxnFromChangeStreams is intentionally omitted from QueryOptions because
	// cloud.google.com/go/spanner rejects it on ReadWriteTransaction.UpdateWithOptions and
	// BatchUpdateWithOptions. It is populated on TransactionOptions by buildTransactionOptions()
	// and forwarded onto QueryOptions only inside execAsPartitionedDML.
	queryOptions := spanner.QueryOptions{
		RequestTag:          propertyStatementTag.GetValueOrDefault(c.state),
		Priority:            propertyRpcPriority.GetValueOrDefault(c.state),
		DirectedReadOptions: directedRead,
		// Only populate DataBoostEnabled from the typed ExecOptions.QueryOptions field so
		// session or PropertyValues data_boost_enabled applies solely to partitioned queries
		// (Spanner rejects DataBoostEnabled on requests without a partition token).
		DataBoostEnabled: propertyExecDataBoostEnabled.GetValueOrDefault(c.state),
		LastStatement:    propertyLastStatement.GetValueOrDefault(c.state),
	}
	if c.state.HasStatementScopedValue(propertyQueryMode) {
		mode := propertyQueryMode.GetValueOrDefault(c.state)
		queryOptions.Mode = &mode
	}
	if execQueryOpts := propertyExecQueryOptions.GetValueOrDefault(c.state); execQueryOpts != nil {
		queryOptions.Options = proto.CloneOf(execQueryOpts)
	}
	return queryOptions
}

func (c *conn) buildTransactionOptions() spanner.TransactionOptions {
	return spanner.TransactionOptions{
		ExcludeTxnFromChangeStreams: propertyExcludeTxnFromChangeStreams.GetValueOrDefault(c.state),
		TransactionTag:              propertyTransactionTag.GetValueOrDefault(c.state),
		IsolationLevel:              toProtoIsolationLevelOrDefault(propertyIsolationLevel.GetValueOrDefault(c.state)),
		ReadLockMode:                propertyReadLockMode.GetValueOrDefault(c.state),
		CommitPriority:              propertyCommitPriority.GetValueOrDefault(c.state),
		BeginTransactionOption:      defaultBeginTransactionOption(propertyBeginTransactionOption.GetValueOrDefault(c.state)),
		CommitOptions: spanner.CommitOptions{
			MaxCommitDelay:    c.maxCommitDelayPointer(),
			ReturnCommitStats: propertyReturnCommitStats.GetValueOrDefault(c.state),
		},
	}
}
