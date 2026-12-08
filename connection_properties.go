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
	"fmt"
	"strings"
	"time"

	"cloud.google.com/go/spanner"
	"cloud.google.com/go/spanner/admin/database/apiv1/databasepb"
	"cloud.google.com/go/spanner/apiv1/spannerpb"
	"github.com/googleapis/go-sql-spanner/connectionstate"
	"github.com/googleapis/go-sql-spanner/parser"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// PropertyValue is an untyped property value for a connection property.
// These can be set on an ExecOptions instance to set statement-scoped connection property values for a
// single statement execution.
type PropertyValue struct {
	Identifier parser.Identifier
	Value      string
}

// CreatePropertyValue creates an untyped property value for a connection variable.
func CreatePropertyValue(name, value string) PropertyValue {
	return PropertyValue{
		Identifier: parser.Identifier{Parts: []string{name}},
		Value:      value,
	}
}

// connectionProperties contains all supported connection properties for Spanner.
// These properties are added to all connectionstate.ConnectionState instances that are created for Spanner connections.
var connectionProperties = map[string]connectionstate.ConnectionProperty{}

// The following variables define the various connectionstate.ConnectionProperty instances that are supported and used
// by the Spanner database/sql driver. They are defined as global variables, so they can be used directly in the driver
// to get/set the state of exactly that property.

var propertyConnectionStateType = createConnectionProperty(
	"connection_state_type",
	"The type of connection state to use for this connection. Can only be set at start up. "+
		"If no value is set, then the database dialect default will be used, "+
		"which is NON_TRANSACTIONAL for GoogleSQL and TRANSACTIONAL for PostgreSQL.",
	connectionstate.TypeDefault,
	false,
	[]connectionstate.Type{connectionstate.TypeDefault, connectionstate.TypeTransactional, connectionstate.TypeNonTransactional},
	connectionstate.ContextStartup,
	func(value string) (connectionstate.Type, error) {
		return parseConnectionStateType(value)
	},
)
var propertyDialect = createConnectionProperty(
	"dialect",
	"The default dialect to use when creating new databases using this connection. "+
		"You do not need to set this property for any existing database. The driver will "+
		"automatically detect the dialect of the database that you connect to. The value of "+
		"this property is only used when the connection is used to create a new database. "+
		"If the value of this property is unspecified, then the new database will be created "+
		"with the same dialect as the current database.",
	databasepb.DatabaseDialect_DATABASE_DIALECT_UNSPECIFIED,
	false,
	nil,
	connectionstate.ContextUser,
	parseDatabaseDialect,
)
var propertyAutoConfigEmulator = createConnectionProperty(
	"auto_config_emulator",
	"Automatically configure the connection to try to connect to the Cloud Spanner emulator (true/false). "+
		"The instance and database in the connection string will automatically be created if these do not yet exist "+
		"on the emulator. Add dialect=postgresql to the connection string to make sure that the database that is "+
		"created uses the PostgreSQL dialect.",
	false,
	false,
	nil,
	connectionstate.ContextStartup,
	connectionstate.ConvertBool,
)

var propertyIsolationLevel = createConnectionProperty(
	"isolation_level",
	"The transaction isolation level that is used by default for read/write transactions. The default is "+
		"LevelDefault, which means that the connection will use the default isolation level of the database that it is "+
		"connected to.",
	sql.LevelDefault,
	false,
	[]sql.IsolationLevel{sql.LevelSerializable, sql.LevelRepeatableRead, sql.LevelSnapshot, sql.LevelDefault},
	connectionstate.ContextUser,
	func(value string) (sql.IsolationLevel, error) {
		return parseIsolationLevel(value)
	},
)

var propertyReadLockMode = createConnectionProperty(
	"read_lock_mode",
	"This option controls the locking behavior for read operations and queries within a read/write transaction. "+
		"It works in conjunction with the transaction's isolation level.\n\n"+
		"PESSIMISTIC: Read locks are acquired immediately on read. This mode only applies to SERIALIZABLE isolation. "+
		"This mode prevents concurrent modifications by locking data throughout the transaction. This reduces commit-time "+
		"aborts due to conflicts, but can increase how long transactions wait for locks and the overall contention.\n\n"+
		"OPTIMISTIC: Locks for reads within the transaction are not acquired on read. Instead, the locks are acquired on "+
		"commit to validate that read/queried data has not changed since the transaction started. If a conflict is "+
		"detected, the transaction will fail. This mode only applies to SERIALIZABLE isolation. This mode defers locking "+
		"until commit, which can reduce contention and improve throughput. However, be aware that this increases the "+
		"risk of transaction aborts if there's significant write competition on the same data.\n\n"+
		"READ_LOCK_MODE_UNSPECIFIED: This is the default if no mode is set. The locking behavior depends on the isolation level:\n\n"+
		"REPEATABLE_READ: Locking semantics default to OPTIMISTIC. However, validation checks at commit are only "+
		"performed for queries using SELECT FOR UPDATE, statements with {@code LOCK_SCANNED_RANGES} hints, and DML statements.\n\n"+
		"For all other isolation levels: If the read lock mode is not set, it defaults to PESSIMISTIC locking.",
	spannerpb.TransactionOptions_ReadWrite_READ_LOCK_MODE_UNSPECIFIED,
	false,
	nil,
	connectionstate.ContextUser,
	func(value string) (spannerpb.TransactionOptions_ReadWrite_ReadLockMode, error) {
		name := strings.ToUpper(value)
		if _, ok := spannerpb.TransactionOptions_ReadWrite_ReadLockMode_value[name]; ok {
			return spannerpb.TransactionOptions_ReadWrite_ReadLockMode(spannerpb.TransactionOptions_ReadWrite_ReadLockMode_value[name]), nil
		}
		return spannerpb.TransactionOptions_ReadWrite_READ_LOCK_MODE_UNSPECIFIED, status.Errorf(codes.InvalidArgument, "unknown read lock mode: %v", value)
	},
)
var propertyBeginTransactionOption = createConnectionPropertyWithStatementScopePolicy(
	"begin_transaction_option",
	"BeginTransactionOption determines the default for how to begin transactions. "+
		"The driver uses spanner.InlinedBeginTransaction by default for both read-only and read/write transactions.",
	spanner.InlinedBeginTransaction,
	false,
	[]spanner.BeginTransactionOption{spanner.InlinedBeginTransaction, spanner.ExplicitBeginTransaction},
	connectionstate.ContextUser,
	connectionstate.StatementScopeAutocommitOnly,
	func(value string) (spanner.BeginTransactionOption, error) {
		return parseBeginTransactionOption(value)
	},
)
var propertyAutocommitDmlMode = createConnectionProperty(
	"autocommit_dml_mode",
	"Determines the transaction type that is used to execute DML statements when the connection is in auto-commit mode.",
	Transactional,
	false,
	[]AutocommitDMLMode{Transactional, PartitionedNonAtomic},
	connectionstate.ContextUser,
	func(value string) (AutocommitDMLMode, error) {
		return parseAutocommitDmlMode(value)
	},
)
var propertyRetryAbortsInternally = createConnectionPropertyWithStatementScopePolicy(
	"retry_aborts_internally",
	"Should the connection automatically retry Aborted errors (true/false).",
	true,
	false,
	nil,
	connectionstate.ContextUser,
	connectionstate.StatementScopeIgnored,
	connectionstate.ConvertBool,
)
var propertyReadOnlyStaleness = createConnectionPropertyWithStatementScopePolicy(
	"read_only_staleness",
	"The read-only staleness to use for read-only transactions and single-use queries.",
	spanner.TimestampBound{},
	false,
	nil,
	connectionstate.ContextUser,
	connectionstate.StatementScopeAutocommitOnly,
	connectionstate.ConvertReadOnlyStaleness,
)
var propertyDefaultSequenceKind = createConnectionProperty(
	"default_sequence_kind",
	"The default sequence kind to automatically set if a DDL statement fails due to missing sequence kind.",
	"",
	false,
	nil,
	connectionstate.ContextUser,
	connectionstate.ConvertString,
)

var propertyAutoPartitionMode = createConnectionProperty(
	"auto_partition_mode",
	"Execute all queries on this connection as partitioned queries. "+
		"Executing a query that cannot be partitioned will fail. "+
		"Executing a query in a read/write transaction will also fail.",
	false,
	false,
	nil,
	connectionstate.ContextUser,
	connectionstate.ConvertBool,
)
var propertyDataBoostEnabled = createConnectionProperty(
	"data_boost_enabled",
	"Enable data boost for all partitioned queries that are executed by this connection. "+
		"This setting is only used for partitioned queries and is ignored by all other statements. "+
		"Either set `auto_partition_query=true` or execute a query with `RUN PARTITIONED QUERY SELECT ... FROM ...` "+
		"to execute a query as a partitioned query.",
	false,
	false,
	nil,
	connectionstate.ContextUser,
	connectionstate.ConvertBool,
)
var propertyMaxPartitions = createConnectionProperty(
	"max_partitions",
	"The max partitions hint value to use for partitioned queries. "+
		"Set to 0 if you do not want to specify a hint.",
	0,
	false,
	nil,
	connectionstate.ContextUser,
	connectionstate.ConvertInt,
)
var propertyMaxPartitionedParallelism = createConnectionProperty(
	"max_partitioned_parallelism",
	"The maximum number of workers to use to read data from partitioned queries.",
	0,
	false,
	nil,
	connectionstate.ContextUser,
	connectionstate.ConvertInt,
)

var propertyAutoBatchDml = createConnectionPropertyWithStatementScopePolicy(
	"auto_batch_dml",
	"Automatically buffer DML statements that are executed on this connection and execute them as one batch "+
		"when a non-DML statement is executed, or when the current transaction is committed. The update count that is "+
		"returned for DML statements that are buffered is by default 1. This default can be changed by setting the "+
		"connection variable auto_batch_dml_update_count to value other than 1. This setting is only in read/write "+
		"transactions. DML statements in auto-commit mode are executed directly.",
	false,
	false,
	nil,
	connectionstate.ContextUser,
	connectionstate.StatementScopeIgnored,
	connectionstate.ConvertBool,
)
var propertyAutoBatchDmlUpdateCount = createConnectionProperty(
	"auto_batch_dml_update_count",
	"DML statements that are executed when auto_batch_dml is set to true, are not directly sent to Spanner, "+
		"but are buffered in the client until the batch is flushed. This property determines the update count that is "+
		"returned for these DML statements. The default is 1, as that is the update count that is expected by most ORMs "+
		"(e.g. gorm).",
	int64(1),
	false,
	nil,
	connectionstate.ContextUser,
	connectionstate.ConvertInt64,
)
var propertyAutoBatchDmlUpdateCountVerification = createConnectionPropertyWithStatementScopePolicy(
	"auto_batch_dml_update_count_verification",
	"The update count that is returned for DML statements that are buffered during an automatic DML batch is "+
		"by default 1. This value can be changed by setting the connection variable auto_batch_dml_update_count. The "+
		"update counts that are returned by Spanner when the DML statements are actually executed are verified against "+
		"the update counts that were returned when they were buffered. If these do not match, an error is returned. You "+
		"can disable this verification by setting auto_batch_dml_update_count_verification to false.",
	true,
	false,
	nil,
	connectionstate.ContextUser,
	connectionstate.StatementScopeIgnored,
	connectionstate.ConvertBool,
)
var propertyRpcPriority = createConnectionProperty(
	"rpc_priority",
	"Sets the priority for all RPC invocations from this connection (HIGH/MEDIUM/LOW/UNSPECIFIED). "+
		"The default is UNSPECIFIED.",
	spannerpb.RequestOptions_PRIORITY_UNSPECIFIED,
	false,
	nil,
	connectionstate.ContextUser,
	func(value string) (spannerpb.RequestOptions_Priority, error) {
		return parseRpcPriority(value)
	},
)
var propertyOptimizerVersion = createConnectionProperty(
	"optimizer_version",
	"Sets the default query optimizer version to use for this connection.",
	"",
	false,
	nil,
	connectionstate.ContextUser,
	connectionstate.ConvertString,
)
var propertyOptimizerStatisticsPackage = createConnectionProperty(
	"optimizer_statistics_package",
	"Sets the query optimizer statistics package to use for this connection.",
	"",
	false,
	nil,
	connectionstate.ContextUser,
	connectionstate.ConvertString,
)
var propertyDecodeToNativeArrays = createConnectionProperty(
	"decode_to_native_arrays",
	"decode_to_native_arrays determines whether arrays that have a Go native type should be decoded to those "+
		"types rather than the corresponding spanner.NullTypeName type. Enabling this option will for example decode "+
		"ARRAY<BOOL> to []bool instead of []spanner.NullBool.",
	false,
	false,
	nil,
	connectionstate.ContextUser,
	connectionstate.ConvertBool,
)
var propertyDecodeNumericToString = createConnectionProperty(
	"decode_numeric_to_string",
	"decode_numeric_to_string determines whether numeric values should be returned as strings or as instances "+
		"of big.Rat. The latter is the default and is consistent with the type that is used by the Spanner Go client library. "+
		"Decoding to string is consistent with the database/sql standard and more similar to what other database/sql drivers "+
		"return.",
	false,
	false,
	nil,
	connectionstate.ContextUser,
	connectionstate.ConvertBool,
)
var propertySendTypedStrings = createConnectionProperty(
	"send_typed_strings",
	"send_untyped_strings determines whether the driver should send string query parameters as "+
		"untyped (default) or typed strings. Using untyped strings is recommended, as it allows the application to send "+
		"any data type (e.g. JSON, TIMESTAMP, DATE) that is encoded as a string in Spanner using a simple string value. "+
		"Spanner will the infer the actual data type based on the SQL expression. "+
		"This property should be set to true if the application executes statements with query parameters where the "+
		"data type cannot be inferred, such as `SELECT @greeting`.",
	false,
	false,
	nil,
	connectionstate.ContextUser,
	connectionstate.ConvertBool,
)

// DDLExecutionMode determines how DDL statements are executed.
type DDLExecutionMode int

const (
	// DDLExecutionModeSync waits for the DDL operation to complete.
	DDLExecutionModeSync DDLExecutionMode = iota
	// DDLExecutionModeAsync returns immediately after the DDL operation is started.
	DDLExecutionModeAsync
	// DDLExecutionModeAsyncWait waits for the DDL operation to complete, or until a timeout occurs.
	// If the timeout is reached, the operation is effectively returned as recursive.
	DDLExecutionModeAsyncWait
)

func (m DDLExecutionMode) String() string {
	switch m {
	case DDLExecutionModeSync:
		return "SYNC"
	case DDLExecutionModeAsync:
		return "ASYNC"
	case DDLExecutionModeAsyncWait:
		return "ASYNC_WAIT"
	default:
		return "UNKNOWN"
	}
}

func parseDDLExecutionMode(value string) (DDLExecutionMode, error) {
	switch strings.ToUpper(value) {
	case "SYNC":
		return DDLExecutionModeSync, nil
	case "ASYNC":
		return DDLExecutionModeAsync, nil
	case "ASYNC_WAIT":
		return DDLExecutionModeAsyncWait, nil
	default:
		return DDLExecutionModeSync, status.Errorf(codes.InvalidArgument, "unknown ddl execution mode: %v", value)
	}
}

var propertyDDLExecutionMode = createConnectionProperty(
	"ddl_execution_mode",
	"ddl_execution_mode determines how DDL statements are executed.\n"+
		"SYNC (default): The driver waits for the Long Running Operation (LRO) to complete.\n"+
		"ASYNC: The driver returns immediately after the server accepts the request.\n"+
		"ASYNC_WAIT: The driver waits for a configurable duration (default: 10 seconds). If it completes, return success; if it times out, return success and let the operation continue in the background.",
	DDLExecutionModeSync,
	true,
	[]DDLExecutionMode{DDLExecutionModeSync, DDLExecutionModeAsync, DDLExecutionModeAsyncWait},
	connectionstate.ContextUser,
	parseDDLExecutionMode,
)

var propertyDDLAsyncWaitTimeout = createConnectionProperty(
	"ddl_async_wait_timeout",
	"The timeout to wait for a DDL operation to finish when ddl_execution_mode is set to ASYNC_WAIT. "+
		"The default timeout is 10 seconds.",
	10*time.Second,
	true,
	nil,
	connectionstate.ContextUser,
	connectionstate.ConvertDuration,
)

// ------------------------------------------------------------------------------------------------
// Transaction connection properties.
// ------------------------------------------------------------------------------------------------

var propertyTransactionReadOnly = createConnectionPropertyWithStatementScopePolicy(
	"transaction_read_only",
	"transaction_read_only is the default read-only mode for transactions on this connection.",
	false,
	false,
	nil,
	connectionstate.ContextUser,
	connectionstate.StatementScopeIgnored,
	connectionstate.ConvertBool,
)
var propertyTransactionDeferrable = createConnectionPropertyWithStatementScopePolicy(
	"transaction_deferrable",
	"transaction_deferrable is a no-op on Spanner. It is defined in this driver for compatibility with PostgreSQL.",
	false,
	false,
	nil,
	connectionstate.ContextUser,
	connectionstate.StatementScopeIgnored,
	connectionstate.ConvertBool,
)
var propertyExcludeTxnFromChangeStreams = createConnectionProperty(
	"exclude_txn_from_change_streams",
	"exclude_txn_from_change_streams determines whether transactions on this connection should be excluded from "+
		"change streams. This property affects both normal read/write transactions, DML statements outside transactions, "+
		"and partitioned DML statements.",
	false,
	false,
	nil,
	connectionstate.ContextUser,
	connectionstate.ConvertBool,
)
var propertyTransactionTag = createConnectionProperty(
	"transaction_tag",
	"The transaction tag to add to the next read/write transaction on this connection.",
	"",
	false,
	nil,
	connectionstate.ContextUser,
	connectionstate.ConvertString,
)
var propertyMaxCommitDelay = createConnectionProperty(
	"max_commit_delay",
	"The max delay that Spanner may apply to commit requests to improve throughput.",
	time.Duration(0),
	false,
	nil,
	connectionstate.ContextUser,
	connectionstate.ConvertDuration,
)
var propertyDirectedRead = createConnectionProperty(
	"directed_read",
	"The directed read options to use for read-only transactions or single-use queries.",
	(*spannerpb.DirectedReadOptions)(nil),
	false,
	nil,
	connectionstate.ContextUser,
	connectionstate.ConvertDirectedRead,
)
var propertyCommitPriority = createConnectionProperty(
	"commit_priority",
	"Sets the priority for commit RPC invocations from this connection (HIGH/MEDIUM/LOW/UNSPECIFIED). "+
		"The default is UNSPECIFIED.",
	spannerpb.RequestOptions_PRIORITY_UNSPECIFIED,
	false,
	nil,
	connectionstate.ContextUser,
	func(value string) (spannerpb.RequestOptions_Priority, error) {
		return parseRpcPriority(value)
	},
)
var propertyReturnCommitStats = createConnectionProperty(
	"return_commit_stats",
	"return_commit_stats determines whether transactions should request Spanner to return commit statistics.",
	false,
	false,
	nil,
	connectionstate.ContextUser,
	connectionstate.ConvertBool,
)
var propertyTransactionBatchReadOnly = createConnectionPropertyWithStatementScopePolicy(
	"transaction_batch_read_only",
	"transaction_batch_read_only indicates whether read-only transactions on this connection should use a batch read-only transaction.",
	false,
	false,
	nil,
	connectionstate.ContextUser,
	connectionstate.StatementScopeIgnored,
	connectionstate.ConvertBool,
)
var propertyTransactionTimeout = createConnectionPropertyWithStatementScopePolicy(
	"transaction_timeout",
	"The timeout to apply to all read/write transactions on this connection. "+
		"Setting the timeout to zero means no timeout.",
	time.Duration(0),
	false,
	nil,
	connectionstate.ContextUser,
	connectionstate.StatementScopeIgnored,
	connectionstate.ConvertDuration,
)

// ------------------------------------------------------------------------------------------------
// Statement connection properties.
// ------------------------------------------------------------------------------------------------
var propertyStatementTag = createConnectionProperty(
	"statement_tag",
	"The statement (request) tag to add to the next statement on this connection.",
	"",
	false,
	nil,
	connectionstate.ContextUser,
	connectionstate.ConvertString,
)
var propertyStatementTimeout = createConnectionProperty(
	"statement_timeout",
	"The timeout to apply to all statements on this connection. "+
		"Setting the timeout to zero means no timeout.",
	time.Duration(0),
	false,
	nil,
	connectionstate.ContextUser,
	connectionstate.ConvertDuration,
)

// ------------------------------------------------------------------------------------------------
// Startup connection properties.
// ------------------------------------------------------------------------------------------------
var propertyEndpoint = createConnectionProperty(
	"endpoint",
	"The endpoint that the driver should connect to. The default is the default Spanner production endpoint "+
		"when auto_config_emulator=false, and the default Spanner emulator endpoint (localhost:9010) when "+
		"auto_config_emulator=true. This property takes precedence over any host name at the start of the "+
		"connection string.",
	"",
	false,
	nil,
	connectionstate.ContextStartup,
	connectionstate.ConvertString,
)
var propertyAuthority = createConnectionProperty(
	"authority",
	"The expected server name in the TLS handshake. By default, the endpoint hostname is used. This option "+
		"is useful when connecting to Spanner via Google Private Connect or other custom endpoints where the "+
		"endpoint hostname does not match the server’s TLS certificate.",
	"",
	false,
	nil,
	connectionstate.ContextStartup,
	connectionstate.ConvertString,
)
var propertyCredentials = createSensitiveConnectionProperty(
	"credentials",
	"The location of the credentials file to use for this connection. If neither this property or encoded "+
		"credentials are set, the connection will use the default Google Cloud credentials for the runtime environment. "+
		"Only 'service_account' and 'authorized_user' credential types are supported via connection properties; "+
		"for other credential types (such as Workload Identity Federation), use GOOGLE_APPLICATION_CREDENTIALS or Configurator.",
	"",
	false,
	nil,
	connectionstate.ContextStartup,
	connectionstate.ConvertString,
)
var propertyCredentialsJson = createSensitiveConnectionProperty(
	"credentials_json",
	"Service account or refresh token JSON credentials (in raw JSON or base64-encoded format). "+
		"Only 'service_account' and 'authorized_user' credential types are supported via connection properties; "+
		"for other credential types (such as Workload Identity Federation), use GOOGLE_APPLICATION_CREDENTIALS or Configurator.",
	"",
	false,
	nil,
	connectionstate.ContextStartup,
	connectionstate.ConvertString,
)
var propertyUsePlainText = createConnectionProperty(
	"use_plain_text",
	"Use a plain text communication channel (i.e. non-TLS) for communicating with the server (true/false). "+
		"Set this value to true for communication with the Spanner emulator.",
	false,
	false,
	nil,
	connectionstate.ContextStartup,
	connectionstate.ConvertBool,
)
var propertyDisableNativeMetrics = createConnectionProperty(
	"disable_native_metrics",
	"Disables native metrics for this connection. If true, native metrics will not be emitted.",
	false,
	false,
	nil,
	connectionstate.ContextStartup,
	connectionstate.ConvertBool,
)
var propertyMinSessions = createConnectionProperty(
	"min_sessions",
	//lint:ignore SA1019 Session pool has been removed. This property has also been marked as deprecated.
	fmt.Sprintf("(Deprecated) The minimum number of sessions in the backing session pool. The default is %d.", spanner.DefaultSessionPoolConfig.MinOpened),
	//lint:ignore SA1019 Session pool has been removed. This property has also been marked as deprecated.
	spanner.DefaultSessionPoolConfig.MinOpened,
	false,
	nil,
	connectionstate.ContextStartup,
	connectionstate.ConvertUint64,
)
var propertyMaxSessions = createConnectionProperty(
	"max_sessions",
	//lint:ignore SA1019 Session pool has been removed. This property has also been marked as deprecated.
	fmt.Sprintf("(Deprecated) The maximum number of sessions in the backing session pool. The default is %d.", spanner.DefaultSessionPoolConfig.MaxOpened),
	//lint:ignore SA1019 Session pool has been removed. This property has also been marked as deprecated.
	spanner.DefaultSessionPoolConfig.MaxOpened,
	false,
	nil,
	connectionstate.ContextStartup,
	connectionstate.ConvertUint64,
)
var propertyNumChannels = createConnectionProperty(
	"num_channels",
	"The number of gRPC channels to use to communicate with Cloud Spanner.",
	0,
	false,
	nil,
	connectionstate.ContextStartup,
	connectionstate.ConvertInt,
)
var propertyDatabaseRole = createConnectionProperty(
	"database_role",
	"Sets the database role to use for this connection. The default is privileges assigned to IAM role",
	"",
	false,
	nil,
	connectionstate.ContextStartup,
	connectionstate.ConvertString,
)
var propertyDisableRouteToLeader = createConnectionProperty(
	"disable_route_to_leader",
	"Disable routing read/write transactions and partitioned DML to the leader region (true/false)",
	false,
	false,
	nil,
	connectionstate.ContextStartup,
	connectionstate.ConvertBool,
)
var propertyEnableEndToEndTracing = createConnectionProperty(
	"enable_end_to_end_tracing",
	"Enable end-to-end tracing (true/false) to generate traces for both the time that is spent in the "+
		"client, as well as time that is spent in the Spanner server. Server side traces can only go to Google "+
		"Cloud Trace, so to see end to end traces, the application should configure an exporter that exports the "+
		"traces to Google Cloud Trace.",
	false,
	false,
	nil,
	connectionstate.ContextStartup,
	connectionstate.ConvertBool,
)
var propertyStatementCacheSize = createConnectionProperty(
	"statement_cache_size",
	"The size of the internal cache that is used for connectors that are created from this connection string. "+
		"This cache stores the result of parsing SQL statements for query parameters and the type of statement "+
		"(Query / DML / DDL). The default size is 1000. This default can also be overridden by setting the environment "+
		"variable SPANNER_DEFAULT_STATEMENT_CACHE_SIZE.",
	0,
	false,
	nil,
	connectionstate.ContextStartup,
	connectionstate.ConvertInt,
)
var propertyDisableStatementCache = createConnectionProperty(
	"disable_statement_cache",
	"Disables the use of the statement cache.",
	false,
	false,
	nil,
	connectionstate.ContextStartup,
	connectionstate.ConvertBool,
)
var propertyConnectTimeout = createConnectionProperty(
	"connect_timeout",
	"The amount of time to wait before timing out when creating a new connection.",
	0,
	false,
	nil,
	connectionstate.ContextStartup,
	connectionstate.ConvertDuration,
)

// propertyType specifies the type of Spanner instance to connect to (CLOUD or OMNI).
// Currently, type=CLOUD is a no-op, and for connecting to Spanner Omni it is mandatory to set type=OMNI.
// If unspecified, it defaults to CLOUD.
var propertyType = createConnectionProperty(
	"type",
	"The type of Spanner instance to connect to (CLOUD or OMNI). "+
		"Currently, type=CLOUD is a no-op, and for connecting to Spanner Omni it is mandatory to set type=OMNI. "+
		"The default is CLOUD.",
	spanner.CLOUD,
	false,
	[]spanner.InstanceType{spanner.CLOUD, spanner.OMNI},
	connectionstate.ContextStartup,
	parseInstanceType,
)
var propertyIsExperimentalHost = createConnectionProperty(
	"is_experimental_host",
	"(Deprecated) Indicates whether the connection is to a Spanner Omni endpoint (true/false). "+
		"Use type=OMNI instead.",
	false,
	false,
	nil,
	connectionstate.ContextStartup,
	connectionstate.ConvertBool,
)
var propertyCaCertFile = createSensitiveConnectionProperty(
	"ca_cert_file",
	"The path to the CA certificate file to use for TLS connections to Spanner Omni.",
	"",
	false,
	nil,
	connectionstate.ContextStartup,
	connectionstate.ConvertString,
)
var propertyClientCertFile = createSensitiveConnectionProperty(
	"client_cert_file",
	"The path to the client certificate file to use for mTLS connections to Spanner Omni.",
	"",
	false,
	nil,
	connectionstate.ContextStartup,
	connectionstate.ConvertString,
)
var propertyClientCertKey = createSensitiveConnectionProperty(
	"client_cert_key",
	"The path to the client certificate key file to use for mTLS connections to Spanner Omni.",
	"",
	false,
	nil,
	connectionstate.ContextStartup,
	connectionstate.ConvertString,
)

// Generated read-only properties. These cannot be set by the user anywhere.
var propertyCommitTimestamp = createReadOnlyConnectionProperty(
	"commit_timestamp",
	"The commit timestamp of the last implicit or explicit read/write transaction that "+
		"was executed on the connection, or an error if the connection has not executed a read/write transaction "+
		"that committed successfully. The timestamp is in the local timezone.",
	(*time.Time)(nil),
	false,
	nil,
	connectionstate.ContextUser,
)
var propertyCommitResponse = createReadOnlyConnectionProperty(
	"commit_response",
	"The commit response of the last implicit or explicit read/write transaction that "+
		"was executed on the connection, or an error if the connection has not executed a read/write transaction "+
		"that committed successfully.",
	(*spanner.CommitResponse)(nil),
	false,
	nil,
	connectionstate.ContextUser,
)
var propertyDatabaseDialect = createReadOnlyConnectionProperty(
	"database_dialect",
	"The dialect of the database that the connection is connected to. This property is read-only and is automatically determined at startup.",
	databasepb.DatabaseDialect_DATABASE_DIALECT_UNSPECIFIED,
	false,
	nil,
	connectionstate.ContextStartup,
)
var propertyLastDDLOperationID = createReadOnlyConnectionProperty(
	"last_ddl_operation_id",
	"The operation ID of the last DDL operation that was executed on this connection.",
	"",
	false,
	nil,
	connectionstate.ContextUser,
)

// Internal-only connection properties used to store statement-scoped ExecOptions fields in ConnectionState.
// These are not exposed to SQL SET/SHOW/RESET statements or DSN parameter extraction.
var propertyDecodeOption = createInternalConnectionProperty("decode_option", DecodeOptionNormal)
var propertyReturnResultSetMetadata = createInternalConnectionProperty("return_result_set_metadata", false)
var propertyReturnResultSetStats = createInternalConnectionProperty("return_result_set_stats", false)
var propertyDirectExecuteQuery = createInternalConnectionProperty("direct_execute_query", false)
var propertyDirectExecuteContext = createInternalConnectionProperty[context.Context]("direct_execute_context", nil)
var propertyQueryMetadata = createInternalConnectionProperty[*QueryMetadata]("query_metadata", nil)
var propertyPartitionQuery = createInternalConnectionProperty("partition_query", false)
var propertyPartitionBytes = createInternalConnectionProperty("partition_bytes", int64(0))
var propertyExecutePartition = createInternalConnectionProperty("execute_partition", ExecutePartition{})
var propertyQueryMode = createInternalConnectionProperty("query_mode", spannerpb.ExecuteSqlRequest_NORMAL)
var propertyExecDataBoostEnabled = createInternalConnectionProperty("exec_data_boost_enabled", false)
var propertyLastStatement = createInternalConnectionProperty("last_statement", false)
var propertyExecQueryOptions = createInternalConnectionProperty[*spannerpb.ExecuteSqlRequest_QueryOptions]("exec_query_options", nil)

func createInternalConnectionProperty[T comparable](name string, defaultValue T) *connectionstate.TypedConnectionProperty[T] {
	prop, err := connectionstate.CreateInternalConnectionProperty(name, defaultValue)
	if err != nil {
		// Internal property names are compile-time constants that never fail validation.
		return nil
	}
	return prop
}

// PostgreSQL compatibility connection properties (no-op or defaults for client library setup queries)
var postgresConnectionProperties map[string]connectionstate.ConnectionProperty

func init() {
	postgresProperties := map[string]connectionstate.ConnectionProperty{}

	addPostgresProp := func(name, description, defaultValue string, hasDefaultValue bool, converter func(string) (string, error)) {
		prop := connectionstate.CreateConnectionProperty(name, description, defaultValue, hasDefaultValue, nil, connectionstate.ContextUser, converter)
		postgresProperties[prop.Key()] = prop
	}

	addReadOnlyPostgresProp := func(name, description, defaultValue string) {
		prop := connectionstate.CreateReadOnlyConnectionProperty(name, description, defaultValue, true, nil, connectionstate.ContextStartup)
		postgresProperties[prop.Key()] = prop
	}

	addPostgresProp("application_name", "Sets the application name to be reported in statistics and logs. This property is currently a no-op.", "", false, connectionstate.ConvertString)
	addPostgresProp("client_min_messages", "Controls which message levels are sent to the client. This property is currently a no-op.", "notice", false, connectionstate.ConvertString)
	addPostgresProp("client_encoding", "Sets the client-side character set encoding. Spanner only supports UTF-8 encoding.", "UTF8", false, connectionstate.ConvertString)
	addPostgresProp("timezone", "Sets the default time zone for the connection. This property is currently a no-op.", "UTC", false, connectionstate.ConvertString)

	addPostgresProp("default_transaction_isolation", "The default transaction isolation level. Spanner PostgreSQL dialect supports serializable and repeatable read isolation. Default is serializable.", "serializable", true, func(val string) (string, error) {
		level, err := parseIsolationLevel(val)
		if err != nil {
			return "", status.Errorf(codes.InvalidArgument, "Spanner PostgreSQL only supports serializable or repeatable read isolation: %v", err)
		}
		switch level {
		case sql.LevelSerializable:
			return "serializable", nil
		case sql.LevelRepeatableRead:
			return "repeatable read", nil
		default:
			return "", status.Errorf(codes.InvalidArgument, "Spanner PostgreSQL only supports serializable or repeatable read isolation")
		}
	})
	addReadOnlyPostgresProp("server_version_num", "The PostgreSQL server version number represented as an integer (e.g. 140001).", "140001")
	addReadOnlyPostgresProp("server_version", "The PostgreSQL server version string (e.g. 14.1).", "14.1")

	postgresConnectionProperties = make(map[string]connectionstate.ConnectionProperty, len(connectionProperties)+len(postgresProperties))
	for k, v := range connectionProperties {
		postgresConnectionProperties[k] = v
	}
	for k, v := range postgresProperties {
		postgresConnectionProperties[k] = v
	}
}

func createReadOnlyConnectionProperty[T comparable](name, description string, defaultValue T, hasDefaultValue bool, validValues []T, context connectionstate.Context) *connectionstate.TypedConnectionProperty[T] {
	return registerConnectionProperty(connectionstate.CreateReadOnlyConnectionProperty(name, description, defaultValue, hasDefaultValue, validValues, context))
}

func registerConnectionProperty[T comparable](prop *connectionstate.TypedConnectionProperty[T]) *connectionstate.TypedConnectionProperty[T] {
	connectionProperties[prop.Key()] = prop
	return prop
}

func createConnectionProperty[T comparable](name, description string, defaultValue T, hasDefaultValue bool, validValues []T, context connectionstate.Context, converter func(value string) (T, error)) *connectionstate.TypedConnectionProperty[T] {
	return registerConnectionProperty(connectionstate.CreateConnectionProperty(name, description, defaultValue, hasDefaultValue, validValues, context, converter))
}

func createConnectionPropertyWithStatementScopePolicy[T comparable](name, description string, defaultValue T, hasDefaultValue bool, validValues []T, context connectionstate.Context, policy connectionstate.StatementScopePolicy, converter func(value string) (T, error)) *connectionstate.TypedConnectionProperty[T] {
	return registerConnectionProperty(connectionstate.CreateConnectionPropertyWithStatementScopePolicy(name, description, defaultValue, hasDefaultValue, validValues, context, policy, converter))
}

func createSensitiveConnectionProperty[T comparable](name, description string, defaultValue T, hasDefaultValue bool, validValues []T, context connectionstate.Context, converter func(value string) (T, error)) *connectionstate.TypedConnectionProperty[T] {
	return registerConnectionProperty(connectionstate.CreateSensitiveConnectionProperty(name, description, defaultValue, hasDefaultValue, validValues, context, converter))
}

// createConfiguredConnectionState creates an (incomplete) connection state with only the given initial values.
// This is used during driver configuration, but should not be passed in to an actual connection, as it does not
// contain values for the properties that are not included in the initial values.
func createConfiguredConnectionState(initialValues map[string]connectionstate.ConnectionPropertyValue) *connectionstate.ConnectionState {
	state, _ := connectionstate.NewConnectionState(connectionstate.TypeNonTransactional, map[string]connectionstate.ConnectionProperty{}, initialValues)
	return state
}

func createInitialConnectionState(connectionStateType connectionstate.Type, initialValues map[string]connectionstate.ConnectionPropertyValue) *connectionstate.ConnectionState {
	return createInitialConnectionStateWithDialect(databasepb.DatabaseDialect_GOOGLE_STANDARD_SQL, connectionStateType, initialValues)
}

func createInitialConnectionStateWithDialect(dialect databasepb.DatabaseDialect, connectionStateType connectionstate.Type, initialValues map[string]connectionstate.ConnectionPropertyValue) *connectionstate.ConnectionState {
	var props map[string]connectionstate.ConnectionProperty
	if dialect == databasepb.DatabaseDialect_POSTGRESQL {
		props = postgresConnectionProperties
	} else {
		props = connectionProperties
	}

	state, _ := connectionstate.NewConnectionState(connectionStateType, props, initialValues)
	if dialect == databasepb.DatabaseDialect_POSTGRESQL {
		state.AddAlias("transaction_isolation", "isolation_level", true /* readOnly */)
		if val := propertyIsolationLevel.GetValueOrDefault(state); val == sql.LevelDefault {
			_ = propertyIsolationLevel.SetValue(state, sql.LevelSerializable, connectionstate.ContextStartup)
		}
	}
	state.SetInErrorTxBehavior(connectionstate.InErrorTxBehaviorAllowCommands)
	if _, hasVal, _ := propertyDatabaseDialect.GetValue(state); !hasVal && dialect != databasepb.DatabaseDialect_DATABASE_DIALECT_UNSPECIFIED {
		_ = propertyDatabaseDialect.SetValue(state, dialect, connectionstate.ContextStartup)
	}
	return state
}
