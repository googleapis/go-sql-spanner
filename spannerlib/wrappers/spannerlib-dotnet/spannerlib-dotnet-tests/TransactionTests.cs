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

using Google.Cloud.Spanner.V1;
using Google.Cloud.SpannerLib.Grpc;
using Google.Cloud.SpannerLib.MockServer;
using Google.Cloud.SpannerLib.Native.Impl;
using Google.Protobuf.WellKnownTypes;
using Google.Rpc;
using Grpc.Core;

namespace Google.Cloud.SpannerLib.Tests;

public class TransactionTests : AbstractMockServerTests
{
    [Test]
    public void TestBeginAndCommit([Values] LibType libType)
    {
        using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        using var connection = pool.CreateConnection();
        connection.BeginTransaction(new TransactionOptions());
        connection.Commit();
        
        Assert.That(Fixture.SpannerMock.Requests.OfType<BeginTransactionRequest>().Count(), Is.EqualTo(0));
        Assert.That(Fixture.SpannerMock.Requests.OfType<CommitRequest>().Count(), Is.EqualTo(0));
    }

    [Test]
    public void TestBeginAndRollback([Values] LibType libType)
    {
        using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        using var connection = pool.CreateConnection();
        connection.BeginTransaction(new TransactionOptions());
        connection.Rollback();
        
        // An empty transaction that is rolled back should be a no-op.
        Assert.That(Fixture.SpannerMock.Requests.OfType<BeginTransactionRequest>().Count(), Is.EqualTo(0));
        Assert.That(Fixture.SpannerMock.Requests.OfType<RollbackRequest>().Count(), Is.EqualTo(0));
        Assert.That(Fixture.SpannerMock.Requests.OfType<CommitRequest>().Count(), Is.EqualTo(0));
    }

    [Test]
    public void TestReadWriteTransaction([Values] LibType libType)
    {
        var updateSql = "update my_table set value=@value where id=@id";
        Fixture.SpannerMock.AddOrUpdateStatementResult(updateSql, StatementResult.CreateUpdateCount(1));
        
        using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        using var connection = pool.CreateConnection();
        connection.BeginTransaction(new TransactionOptions());

        using var rows = connection.Execute(new ExecuteSqlRequest
        {
            Sql = updateSql,
            Params = new Struct
            {
                Fields =
                {
                    ["value"] = Value.ForString("test-value"),
                    ["id"] = Value.ForString("1")
                },
            }
        });
        Assert.That(rows.Next(), Is.Null);
        Assert.That(rows.UpdateCount, Is.EqualTo(1));
        
        var commitResponse = connection.Commit();
        Assert.That(commitResponse, Is.Not.Null);
        Assert.That(commitResponse.CommitTimestamp, Is.Not.Null);
        
        // There should be no BeginTransaction requests, as the transaction start is inlined with the
        // first statement.
        Assert.That(Fixture.SpannerMock.Requests.OfType<BeginTransactionRequest>().Count(), Is.EqualTo(0));
        Assert.That(Fixture.SpannerMock.Requests.OfType<ExecuteSqlRequest>().Count(), Is.EqualTo(1));
        Assert.That(Fixture.SpannerMock.Requests.OfType<CommitRequest>().Count(), Is.EqualTo(1));
        
        var request = Fixture.SpannerMock.Requests.OfType<ExecuteSqlRequest>().Single();
        Assert.That(request.Transaction?.Begin?.ReadWrite, Is.Not.Null);
    }

    [Test]
    public void TestAbortedReadWriteTransaction([Values] LibType libType)
    {
        var updateSql = "update my_table set value=@value where id=@id";
        Fixture.SpannerMock.AddOrUpdateStatementResult(updateSql, StatementResult.CreateUpdateCount(1));
        
        using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        using var connection = pool.CreateConnection();
        connection.BeginTransaction(new TransactionOptions
        {
            IsolationLevel = TransactionOptions.Types.IsolationLevel.RepeatableRead,
        });
        using(connection.Execute(new ExecuteSqlRequest
        {
            Sql = "set local transaction_tag = 'my_tx_tag'",
        }));

        using var rows = connection.Execute(new ExecuteSqlRequest
        {
            Sql = updateSql,
            Params = new Struct
            {
                Fields =
                {
                    ["value"] = Value.ForString("test-value"),
                    ["id"] = Value.ForString("1")
                },
            }
        });
        Assert.That(rows.Next(), Is.Null);
        Assert.That(rows.UpdateCount, Is.EqualTo(1));
        
        Fixture.SpannerMock.AbortNextStatement();
        var commitResponse = connection.Commit();
        Assert.That(commitResponse, Is.Not.Null);
        Assert.That(commitResponse.CommitTimestamp, Is.Not.Null);
        
        Assert.That(Fixture.SpannerMock.Requests.OfType<BeginTransactionRequest>().Count(), Is.EqualTo(1));
        Assert.That(Fixture.SpannerMock.Requests.OfType<ExecuteSqlRequest>().Count(), Is.EqualTo(2));
        Assert.That(Fixture.SpannerMock.Requests.OfType<CommitRequest>().Count(), Is.EqualTo(2));
        
        var requests = Fixture.SpannerMock.Requests.OfType<ExecuteSqlRequest>().ToList();
        Assert.That(requests[0].Transaction?.Begin?.ReadWrite, Is.Not.Null);
        Assert.That(requests[1].Transaction?.HasId ?? false, Is.True);
        foreach (var request in requests)
        {
            Assert.That(request.RequestOptions.TransactionTag, Is.EqualTo("my_tx_tag"));
        }
        foreach (var request in Fixture.SpannerMock.Requests.OfType<CommitRequest>())
        {
            Assert.That(request.RequestOptions.TransactionTag, Is.EqualTo("my_tx_tag"));
        }
        foreach (var request in Fixture.SpannerMock.Requests.OfType<BeginTransactionRequest>())
        {
            Assert.That(request.RequestOptions.TransactionTag, Is.EqualTo("my_tx_tag"));
        }
    }

    [Test]
    public void TestReadOnlyTransaction([Values] LibType libType)
    {
        var numRows = 5;
        var sql = "select * from random";
        Fixture.SpannerMock.AddOrUpdateStatementResult(sql, StatementResult.CreateQuery(RandomResultSetGenerator.Generate(numRows)));
        
        using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        using var connection = pool.CreateConnection();
        connection.BeginTransaction(new TransactionOptions
        {
            ReadOnly = new TransactionOptions.Types.ReadOnly(),
        });

        using var rows = connection.Execute(new ExecuteSqlRequest { Sql = sql });
        var rowCount = 0;
        while (rows.Next() != null)
        {
            rowCount++;
        }
        Assert.That(rowCount, Is.EqualTo(numRows));
        
        // Read-only transactions must also be committed or rolled back, although this is a no-op on Spanner.
        // There is no CommitResponse for read-only transactions.
        var commitResponse = connection.Commit();
        Assert.That(commitResponse, Is.Null);
        
        // There should be no BeginTransaction requests, as the transaction start is inlined with the
        // first statement.
        Assert.That(Fixture.SpannerMock.Requests.OfType<BeginTransactionRequest>().Count(), Is.EqualTo(0));
        Assert.That(Fixture.SpannerMock.Requests.OfType<ExecuteSqlRequest>().Count(), Is.EqualTo(1));
        Assert.That(Fixture.SpannerMock.Requests.OfType<CommitRequest>().Count(), Is.EqualTo(0));
        
        var request = Fixture.SpannerMock.Requests.OfType<ExecuteSqlRequest>().Single();
        Assert.That(request.Transaction?.Begin?.ReadOnly, Is.Not.Null);
    }

    [Test]
    public void TestBeginTwice([Values] LibType libType)
    {
        using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        using var connection = pool.CreateConnection();
        // Try to start two transactions on a connection.
        connection.BeginTransaction(new TransactionOptions());
        var exception = Assert.Throws<SpannerException>((Action)(() => connection.BeginTransaction(new TransactionOptions())));
        Assert.That(exception.Code, Is.EqualTo(Code.FailedPrecondition));
    }

    [Test]
    public void TestCommitFailed([Values] LibType libType)
    {
        Fixture.SpannerMock.AddOrUpdateExecutionTime(nameof(Fixture.SpannerMock.Commit), ExecutionTime.CreateException(StatusCode.FailedPrecondition, "Invalid mutations"));
        
        using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        using var connection = pool.CreateConnection();
        var exception = Assert.Throws<SpannerException>((Action)(() => connection.WriteMutations(new BatchWriteRequest.Types.MutationGroup())));
        Assert.That(exception.Code, Is.EqualTo(Code.FailedPrecondition));
    }

    [Test]
    public void TestPartitionedDml([Values] LibType libType)
    {
        const string sql = "update my_table set active=true where active is null";
        Fixture.SpannerMock.AddOrUpdateStatementResult(sql, StatementResult.CreateUpdateCount(100L));
        
        using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        using var connection = pool.CreateConnection();
        using (connection.Execute(new ExecuteSqlRequest { Sql = "set autocommit_dml_mode='partitioned_non_atomic'" }));
        using var rows = connection.Execute(new ExecuteSqlRequest { Sql = sql });
        
        Assert.That(rows.UpdateCount, Is.EqualTo(100L));
        
        var beginRequests = Fixture.SpannerMock.Requests.OfType<BeginTransactionRequest>().ToList();
        Assert.That(beginRequests, Has.Count.EqualTo(1));
        Assert.That(beginRequests[0].Options?.PartitionedDml, Is.Not.Null);
        var executeRequests = Fixture.SpannerMock.Requests.OfType<ExecuteSqlRequest>().ToList();
        Assert.That(executeRequests, Has.Count.EqualTo(1));
        Assert.That(executeRequests[0].Transaction?.HasId ?? false, Is.True);
        Assert.That(Fixture.SpannerMock.Requests.OfType<CommitRequest>(), Is.Empty);
    }

    private static void AssertEmptyRequestOptions(RequestOptions? requestOptions)
    {
        Assert.That(requestOptions?.RequestTag ?? "", Is.Empty);
        Assert.That(requestOptions?.TransactionTag ?? "", Is.Empty);
        Assert.That(
            requestOptions?.Priority ?? RequestOptions.Types.Priority.Unspecified,
            Is.EqualTo(RequestOptions.Types.Priority.Unspecified));
    }

    private static async Task BeginTransactionWithModeAsync(
        Connection connection,
        TransactionOptions transactionOptions,
        RequestOptions? requestOptions,
        bool useAsync)
    {
        if (useAsync)
        {
            await connection.BeginTransactionAsync(transactionOptions, requestOptions);
        }
        else
        {
            connection.BeginTransaction(transactionOptions, requestOptions);
        }
    }

    private static async Task ExecuteUpdateWithModeAsync(Connection connection, string updateSql, bool useAsync)
    {
        if (useAsync)
        {
            await using var rows = await connection.ExecuteAsync(new ExecuteSqlRequest { Sql = updateSql });
            Assert.That(await rows.NextAsync(), Is.Null);
            Assert.That(rows.UpdateCount, Is.EqualTo(1));
        }
        else
        {
            using var rows = connection.Execute(new ExecuteSqlRequest { Sql = updateSql });
            Assert.That(rows.Next(), Is.Null);
            Assert.That(rows.UpdateCount, Is.EqualTo(1));
        }
    }

    private async Task AssertSubsequentStatementHasNoRequestOptionsLeakAsync(
        Connection connection,
        string updateSql,
        int previousExecuteCount,
        int previousCommitCount,
        bool useAsync)
    {
        await ExecuteUpdateWithModeAsync(connection, updateSql, useAsync);

        var executeRequests = Fixture.SpannerMock.Requests.OfType<ExecuteSqlRequest>().ToList();
        Assert.That(executeRequests, Has.Count.EqualTo(previousExecuteCount + 1));
        AssertEmptyRequestOptions(executeRequests[previousExecuteCount].RequestOptions);

        var commitRequests = Fixture.SpannerMock.Requests.OfType<CommitRequest>().ToList();
        Assert.That(commitRequests, Has.Count.EqualTo(previousCommitCount + 1));
        AssertEmptyRequestOptions(commitRequests[previousCommitCount].RequestOptions);
    }

    [Test]
    public async Task TestBeginTransactionWithRequestOptions(
        [Values] LibType libType,
        [Values("dotnet_begin_tx'\\;--", "null", "default")] string transactionTag,
        [Values] bool useAsync)
    {
        const string updateSql = "update my_table set value='updated' where id='1'";
        Fixture.SpannerMock.AddOrUpdateStatementResult(updateSql, StatementResult.CreateUpdateCount(1));

        await using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        await using var connection = pool.CreateConnection();
        var requestOptions = new RequestOptions
        {
            TransactionTag = transactionTag,
            Priority = RequestOptions.Types.Priority.Medium,
        };

        await BeginTransactionWithModeAsync(connection, new TransactionOptions(), requestOptions, useAsync);

        if (useAsync)
        {
            await using var queryRows = await connection.ExecuteAsync(new ExecuteSqlRequest { Sql = "SELECT 1" });
            Assert.That(await queryRows.NextAsync(), Is.Not.Null);
            Assert.That(await queryRows.NextAsync(), Is.Null);
        }
        else
        {
            using var queryRows = connection.Execute(new ExecuteSqlRequest { Sql = "SELECT 1" });
            Assert.That(queryRows.Next(), Is.Not.Null);
            Assert.That(queryRows.Next(), Is.Null);
        }

        await ExecuteUpdateWithModeAsync(connection, updateSql, useAsync);

        var commitResponse = useAsync ? await connection.CommitAsync() : connection.Commit();
        Assert.That(commitResponse, Is.Not.Null);
        Assert.That(commitResponse.CommitTimestamp, Is.Not.Null);

        var executeRequests = Fixture.SpannerMock.Requests.OfType<ExecuteSqlRequest>().ToList();
        Assert.That(executeRequests, Has.Count.EqualTo(2));
        foreach (var executeRequest in executeRequests)
        {
            Assert.That(executeRequest.RequestOptions?.RequestTag ?? "", Is.Empty);
            Assert.That(executeRequest.RequestOptions?.TransactionTag, Is.EqualTo(transactionTag));
            Assert.That(
                executeRequest.RequestOptions?.Priority ?? RequestOptions.Types.Priority.Unspecified,
                Is.EqualTo(RequestOptions.Types.Priority.Unspecified));
        }

        var commitRequests = Fixture.SpannerMock.Requests.OfType<CommitRequest>().ToList();
        Assert.That(commitRequests, Has.Count.EqualTo(1));
        Assert.That(commitRequests[0].RequestOptions?.RequestTag ?? "", Is.Empty);
        Assert.That(commitRequests[0].RequestOptions?.TransactionTag, Is.EqualTo(transactionTag));
        Assert.That(commitRequests[0].RequestOptions?.Priority, Is.EqualTo(RequestOptions.Types.Priority.Medium));

        await AssertSubsequentStatementHasNoRequestOptionsLeakAsync(
            connection, updateSql, previousExecuteCount: 2, previousCommitCount: 1, useAsync);
    }

    [Test]
    public async Task TestBeginTransactionWithRequestOptionsAbortedRetry(
        [Values] LibType libType,
        [Values] bool useAsync)
    {
        const string updateSql = "update my_table set value='updated' where id='1'";
        Fixture.SpannerMock.AddOrUpdateStatementResult(updateSql, StatementResult.CreateUpdateCount(1));

        await using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        await using var connection = pool.CreateConnection();
        var transactionOptions = new TransactionOptions
        {
            IsolationLevel = TransactionOptions.Types.IsolationLevel.RepeatableRead,
        };
        var requestOptions = new RequestOptions
        {
            TransactionTag = "dotnet_retry_tx",
            Priority = RequestOptions.Types.Priority.High,
        };

        await BeginTransactionWithModeAsync(connection, transactionOptions, requestOptions, useAsync);
        await ExecuteUpdateWithModeAsync(connection, updateSql, useAsync);

        Fixture.SpannerMock.AbortNextStatement();
        var commitResponse = useAsync ? await connection.CommitAsync() : connection.Commit();
        Assert.That(commitResponse, Is.Not.Null);
        Assert.That(commitResponse.CommitTimestamp, Is.Not.Null);

        var beginTransactionRequests = Fixture.SpannerMock.Requests.OfType<BeginTransactionRequest>().ToList();
        Assert.That(beginTransactionRequests, Has.Count.EqualTo(1));
        Assert.That(beginTransactionRequests[0].RequestOptions?.TransactionTag, Is.EqualTo("dotnet_retry_tx"));
        Assert.That(
            beginTransactionRequests[0].Options?.IsolationLevel,
            Is.EqualTo(TransactionOptions.Types.IsolationLevel.RepeatableRead));

        var executeRequests = Fixture.SpannerMock.Requests.OfType<ExecuteSqlRequest>().ToList();
        Assert.That(executeRequests, Has.Count.EqualTo(2));
        foreach (var executeRequest in executeRequests)
        {
            Assert.That(executeRequest.RequestOptions?.TransactionTag, Is.EqualTo("dotnet_retry_tx"));
        }

        var commitRequests = Fixture.SpannerMock.Requests.OfType<CommitRequest>().ToList();
        Assert.That(commitRequests, Has.Count.EqualTo(2));
        foreach (var commitRequest in commitRequests)
        {
            Assert.That(commitRequest.RequestOptions?.TransactionTag, Is.EqualTo("dotnet_retry_tx"));
            Assert.That(commitRequest.RequestOptions?.Priority, Is.EqualTo(RequestOptions.Types.Priority.High));
        }

        await AssertSubsequentStatementHasNoRequestOptionsLeakAsync(
            connection, updateSql, previousExecuteCount: 2, previousCommitCount: 2, useAsync);
    }

    [Test]
    public async Task TestBeginTransactionWithPartialRequestOptions([Values] LibType libType, [Values] bool useAsync)
    {
        const string updateSql = "update my_table set value='updated' where id='1'";
        Fixture.SpannerMock.AddOrUpdateStatementResult(updateSql, StatementResult.CreateUpdateCount(1));

        await using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        await using var connection = pool.CreateConnection();

        await BeginTransactionWithModeAsync(
            connection, new TransactionOptions(), new RequestOptions { TransactionTag = "tag_only_tx" }, useAsync);
        await ExecuteUpdateWithModeAsync(connection, updateSql, useAsync);
        Assert.That(useAsync ? await connection.CommitAsync() : connection.Commit(), Is.Not.Null);

        await BeginTransactionWithModeAsync(
            connection,
            new TransactionOptions(),
            new RequestOptions { Priority = RequestOptions.Types.Priority.Low },
            useAsync);
        await ExecuteUpdateWithModeAsync(connection, updateSql, useAsync);
        Assert.That(useAsync ? await connection.CommitAsync() : connection.Commit(), Is.Not.Null);

        await BeginTransactionWithModeAsync(
            connection,
            new TransactionOptions(),
            new RequestOptions { RequestTag = "ignored_req_tag", TransactionTag = "with_req_tag_tx" },
            useAsync);
        await ExecuteUpdateWithModeAsync(connection, updateSql, useAsync);
        Assert.That(useAsync ? await connection.CommitAsync() : connection.Commit(), Is.Not.Null);

        var executeRequests = Fixture.SpannerMock.Requests.OfType<ExecuteSqlRequest>().ToList();
        Assert.That(executeRequests, Has.Count.EqualTo(3));
        Assert.That(executeRequests[0].RequestOptions?.RequestTag ?? "", Is.Empty);
        Assert.That(executeRequests[0].RequestOptions?.TransactionTag, Is.EqualTo("tag_only_tx"));
        AssertEmptyRequestOptions(executeRequests[1].RequestOptions);
        Assert.That(executeRequests[2].RequestOptions?.RequestTag ?? "", Is.Empty);
        Assert.That(executeRequests[2].RequestOptions?.TransactionTag, Is.EqualTo("with_req_tag_tx"));

        var commitRequests = Fixture.SpannerMock.Requests.OfType<CommitRequest>().ToList();
        Assert.That(commitRequests, Has.Count.EqualTo(3));
        Assert.That(commitRequests[0].RequestOptions?.RequestTag ?? "", Is.Empty);
        Assert.That(commitRequests[0].RequestOptions?.TransactionTag, Is.EqualTo("tag_only_tx"));
        Assert.That(
            commitRequests[0].RequestOptions?.Priority ?? RequestOptions.Types.Priority.Unspecified,
            Is.EqualTo(RequestOptions.Types.Priority.Unspecified));

        Assert.That(commitRequests[1].RequestOptions?.RequestTag ?? "", Is.Empty);
        Assert.That(commitRequests[1].RequestOptions?.TransactionTag ?? "", Is.Empty);
        Assert.That(commitRequests[1].RequestOptions?.Priority, Is.EqualTo(RequestOptions.Types.Priority.Low));

        Assert.That(commitRequests[2].RequestOptions?.RequestTag ?? "", Is.Empty);
        Assert.That(commitRequests[2].RequestOptions?.TransactionTag, Is.EqualTo("with_req_tag_tx"));
        Assert.That(
            commitRequests[2].RequestOptions?.Priority ?? RequestOptions.Types.Priority.Unspecified,
            Is.EqualTo(RequestOptions.Types.Priority.Unspecified));

        await AssertSubsequentStatementHasNoRequestOptionsLeakAsync(
            connection, updateSql, previousExecuteCount: 3, previousCommitCount: 3, useAsync);
    }

    [Test]
    public async Task TestBeginTransactionWithRequestOptionsRollbackNoLeak(
        [Values] LibType libType,
        [Values] bool useAsync)
    {
        const string updateSql = "update my_table set value='updated' where id='1'";
        Fixture.SpannerMock.AddOrUpdateStatementResult(updateSql, StatementResult.CreateUpdateCount(1));

        await using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        await using var connection = pool.CreateConnection();

        await BeginTransactionWithModeAsync(
            connection,
            new TransactionOptions(),
            new RequestOptions
            {
                TransactionTag = "dotnet_rb_tx",
                Priority = RequestOptions.Types.Priority.High,
            },
            useAsync);
        await ExecuteUpdateWithModeAsync(connection, updateSql, useAsync);

        if (useAsync)
        {
            await connection.RollbackAsync();
        }
        else
        {
            connection.Rollback();
        }

        var executeRequests = Fixture.SpannerMock.Requests.OfType<ExecuteSqlRequest>().ToList();
        Assert.That(executeRequests, Has.Count.EqualTo(1));
        Assert.That(executeRequests[0].RequestOptions?.TransactionTag, Is.EqualTo("dotnet_rb_tx"));
        Assert.That(Fixture.SpannerMock.Requests.OfType<RollbackRequest>().ToList(), Has.Count.EqualTo(1));
        Assert.That(Fixture.SpannerMock.Requests.OfType<CommitRequest>(), Is.Empty);

        await AssertSubsequentStatementHasNoRequestOptionsLeakAsync(
            connection, updateSql, previousExecuteCount: 1, previousCommitCount: 0, useAsync);
    }

    [Test]
    public async Task TestBeginTransactionFailedNestedDoesNotOverwriteOptions(
        [Values] LibType libType,
        [Values] bool useAsync)
    {
        const string updateSql = "update my_table set value='updated' where id='1'";
        Fixture.SpannerMock.AddOrUpdateStatementResult(updateSql, StatementResult.CreateUpdateCount(1));

        await using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        await using var connection = pool.CreateConnection();

        await BeginTransactionWithModeAsync(
            connection,
            new TransactionOptions(),
            new RequestOptions
            {
                TransactionTag = "outer_tx",
                Priority = RequestOptions.Types.Priority.Low,
            },
            useAsync);

        var exception = await Assert.ThrowsAsync<SpannerException>(async () => await BeginTransactionWithModeAsync(
            connection,
            new TransactionOptions(),
            new RequestOptions
            {
                TransactionTag = "nested_tx",
                Priority = RequestOptions.Types.Priority.High,
            },
            useAsync));
        Assert.That(exception!.Code, Is.EqualTo(Code.FailedPrecondition));

        await ExecuteUpdateWithModeAsync(connection, updateSql, useAsync);
        var commitResponse = useAsync ? await connection.CommitAsync() : connection.Commit();
        Assert.That(commitResponse, Is.Not.Null);

        var executeRequests = Fixture.SpannerMock.Requests.OfType<ExecuteSqlRequest>().ToList();
        Assert.That(executeRequests, Has.Count.EqualTo(1));
        Assert.That(executeRequests[0].RequestOptions?.TransactionTag, Is.EqualTo("outer_tx"));

        var commitRequests = Fixture.SpannerMock.Requests.OfType<CommitRequest>().ToList();
        Assert.That(commitRequests, Has.Count.EqualTo(1));
        Assert.That(commitRequests[0].RequestOptions?.TransactionTag, Is.EqualTo("outer_tx"));
        Assert.That(commitRequests[0].RequestOptions?.Priority, Is.EqualTo(RequestOptions.Types.Priority.Low));

        await AssertSubsequentStatementHasNoRequestOptionsLeakAsync(
            connection, updateSql, previousExecuteCount: 1, previousCommitCount: 1, useAsync);
    }

    [Test]
    public async Task TestBeginReadOnlyTransactionWithRequestOptionsIgnoredNoLeak(
        [Values] LibType libType,
        [Values] bool useAsync)
    {
        const string updateSql = "update my_table set value='updated' where id='1'";
        Fixture.SpannerMock.AddOrUpdateStatementResult(updateSql, StatementResult.CreateUpdateCount(1));

        await using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        await using var connection = pool.CreateConnection();
        var readOnlyOptions = new TransactionOptions { ReadOnly = new TransactionOptions.Types.ReadOnly() };
        var requestOptions = new RequestOptions
        {
            TransactionTag = "ignored_ro_tx",
            Priority = RequestOptions.Types.Priority.High,
        };

        await BeginTransactionWithModeAsync(connection, readOnlyOptions, requestOptions, useAsync);

        if (useAsync)
        {
            await using var queryRows = await connection.ExecuteAsync(new ExecuteSqlRequest { Sql = "SELECT 1" });
            Assert.That(await queryRows.NextAsync(), Is.Not.Null);
            Assert.That(await queryRows.NextAsync(), Is.Null);
            Assert.That(await connection.CommitAsync(), Is.Null);
        }
        else
        {
            using var queryRows = connection.Execute(new ExecuteSqlRequest { Sql = "SELECT 1" });
            Assert.That(queryRows.Next(), Is.Not.Null);
            Assert.That(queryRows.Next(), Is.Null);
            Assert.That(connection.Commit(), Is.Null);
        }

        var executeRequests = Fixture.SpannerMock.Requests.OfType<ExecuteSqlRequest>().ToList();
        Assert.That(executeRequests, Has.Count.EqualTo(1));
        AssertEmptyRequestOptions(executeRequests[0].RequestOptions);
        Assert.That(Fixture.SpannerMock.Requests.OfType<CommitRequest>(), Is.Empty);

        await AssertSubsequentStatementHasNoRequestOptionsLeakAsync(
            connection, updateSql, previousExecuteCount: 1, previousCommitCount: 0, useAsync);
    }

    [Test]
    public async Task TestBeginTransactionWithNullAndEmptyRequestOptions(
        [Values] LibType libType,
        [Values] bool useEmptyOptions,
        [Values] bool useAsync)
    {
        const string updateSql = "update my_table set value='updated' where id='1'";
        Fixture.SpannerMock.AddOrUpdateStatementResult(updateSql, StatementResult.CreateUpdateCount(1));

        await using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        await using var connection = pool.CreateConnection();
        var requestOptions = useEmptyOptions ? new RequestOptions() : null;

        await BeginTransactionWithModeAsync(connection, new TransactionOptions(), requestOptions, useAsync);
        await ExecuteUpdateWithModeAsync(connection, updateSql, useAsync);

        var commitResponse = useAsync ? await connection.CommitAsync() : connection.Commit();
        Assert.That(commitResponse, Is.Not.Null);
        Assert.That(commitResponse.CommitTimestamp, Is.Not.Null);

        var executeRequest = Fixture.SpannerMock.Requests.OfType<ExecuteSqlRequest>().Single();
        AssertEmptyRequestOptions(executeRequest.RequestOptions);
        var commitRequest = Fixture.SpannerMock.Requests.OfType<CommitRequest>().Single();
        AssertEmptyRequestOptions(commitRequest.RequestOptions);
    }

    [Test]
    public async Task TestBeginTransactionWithRequestOptionsPrecedenceOverConnectionSettings(
        [Values] LibType libType,
        [Values] bool useAsync)
    {
        const string updateSql = "update my_table set value='updated' where id='1'";
        Fixture.SpannerMock.AddOrUpdateStatementResult(updateSql, StatementResult.CreateUpdateCount(1));

        await using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        await using var connection = pool.CreateConnection();

        foreach (var setSql in new[]
                 {
                     "set commit_priority = 'LOW'",
                     "set rpc_priority = 'MEDIUM'",
                     "set transaction_tag = 'conn_tx_tag'",
                 })
        {
            if (useAsync)
            {
                await using var rows = await connection.ExecuteAsync(new ExecuteSqlRequest { Sql = setSql });
            }
            else
            {
                using var rows = connection.Execute(new ExecuteSqlRequest { Sql = setSql });
            }
        }

        // Override connection-level transaction_tag and commit_priority for this transaction only.
        await BeginTransactionWithModeAsync(
            connection,
            new TransactionOptions(),
            new RequestOptions
            {
                TransactionTag = "override_tx",
                Priority = RequestOptions.Types.Priority.High,
            },
            useAsync);
        await ExecuteUpdateWithModeAsync(connection, updateSql, useAsync);
        Assert.That(useAsync ? await connection.CommitAsync() : connection.Commit(), Is.Not.Null);

        // Next transaction with empty RequestOptions falls back to connection-level transaction_tag and commit_priority.
        if (useAsync)
        {
            await using var rows = await connection.ExecuteAsync(
                new ExecuteSqlRequest { Sql = "set transaction_tag = 'fallback_tx_tag'" });
        }
        else
        {
            using var rows = connection.Execute(
                new ExecuteSqlRequest { Sql = "set transaction_tag = 'fallback_tx_tag'" });
        }

        await BeginTransactionWithModeAsync(connection, new TransactionOptions(), new RequestOptions(), useAsync);
        await ExecuteUpdateWithModeAsync(connection, updateSql, useAsync);
        Assert.That(useAsync ? await connection.CommitAsync() : connection.Commit(), Is.Not.Null);

        // Subsequent transaction with null RequestOptions preserves commit_priority and rpc_priority without tag leak.
        await BeginTransactionWithModeAsync(connection, new TransactionOptions(), requestOptions: null, useAsync);
        await ExecuteUpdateWithModeAsync(connection, updateSql, useAsync);
        Assert.That(useAsync ? await connection.CommitAsync() : connection.Commit(), Is.Not.Null);

        var executeRequests = Fixture.SpannerMock.Requests.OfType<ExecuteSqlRequest>().ToList();
        Assert.That(executeRequests, Has.Count.EqualTo(3));
        Assert.That(executeRequests[0].RequestOptions?.TransactionTag, Is.EqualTo("override_tx"));
        Assert.That(executeRequests[0].RequestOptions?.Priority, Is.EqualTo(RequestOptions.Types.Priority.Medium));
        Assert.That(executeRequests[1].RequestOptions?.TransactionTag, Is.EqualTo("fallback_tx_tag"));
        Assert.That(executeRequests[1].RequestOptions?.Priority, Is.EqualTo(RequestOptions.Types.Priority.Medium));
        Assert.That(executeRequests[2].RequestOptions?.TransactionTag ?? "", Is.Empty);
        Assert.That(executeRequests[2].RequestOptions?.Priority, Is.EqualTo(RequestOptions.Types.Priority.Medium));

        var commitRequests = Fixture.SpannerMock.Requests.OfType<CommitRequest>().ToList();
        Assert.That(commitRequests, Has.Count.EqualTo(3));
        Assert.That(commitRequests[0].RequestOptions?.TransactionTag, Is.EqualTo("override_tx"));
        Assert.That(commitRequests[0].RequestOptions?.Priority, Is.EqualTo(RequestOptions.Types.Priority.High));
        Assert.That(commitRequests[1].RequestOptions?.TransactionTag, Is.EqualTo("fallback_tx_tag"));
        Assert.That(commitRequests[1].RequestOptions?.Priority, Is.EqualTo(RequestOptions.Types.Priority.Low));
        Assert.That(commitRequests[2].RequestOptions?.TransactionTag ?? "", Is.Empty);
        Assert.That(commitRequests[2].RequestOptions?.Priority, Is.EqualTo(RequestOptions.Types.Priority.Low));
    }

    [Test]
    public async Task TestBeginTransactionWithRequestOptionsAndWriteMutations(
        [Values] LibType libType,
        [Values] bool useAsync)
    {
        const string updateSql = "update my_table set value='updated' where id='1'";
        Fixture.SpannerMock.AddOrUpdateStatementResult(updateSql, StatementResult.CreateUpdateCount(1));

        var insertMutation = new Mutation
        {
            Insert = new Mutation.Types.Write
            {
                Table = "my_table",
                Columns = { new[] { "id", "value" } },
            },
        };
        insertMutation.Insert.Values.Add(new ListValue
        {
            Values = { Value.ForString("1"), Value.ForString("One") },
        });
        var mutationGroup = new BatchWriteRequest.Types.MutationGroup
        {
            Mutations = { new[] { insertMutation } },
        };

        await using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        await using var connection = pool.CreateConnection();
        await BeginTransactionWithModeAsync(
            connection,
            new TransactionOptions(),
            new RequestOptions
            {
                TransactionTag = "dotnet_mut_begin_tx",
                Priority = RequestOptions.Types.Priority.High,
            },
            useAsync);

        var bufferedResponse = useAsync
            ? await connection.WriteMutationsAsync(mutationGroup)
            : connection.WriteMutations(mutationGroup);
        Assert.That(bufferedResponse, Is.Null);

        var commitResponse = useAsync ? await connection.CommitAsync() : connection.Commit();
        Assert.That(commitResponse, Is.Not.Null);
        Assert.That(commitResponse.CommitTimestamp, Is.Not.Null);

        var beginTransactionRequests = Fixture.SpannerMock.Requests.OfType<BeginTransactionRequest>().ToList();
        Assert.That(beginTransactionRequests, Has.Count.EqualTo(1));
        Assert.That(beginTransactionRequests[0].RequestOptions?.TransactionTag, Is.EqualTo("dotnet_mut_begin_tx"));

        var commitRequests = Fixture.SpannerMock.Requests.OfType<CommitRequest>().ToList();
        Assert.That(commitRequests, Has.Count.EqualTo(1));
        Assert.That(commitRequests[0].Mutations, Has.Count.EqualTo(1));
        Assert.That(commitRequests[0].RequestOptions?.TransactionTag, Is.EqualTo("dotnet_mut_begin_tx"));
        Assert.That(commitRequests[0].RequestOptions?.Priority, Is.EqualTo(RequestOptions.Types.Priority.High));

        await AssertSubsequentStatementHasNoRequestOptionsLeakAsync(
            connection, updateSql, previousExecuteCount: 0, previousCommitCount: 1, useAsync);
    }

    [Test]
    public async Task TestBeginPartitionedDmlTransactionWithRequestOptionsFailsNoLeak(
        [Values] LibType libType,
        [Values] bool useAsync)
    {
        const string updateSql = "update my_table set value='updated' where id='1'";
        Fixture.SpannerMock.AddOrUpdateStatementResult(updateSql, StatementResult.CreateUpdateCount(1));

        await using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        await using var connection = pool.CreateConnection();
        var partitionedDmlOptions = new TransactionOptions
        {
            PartitionedDml = new TransactionOptions.Types.PartitionedDml(),
        };

        var exception = await Assert.ThrowsAsync<SpannerException>(async () => await BeginTransactionWithModeAsync(
            connection,
            partitionedDmlOptions,
            new RequestOptions
            {
                TransactionTag = "unsupported_pdml_tx",
                Priority = RequestOptions.Types.Priority.High,
            },
            useAsync));
        Assert.That(exception!.Code, Is.EqualTo(Code.InvalidArgument));

        await AssertSubsequentStatementHasNoRequestOptionsLeakAsync(
            connection, updateSql, previousExecuteCount: 0, previousCommitCount: 0, useAsync);
    }

    [Test]
    public async Task TestBeginTransactionAsyncWithCancelledToken([Values] LibType libType)
    {
        const string updateSql = "update my_table set value='updated' where id='1'";
        Fixture.SpannerMock.AddOrUpdateStatementResult(updateSql, StatementResult.CreateUpdateCount(1));

        var spannerLib = SpannerLibDictionary[libType];
        await using var pool = Pool.Create(spannerLib, ConnectionString);
        await using var connection = pool.CreateConnection();
        using var cancelledTokenSource = new CancellationTokenSource();
        cancelledTokenSource.Cancel();
        var requestOptions = new RequestOptions
        {
            TransactionTag = "dotnet_cancelled_begin_tx",
            Priority = RequestOptions.Types.Priority.High,
        };

        switch (spannerLib)
        {
            case GrpcLibSpanner { Communication: GrpcLibSpanner.CommunicationStyle.ServerStreaming }:
                var spannerException = await Assert.ThrowsAsync<SpannerException>(async () =>
                    await connection.BeginTransactionAsync(
                        new TransactionOptions(),
                        requestOptions,
                        cancelledTokenSource.Token));
                Assert.That(spannerException!.Code, Is.EqualTo(Code.Cancelled));
                break;
            case GrpcLibSpanner { Communication: GrpcLibSpanner.CommunicationStyle.BidiStreaming }:
                var rpcException = await Assert.ThrowsAsync<RpcException>(async () =>
                    await connection.BeginTransactionAsync(
                        new TransactionOptions(),
                        requestOptions,
                        cancelledTokenSource.Token));
                Assert.That(rpcException!.StatusCode, Is.EqualTo(StatusCode.Cancelled));
                break;
            case SharedLibSpanner:
                await Assert.CatchAsync<OperationCanceledException>(async () =>
                    await connection.BeginTransactionAsync(
                        new TransactionOptions(),
                        requestOptions,
                        cancelledTokenSource.Token));
                break;
            default:
                Assert.Fail($"Unexpected ISpannerLib implementation: {spannerLib.GetType().FullName}");
                break;
        }

        // Verify via the underlying SpannerLib (bypassing any cancelled bidi stream) that no transaction was started
        // on the connection and the cancelled RequestOptions were not applied.
        await spannerLib.BeginTransactionAsync(connection, new TransactionOptions());
        await using (var rows = await spannerLib.ExecuteAsync(connection, new ExecuteSqlRequest { Sql = updateSql }))
        {
            Assert.That(await rows.NextAsync(), Is.Null);
            Assert.That(rows.UpdateCount, Is.EqualTo(1));
        }
        Assert.That(await spannerLib.CommitAsync(connection), Is.Not.Null);

        var executeRequest = Fixture.SpannerMock.Requests.OfType<ExecuteSqlRequest>().Single();
        AssertEmptyRequestOptions(executeRequest.RequestOptions);
        var commitRequest = Fixture.SpannerMock.Requests.OfType<CommitRequest>().Single();
        AssertEmptyRequestOptions(commitRequest.RequestOptions);
    }
    
}