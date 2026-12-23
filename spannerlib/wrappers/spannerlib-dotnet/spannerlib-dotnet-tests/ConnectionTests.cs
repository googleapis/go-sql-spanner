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

public class ConnectionTests : AbstractMockServerTests
{
    [Test]
    public void TestCreateConnection([Values] LibType libType)
    {
        using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        using var connection = pool.CreateConnection();
        Assert.That(connection, Is.Not.Null);
        Assert.That(connection.Id, Is.GreaterThan(0));
        Assert.That(Fixture.SpannerMock.Requests.OfType<CreateSessionRequest>().Count(), Is.EqualTo(1));
    }

    [Test]
    public void TestCreateTwoConnections([Values] LibType libType)
    {
        using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        using var connection1 = pool.CreateConnection();
        using var connection2 = pool.CreateConnection();
        Assert.That(connection1, Is.Not.Null);
        Assert.That(connection2, Is.Not.Null);
        Assert.That(connection1.Id, Is.GreaterThan(0));
        Assert.That(connection2.Id, Is.GreaterThan(0));
        Assert.That(connection1.Id, Is.Not.EqualTo(connection2.Id));
        Assert.That(Fixture.SpannerMock.Requests.OfType<CreateSessionRequest>().Count(), Is.EqualTo(1));
    }

    [Test]
    public void TestWriteMutations([Values] LibType libType)
    {
        using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        using var connection = pool.CreateConnection();
        var insertMutation = new Mutation
        {
            Insert = new Mutation.Types.Write
            {
                Table = "my_table",
                Columns = { new[] { "id", "value" } },
            }
        };
        insertMutation.Insert.Values.AddRange([
            new ListValue{Values = { Value.ForString("1"), Value.ForString("One") }},
            new ListValue{Values = { Value.ForString("2"), Value.ForString("Two") }}
        ]);
        var insertOrUpdateMutation = new Mutation
        {
            InsertOrUpdate = new Mutation.Types.Write
            {
                Table = "my_table",
                Columns = { new[] { "id", "value" } },
            }
        };
        insertOrUpdateMutation.InsertOrUpdate.Values.AddRange([
            new ListValue{Values = { Value.ForString("0"), Value.ForString("Zero") }}
        ]);
        
        var response = connection.WriteMutations(new BatchWriteRequest.Types.MutationGroup
        {
            Mutations = { new []{insertMutation, insertOrUpdateMutation}}
        });
        Assert.That(response, Is.Not.Null);
        Assert.That(response.CommitTimestamp, Is.Not.Null);
        Assert.That(Fixture.SpannerMock.Requests.OfType<BeginTransactionRequest>().Count(), Is.EqualTo(1));
        Assert.That(Fixture.SpannerMock.Requests.OfType<CommitRequest>().Count(), Is.EqualTo(1));
        var commit = Fixture.SpannerMock.Requests.OfType<CommitRequest>().Single();
        Assert.That(commit, Is.Not.Null);
        Assert.That(commit.Mutations.Count, Is.EqualTo(2));
        Assert.That(commit.Mutations[0].Insert.Values.Count, Is.EqualTo(2));
        Assert.That(commit.Mutations[1].InsertOrUpdate.Values.Count, Is.EqualTo(1));
    }

    [Test]
    public async Task TestWriteMutationsAsync([Values] LibType libType)
    {
        await using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        await using var connection = pool.CreateConnection();
        var insertMutation = new Mutation
        {
            Insert = new Mutation.Types.Write
            {
                Table = "my_table",
                Columns = { new[] { "id", "value" } },
            }
        };
        insertMutation.Insert.Values.AddRange([
            new ListValue{Values = { Value.ForString("1"), Value.ForString("One") }},
            new ListValue{Values = { Value.ForString("2"), Value.ForString("Two") }}
        ]);
        var insertOrUpdateMutation = new Mutation
        {
            InsertOrUpdate = new Mutation.Types.Write
            {
                Table = "my_table",
                Columns = { new[] { "id", "value" } },
            }
        };
        insertOrUpdateMutation.InsertOrUpdate.Values.AddRange([
            new ListValue{Values = { Value.ForString("0"), Value.ForString("Zero") }}
        ]);
        
        var response = await connection.WriteMutationsAsync(new BatchWriteRequest.Types.MutationGroup
        {
            Mutations = { new []{insertMutation, insertOrUpdateMutation}}
        });
        Assert.That(response, Is.Not.Null);
        Assert.That(response.CommitTimestamp, Is.Not.Null);
        Assert.That(Fixture.SpannerMock.Requests.OfType<BeginTransactionRequest>().Count(), Is.EqualTo(1));
        Assert.That(Fixture.SpannerMock.Requests.OfType<CommitRequest>().Count(), Is.EqualTo(1));
        var commit = Fixture.SpannerMock.Requests.OfType<CommitRequest>().Single();
        Assert.That(commit, Is.Not.Null);
        Assert.That(commit.Mutations.Count, Is.EqualTo(2));
        Assert.That(commit.Mutations[0].Insert.Values.Count, Is.EqualTo(2));
        Assert.That(commit.Mutations[1].InsertOrUpdate.Values.Count, Is.EqualTo(1));
    }

    [Test]
    public void TestWriteMutationsInTransaction([Values] LibType libType)
    {
        using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        using var connection = pool.CreateConnection();
        connection.BeginTransaction(new TransactionOptions());
        
        var insertMutation = new Mutation
        {
            Insert = new Mutation.Types.Write
            {
                Table = "my_table",
                Columns = { new[] { "id", "value" } },
            }
        };
        insertMutation.Insert.Values.AddRange([
            new ListValue{Values = { Value.ForString("1"), Value.ForString("One") }}
        ]);
        var response = connection.WriteMutations(new BatchWriteRequest.Types.MutationGroup
        {
            Mutations = { new []{insertMutation}}
        });
        // The response should be null, as the mutations are only buffered in the current transaction.
        Assert.That(response, Is.Null);
        // Committing the transaction should send the mutations to Spanner.
        response = connection.Commit();
        Assert.That(response, Is.Not.Null);
        
        Assert.That(Fixture.SpannerMock.Requests.OfType<BeginTransactionRequest>().Count(), Is.EqualTo(1));
        Assert.That(Fixture.SpannerMock.Requests.OfType<CommitRequest>().Count(), Is.EqualTo(1));
        var commit = Fixture.SpannerMock.Requests.OfType<CommitRequest>().Single();
        Assert.That(commit, Is.Not.Null);
        Assert.That(commit.Mutations.Count, Is.EqualTo(1));
        Assert.That(commit.Mutations[0].Insert.Values.Count, Is.EqualTo(1));
    }

    [Test]
    public void TestWriteMutationsInReadOnlyTransaction([Values] LibType libType)
    {
        using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        using var connection = pool.CreateConnection();
        connection.BeginTransaction(new TransactionOptions{ReadOnly = new TransactionOptions.Types.ReadOnly()});
        
        var insertMutation = new Mutation
        {
            Insert = new Mutation.Types.Write
            {
                Table = "my_table",
                Columns = { new[] { "id", "value" } },
            }
        };
        insertMutation.Insert.Values.AddRange([
            new ListValue{Values = { Value.ForString("1"), Value.ForString("One") }}
        ]);
        var exception = Assert.Throws<SpannerException>((Action)(() => connection.WriteMutations(
            new BatchWriteRequest.Types.MutationGroup
            {
                Mutations = { new[] { insertMutation } }
            })));
        Assert.That(exception.Code, Is.EqualTo(Code.FailedPrecondition));
    }

    private static BatchWriteRequest.Types.MutationGroup CreateInsertMutationGroup()
    {
        var insertMutation = new Mutation
        {
            Insert = new Mutation.Types.Write
            {
                Table = "my_table",
                Columns = { new[] { "id", "value" } },
            }
        };
        insertMutation.Insert.Values.AddRange([
            new ListValue { Values = { Value.ForString("1"), Value.ForString("One") } }
        ]);
        return new BatchWriteRequest.Types.MutationGroup
        {
            Mutations = { new[] { insertMutation } }
        };
    }

    private static void AssertEmptyRequestOptions(RequestOptions? requestOptions)
    {
        Assert.That(requestOptions?.RequestTag ?? "", Is.Empty);
        Assert.That(requestOptions?.TransactionTag ?? "", Is.Empty);
        Assert.That(
            requestOptions?.Priority ?? RequestOptions.Types.Priority.Unspecified,
            Is.EqualTo(RequestOptions.Types.Priority.Unspecified));
    }

    private static async Task<CommitResponse?> WriteMutationsWithModeAsync(
        Connection connection,
        BatchWriteRequest.Types.MutationGroup mutationGroup,
        RequestOptions? requestOptions,
        bool useAsync,
        CancellationToken cancellationToken = default)
    {
        return useAsync
            ? await connection.WriteMutationsAsync(mutationGroup, requestOptions, cancellationToken)
            : connection.WriteMutations(mutationGroup, requestOptions);
    }

    private async Task AssertSubsequentStatementHasNoRequestOptionsLeakAsync(
        Connection connection,
        string insertSql,
        int previousExecuteCount,
        int previousCommitCount,
        bool useAsync)
    {
        if (useAsync)
        {
            await using var rows = await connection.ExecuteAsync(new ExecuteSqlRequest { Sql = insertSql });
            Assert.That(rows.UpdateCount, Is.EqualTo(1));
        }
        else
        {
            using var rows = connection.Execute(new ExecuteSqlRequest { Sql = insertSql });
            Assert.That(rows.UpdateCount, Is.EqualTo(1));
        }

        var executeRequests = Fixture.SpannerMock.Requests.OfType<ExecuteSqlRequest>().ToList();
        Assert.That(executeRequests, Has.Count.EqualTo(previousExecuteCount + 1));
        AssertEmptyRequestOptions(executeRequests[previousExecuteCount].RequestOptions);

        var commitRequests = Fixture.SpannerMock.Requests.OfType<CommitRequest>().ToList();
        Assert.That(commitRequests, Has.Count.EqualTo(previousCommitCount + 1));
        AssertEmptyRequestOptions(commitRequests[previousCommitCount].RequestOptions);
    }

    [Test]
    public async Task TestWriteMutationsWithRequestOptions(
        [Values] LibType libType,
        [Values("dotnet_mut_tx'\\;--", "null", "default")] string transactionTag,
        [Values] bool useAsync)
    {
        var insertSql = "insert into my_table (id, value) values ('2', 'Two')";
        Fixture.SpannerMock.AddOrUpdateStatementResult(insertSql, StatementResult.CreateUpdateCount(1));

        await using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        await using var connection = pool.CreateConnection();
        using var cancellationTokenSource = new CancellationTokenSource();
        var requestOptions = new RequestOptions
        {
            TransactionTag = transactionTag,
            Priority = RequestOptions.Types.Priority.Low,
        };

        var commitResponse = await WriteMutationsWithModeAsync(
            connection, CreateInsertMutationGroup(), requestOptions, useAsync, cancellationTokenSource.Token);
        Assert.That(commitResponse, Is.Not.Null);
        Assert.That(commitResponse.CommitTimestamp, Is.Not.Null);

        var commitRequests = Fixture.SpannerMock.Requests.OfType<CommitRequest>().ToList();
        Assert.That(commitRequests, Has.Count.EqualTo(1));
        Assert.That(commitRequests[0].Mutations, Has.Count.EqualTo(1));
        Assert.That(commitRequests[0].Mutations[0].Insert.Values, Has.Count.EqualTo(1));
        Assert.That(commitRequests[0].RequestOptions?.TransactionTag, Is.EqualTo(transactionTag));
        Assert.That(commitRequests[0].RequestOptions?.Priority, Is.EqualTo(RequestOptions.Types.Priority.Low));

        await AssertSubsequentStatementHasNoRequestOptionsLeakAsync(
            connection, insertSql, previousExecuteCount: 0, previousCommitCount: 1, useAsync);

        var subsequentResponse = await WriteMutationsWithModeAsync(
            connection, CreateInsertMutationGroup(), requestOptions: null, useAsync);
        Assert.That(subsequentResponse, Is.Not.Null);
        var allCommitRequests = Fixture.SpannerMock.Requests.OfType<CommitRequest>().ToList();
        Assert.That(allCommitRequests, Has.Count.EqualTo(3));
        AssertEmptyRequestOptions(allCommitRequests[2].RequestOptions);
    }

    [Test]
    public async Task TestWriteMutationsWithPartialRequestOptions([Values] LibType libType, [Values] bool useAsync)
    {
        var insertSql = "insert into my_table (id, value) values ('2', 'Two')";
        Fixture.SpannerMock.AddOrUpdateStatementResult(insertSql, StatementResult.CreateUpdateCount(1));

        await using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        await using var connection = pool.CreateConnection();

        var tagOnlyResponse = await WriteMutationsWithModeAsync(
            connection,
            CreateInsertMutationGroup(),
            new RequestOptions { TransactionTag = "tag_only_mut" },
            useAsync);
        Assert.That(tagOnlyResponse, Is.Not.Null);

        var priorityOnlyResponse = await WriteMutationsWithModeAsync(
            connection,
            CreateInsertMutationGroup(),
            new RequestOptions { Priority = RequestOptions.Types.Priority.Medium },
            useAsync);
        Assert.That(priorityOnlyResponse, Is.Not.Null);

        var requestTagIgnoredResponse = await WriteMutationsWithModeAsync(
            connection,
            CreateInsertMutationGroup(),
            new RequestOptions { RequestTag = "ignored_req_tag", TransactionTag = "with_req_tag" },
            useAsync);
        Assert.That(requestTagIgnoredResponse, Is.Not.Null);

        var commitRequests = Fixture.SpannerMock.Requests.OfType<CommitRequest>().ToList();
        Assert.That(commitRequests, Has.Count.EqualTo(3));

        Assert.That(commitRequests[0].RequestOptions?.RequestTag ?? "", Is.Empty);
        Assert.That(commitRequests[0].RequestOptions?.TransactionTag, Is.EqualTo("tag_only_mut"));
        Assert.That(
            commitRequests[0].RequestOptions?.Priority ?? RequestOptions.Types.Priority.Unspecified,
            Is.EqualTo(RequestOptions.Types.Priority.Unspecified));

        Assert.That(commitRequests[1].RequestOptions?.RequestTag ?? "", Is.Empty);
        Assert.That(commitRequests[1].RequestOptions?.TransactionTag ?? "", Is.Empty);
        Assert.That(commitRequests[1].RequestOptions?.Priority, Is.EqualTo(RequestOptions.Types.Priority.Medium));

        Assert.That(commitRequests[2].RequestOptions?.RequestTag ?? "", Is.Empty);
        Assert.That(commitRequests[2].RequestOptions?.TransactionTag, Is.EqualTo("with_req_tag"));
        Assert.That(
            commitRequests[2].RequestOptions?.Priority ?? RequestOptions.Types.Priority.Unspecified,
            Is.EqualTo(RequestOptions.Types.Priority.Unspecified));

        await AssertSubsequentStatementHasNoRequestOptionsLeakAsync(
            connection, insertSql, previousExecuteCount: 0, previousCommitCount: 3, useAsync);
    }

    [Test]
    public async Task TestWriteMutationsWithRequestOptionsStandaloneErrorNoLeak(
        [Values] LibType libType,
        [Values] bool useAsync)
    {
        var insertSql = "insert into my_table (id, value) values ('2', 'Two')";
        Fixture.SpannerMock.AddOrUpdateStatementResult(insertSql, StatementResult.CreateUpdateCount(1));
        Fixture.SpannerMock.AddOrUpdateExecutionTime(
            nameof(Fixture.SpannerMock.Commit),
            ExecutionTime.CreateException(StatusCode.FailedPrecondition, "Invalid mutations"));

        await using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        await using var connection = pool.CreateConnection();
        var exception = await Assert.ThrowsAsync<SpannerException>(async () => await WriteMutationsWithModeAsync(
            connection,
            CreateInsertMutationGroup(),
            new RequestOptions
            {
                TransactionTag = "dotnet_err_mut_tx",
                Priority = RequestOptions.Types.Priority.High,
            },
            useAsync));
        Assert.That(exception!.Code, Is.EqualTo(Code.FailedPrecondition));

        var failedCommitRequests = Fixture.SpannerMock.Requests.OfType<CommitRequest>().ToList();
        Assert.That(failedCommitRequests, Has.Count.EqualTo(1));
        Assert.That(failedCommitRequests[0].RequestOptions?.TransactionTag, Is.EqualTo("dotnet_err_mut_tx"));
        Assert.That(failedCommitRequests[0].RequestOptions?.Priority, Is.EqualTo(RequestOptions.Types.Priority.High));

        Fixture.SpannerMock.RemoveExecutionTime(nameof(Fixture.SpannerMock.Commit));
        await AssertSubsequentStatementHasNoRequestOptionsLeakAsync(
            connection, insertSql, previousExecuteCount: 0, previousCommitCount: 1, useAsync);
    }

    [Test]
    public async Task TestWriteMutationsInTransactionWithRequestOptionsAndAbortRetry(
        [Values] LibType libType,
        [Values] bool useAsync)
    {
        var insertSql = "insert into my_table (id, value) values ('2', 'Two')";
        Fixture.SpannerMock.AddOrUpdateStatementResult(insertSql, StatementResult.CreateUpdateCount(1));

        await using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        await using var connection = pool.CreateConnection();
        if (useAsync)
        {
            await connection.BeginTransactionAsync(new TransactionOptions());
        }
        else
        {
            connection.BeginTransaction(new TransactionOptions());
        }

        var bufferedResponse = await WriteMutationsWithModeAsync(
            connection,
            CreateInsertMutationGroup(),
            new RequestOptions
            {
                TransactionTag = "dotnet_tx_mut",
                Priority = RequestOptions.Types.Priority.High,
            },
            useAsync);
        Assert.That(bufferedResponse, Is.Null);

        Fixture.SpannerMock.AbortNextStatement();
        var commitResponse = useAsync ? await connection.CommitAsync() : connection.Commit();
        Assert.That(commitResponse, Is.Not.Null);
        Assert.That(commitResponse.CommitTimestamp, Is.Not.Null);

        var beginTransactionRequests = Fixture.SpannerMock.Requests.OfType<BeginTransactionRequest>().ToList();
        Assert.That(beginTransactionRequests, Has.Count.EqualTo(2));
        foreach (var beginTransactionRequest in beginTransactionRequests)
        {
            Assert.That(beginTransactionRequest.RequestOptions?.TransactionTag, Is.EqualTo("dotnet_tx_mut"));
        }

        var commitRequests = Fixture.SpannerMock.Requests.OfType<CommitRequest>().ToList();
        Assert.That(commitRequests, Has.Count.EqualTo(2));
        foreach (var commitRequest in commitRequests)
        {
            Assert.That(commitRequest.RequestOptions?.TransactionTag, Is.EqualTo("dotnet_tx_mut"));
            Assert.That(commitRequest.RequestOptions?.Priority, Is.EqualTo(RequestOptions.Types.Priority.High));
            Assert.That(commitRequest.Mutations, Has.Count.EqualTo(1));
            Assert.That(commitRequest.Mutations[0].Insert.Values, Has.Count.EqualTo(1));
        }

        await AssertSubsequentStatementHasNoRequestOptionsLeakAsync(
            connection, insertSql, previousExecuteCount: 0, previousCommitCount: 2, useAsync);
    }

    [Test]
    public async Task TestWriteMutationsInStartedTransactionWithRequestOptionsNoLeak(
        [Values] LibType libType,
        [Values] bool useAsync)
    {
        var insertSql = "insert into my_table (id, value) values ('2', 'Two')";
        Fixture.SpannerMock.AddOrUpdateStatementResult(insertSql, StatementResult.CreateUpdateCount(1));

        await using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        await using var connection = pool.CreateConnection();
        if (useAsync)
        {
            await connection.BeginTransactionAsync(new TransactionOptions());
            await using var rows = await connection.ExecuteAsync(new ExecuteSqlRequest
            {
                Sql = insertSql,
                RequestOptions = new RequestOptions { TransactionTag = "first_statement_tx" },
            });
            Assert.That(rows.UpdateCount, Is.EqualTo(1));
        }
        else
        {
            connection.BeginTransaction(new TransactionOptions());
            using var rows = connection.Execute(new ExecuteSqlRequest
            {
                Sql = insertSql,
                RequestOptions = new RequestOptions { TransactionTag = "first_statement_tx" },
            });
            Assert.That(rows.UpdateCount, Is.EqualTo(1));
        }

        var bufferedResponse = await WriteMutationsWithModeAsync(
            connection,
            CreateInsertMutationGroup(),
            new RequestOptions
            {
                TransactionTag = "late_mut_tx",
                Priority = RequestOptions.Types.Priority.High,
            },
            useAsync);
        Assert.That(bufferedResponse, Is.Null);

        var commitResponse = useAsync ? await connection.CommitAsync() : connection.Commit();
        Assert.That(commitResponse, Is.Not.Null);
        Assert.That(commitResponse.CommitTimestamp, Is.Not.Null);

        var commitRequests = Fixture.SpannerMock.Requests.OfType<CommitRequest>().ToList();
        Assert.That(commitRequests, Has.Count.EqualTo(1));
        Assert.That(commitRequests[0].Mutations, Has.Count.EqualTo(1));
        Assert.That(commitRequests[0].RequestOptions?.TransactionTag, Is.EqualTo("first_statement_tx"));
        Assert.That(
            commitRequests[0].RequestOptions?.Priority ?? RequestOptions.Types.Priority.Unspecified,
            Is.EqualTo(RequestOptions.Types.Priority.Unspecified));

        await AssertSubsequentStatementHasNoRequestOptionsLeakAsync(
            connection, insertSql, previousExecuteCount: 1, previousCommitCount: 1, useAsync);
    }

    [Test]
    public async Task TestWriteMutationsInTransactionRollbackWithRequestOptionsNoLeak(
        [Values] LibType libType,
        [Values] bool useAsync)
    {
        var insertSql = "insert into my_table (id, value) values ('2', 'Two')";
        Fixture.SpannerMock.AddOrUpdateStatementResult(insertSql, StatementResult.CreateUpdateCount(1));

        await using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        await using var connection = pool.CreateConnection();
        if (useAsync)
        {
            await connection.BeginTransactionAsync(new TransactionOptions());
        }
        else
        {
            connection.BeginTransaction(new TransactionOptions());
        }

        var bufferedResponse = await WriteMutationsWithModeAsync(
            connection,
            CreateInsertMutationGroup(),
            new RequestOptions
            {
                TransactionTag = "dotnet_rb_mut_tx",
                Priority = RequestOptions.Types.Priority.High,
            },
            useAsync);
        Assert.That(bufferedResponse, Is.Null);

        if (useAsync)
        {
            await connection.RollbackAsync();
        }
        else
        {
            connection.Rollback();
        }
        Assert.That(Fixture.SpannerMock.Requests.OfType<CommitRequest>(), Is.Empty);

        await AssertSubsequentStatementHasNoRequestOptionsLeakAsync(
            connection, insertSql, previousExecuteCount: 0, previousCommitCount: 0, useAsync);
    }

    [Test]
    public async Task TestWriteMutationsInReadOnlyTransactionWithRequestOptionsNoLeak(
        [Values] LibType libType,
        [Values] bool useAsync)
    {
        var insertSql = "insert into my_table (id, value) values ('2', 'Two')";
        Fixture.SpannerMock.AddOrUpdateStatementResult(insertSql, StatementResult.CreateUpdateCount(1));

        await using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        await using var connection = pool.CreateConnection();
        var readOnlyOptions = new TransactionOptions { ReadOnly = new TransactionOptions.Types.ReadOnly() };
        if (useAsync)
        {
            await connection.BeginTransactionAsync(readOnlyOptions);
        }
        else
        {
            connection.BeginTransaction(readOnlyOptions);
        }

        var exception = await Assert.ThrowsAsync<SpannerException>(async () => await WriteMutationsWithModeAsync(
            connection,
            CreateInsertMutationGroup(),
            new RequestOptions
            {
                TransactionTag = "dotnet_ro_mut_tx",
                Priority = RequestOptions.Types.Priority.High,
            },
            useAsync));
        Assert.That(exception!.Code, Is.EqualTo(Code.FailedPrecondition));

        if (useAsync)
        {
            await connection.CommitAsync();
        }
        else
        {
            connection.Commit();
        }

        await AssertSubsequentStatementHasNoRequestOptionsLeakAsync(
            connection, insertSql, previousExecuteCount: 0, previousCommitCount: 0, useAsync);
    }

    [Test]
    public async Task TestWriteMutationsWithNullAndEmptyRequestOptions(
        [Values] LibType libType,
        [Values] bool useTransaction,
        [Values] bool useEmptyOptions,
        [Values] bool useAsync)
    {
        await using var pool = Pool.Create(SpannerLibDictionary[libType], ConnectionString);
        await using var connection = pool.CreateConnection();
        var requestOptions = useEmptyOptions ? new RequestOptions() : null;
        if (useTransaction)
        {
            if (useAsync)
            {
                await connection.BeginTransactionAsync(new TransactionOptions());
            }
            else
            {
                connection.BeginTransaction(new TransactionOptions());
            }
        }

        var response = await WriteMutationsWithModeAsync(
            connection, CreateInsertMutationGroup(), requestOptions, useAsync);
        if (useTransaction)
        {
            Assert.That(response, Is.Null);
            response = useAsync ? await connection.CommitAsync() : connection.Commit();
        }

        Assert.That(response, Is.Not.Null);
        Assert.That(response.CommitTimestamp, Is.Not.Null);
        var commitRequest = Fixture.SpannerMock.Requests.OfType<CommitRequest>().Single();
        Assert.That(commitRequest.Mutations, Has.Count.EqualTo(1));
        AssertEmptyRequestOptions(commitRequest.RequestOptions);
    }

    [Test]
    public async Task TestWriteMutationsAsyncWithCancelledToken([Values] LibType libType)
    {
        var spannerLib = SpannerLibDictionary[libType];
        await using var pool = Pool.Create(spannerLib, ConnectionString);
        await using var connection = pool.CreateConnection();
        using var cancelledTokenSource = new CancellationTokenSource();
        cancelledTokenSource.Cancel();
        var requestOptions = new RequestOptions
        {
            TransactionTag = "dotnet_cancelled_mut_tx",
            Priority = RequestOptions.Types.Priority.High,
        };

        switch (spannerLib)
        {
            case GrpcLibSpanner { Communication: GrpcLibSpanner.CommunicationStyle.ServerStreaming }:
                var spannerException = await Assert.ThrowsAsync<SpannerException>(async () =>
                    await connection.WriteMutationsAsync(
                        CreateInsertMutationGroup(),
                        requestOptions,
                        cancelledTokenSource.Token));
                Assert.That(spannerException!.Code, Is.EqualTo(Code.Cancelled));
                break;
            case GrpcLibSpanner { Communication: GrpcLibSpanner.CommunicationStyle.BidiStreaming }:
                var rpcException = await Assert.ThrowsAsync<RpcException>(async () =>
                    await connection.WriteMutationsAsync(
                        CreateInsertMutationGroup(),
                        requestOptions,
                        cancelledTokenSource.Token));
                Assert.That(rpcException!.StatusCode, Is.EqualTo(StatusCode.Cancelled));
                break;
            case SharedLibSpanner:
                await Assert.CatchAsync<OperationCanceledException>(async () =>
                    await connection.WriteMutationsAsync(
                        CreateInsertMutationGroup(),
                        requestOptions,
                        cancelledTokenSource.Token));
                break;
            default:
                Assert.Fail($"Unexpected ISpannerLib implementation: {spannerLib.GetType().FullName}");
                break;
        }

        Assert.That(Fixture.SpannerMock.Requests.OfType<CommitRequest>(), Is.Empty);
    }

    private class TestLibObject : Google.Cloud.SpannerLib.AbstractLibObject
    {
        public bool CloseLibObjectCalled { get; private set; }

        public TestLibObject(long id) : base(null!, id)
        {
        }

        public void CallDispose(bool disposing)
        {
            Dispose(disposing);
        }

        protected override void CloseLibObject()
        {
            CloseLibObjectCalled = true;
        }
    }

    [Test]
    public void Finalizer_DoesNotCallCloseLibObject()
    {
        var testObj = new TestLibObject(id: 42);

        testObj.CallDispose(disposing: false);

        Assert.That(testObj.CloseLibObjectCalled, Is.False);
    }

    [Test]
    public void Dispose_CallsCloseLibObject()
    {
        var testObj = new TestLibObject(id: 42);

        testObj.CallDispose(disposing: true);

        Assert.That(testObj.CloseLibObjectCalled, Is.True);
    }
}