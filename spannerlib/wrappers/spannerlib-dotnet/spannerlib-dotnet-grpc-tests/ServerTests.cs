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

using System.Net;
using System.Net.Http;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.RegularExpressions;
using Google.Cloud.Spanner.V1;
using Google.Cloud.SpannerLib.V1;
using GrpcMetadata = global::Grpc.Core.Metadata;
using GrpcChannel = global::Grpc.Net.Client.GrpcChannel;
using GrpcChannelOptions = global::Grpc.Net.Client.GrpcChannelOptions;
using GrpcStatusCode = global::Grpc.Core.StatusCode;
using RpcException = global::Grpc.Core.RpcException;

namespace Google.Cloud.SpannerLib.Grpc;

public class Tests
{
    private const string BaseExecutableName = "spannerlib_grpc_server";

    private Server _server = null!;
    
    [SetUp]
    public void Setup()
    {
        _server = new Server();
    }

    [TearDown]
    public void TearDown()
    {
        _server.Dispose();
    }

    [Test]
    public async Task TestStartStop()
    {
        Assert.That(_server.IsRunning, Is.False);
        var file = _server.Start();
        Assert.That(_server.IsRunning, Is.True);
        AssertValidAuthToken(_server.AuthToken);
        if (!OperatingSystem.IsWindows())
        {
            var directory = Path.GetDirectoryName(file)!;
            var directoryMode = File.GetUnixFileMode(directory);
            Assert.That(directoryMode, Is.EqualTo(UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute));
            var socketMode = File.GetUnixFileMode(file);
            Assert.That(socketMode, Is.EqualTo(UnixFileMode.UserRead | UnixFileMode.UserWrite));
        }

        await AssertTransportAuthChecksAsync(token => GrpcLibSpanner.ForUnixSocket(file, token), _server.AuthToken!);

        _server.Stop();
        Assert.That(_server.IsRunning, Is.False);
        Assert.That(_server.AuthToken, Is.Null);
        Assert.That(File.Exists(file), Is.False);
        Assert.That(Directory.Exists(Path.GetDirectoryName(file)!), Is.False);
    }

    [Test]
    [NonParallelizable]
    public void TestStartStop_UnixSocketWithNonAsciiTempDirectory()
    {
        var previousTmp = Environment.GetEnvironmentVariable("TMP");
        var previousTemp = Environment.GetEnvironmentVariable("TEMP");
        var previousTmpDir = Environment.GetEnvironmentVariable("TMPDIR");
        // Keep the directory name short so the full Unix socket path stays below OS sun_path limits (104/108 bytes).
        var nonAsciiDirectoryName = $"sl-ø-{Guid.NewGuid().ToString("N").Substring(0, 6)}";
        var nonAsciiTempDirectory = Path.Combine(Path.GetTempPath(), nonAsciiDirectoryName);
        Directory.CreateDirectory(nonAsciiTempDirectory);
        try
        {
            if (OperatingSystem.IsWindows())
            {
                Environment.SetEnvironmentVariable("TMP", nonAsciiTempDirectory);
                Environment.SetEnvironmentVariable("TEMP", nonAsciiTempDirectory);
            }
            else
            {
                Environment.SetEnvironmentVariable("TMPDIR", nonAsciiTempDirectory);
            }

            var (socketPath, authToken) = _server.StartWithAuth(Server.AddressType.UnixDomainSocket);
            Assert.That(socketPath, Does.Contain(nonAsciiDirectoryName));
            Assert.That(IsPathWithinDirectory(socketPath, nonAsciiTempDirectory), Is.True, $"Unexpected socket path: {socketPath}");
            Assert.That(File.Exists(socketPath), Is.True, $"Decoded socket path does not exist: {socketPath}");

            using (var channel = GrpcLibSpanner.ForUnixSocket(socketPath, authToken))
            {
                var client = new V1.SpannerLib.SpannerLibClient(channel);
                Assert.That(client.Info(new InfoRequest()), Is.Not.Null);
            }

            _server.Stop();
            Assert.That(_server.IsRunning, Is.False);
            Assert.That(File.Exists(socketPath), Is.False);
            Assert.That(Directory.Exists(Path.GetDirectoryName(socketPath)!), Is.False);
        }
        finally
        {
            _server.Stop();
            Environment.SetEnvironmentVariable("TMP", previousTmp);
            Environment.SetEnvironmentVariable("TEMP", previousTemp);
            Environment.SetEnvironmentVariable("TMPDIR", previousTmpDir);
            DeleteDirectoryIfExists(nonAsciiTempDirectory);
        }
    }

    [Test]
    public async Task TestStartStop_TcpRequiresAuthentication()
    {
        var address = _server.Start(Server.AddressType.Tcp);
        Assert.That(_server.IsRunning, Is.True);
        AssertValidAuthToken(_server.AuthToken);

        var colonIndex = address.LastIndexOf(':');
        Assert.That(colonIndex, Is.GreaterThan(0));
        var host = address.Substring(0, colonIndex).Trim('[', ']');
        Assert.That(IPAddress.IsLoopback(IPAddress.Parse(host)), Is.True, $"Expected loopback address, got: {address}");

        await AssertTransportAuthChecksAsync(token => GrpcLibSpanner.ForTcpSocket(address, token), _server.AuthToken!);
        using (var oneArgTcpChannel = GrpcLibSpanner.ForTcpSocket(address))
        {
            await AssertUnauthenticatedClientAsync(oneArgTcpChannel);
        }

        var firstToken = _server.AuthToken!;
        _server.Stop();
        Assert.That(_server.IsRunning, Is.False);
        Assert.That(_server.AuthToken, Is.Null);

        var secondAddress = _server.Start(Server.AddressType.Tcp);
        AssertValidAuthToken(_server.AuthToken);
        Assert.That(_server.AuthToken, Is.Not.EqualTo(firstToken));

        using var staleTokenChannel = GrpcLibSpanner.ForTcpSocket(secondAddress, firstToken);
        await AssertUnauthenticatedClientAsync(staleTokenChannel);
    }

    [Test]
    [NonParallelizable]
    public void TestStartStop_BypassesHttpProxy()
    {
        var previousProxy = HttpClient.DefaultProxy;
        try
        {
            HttpClient.DefaultProxy = new WebProxy("http://127.0.0.1:1");

            var tcpAddress = _server.Start(Server.AddressType.Tcp);
            using (var proxiedChannel = GrpcChannel.ForAddress($"http://{tcpAddress}", new GrpcChannelOptions
            {
                HttpHandler = new SocketsHttpHandler { UseProxy = true },
                DisposeHttpClient = true,
            }))
            {
                var proxiedClient = new V1.SpannerLib.SpannerLibClient(proxiedChannel);
                var proxyException = Assert.Throws<RpcException>(() => proxiedClient.Info(new InfoRequest()))!;
                Assert.That(proxyException.StatusCode, Is.AnyOf(GrpcStatusCode.Unavailable, GrpcStatusCode.Internal));
            }
            using (var tcpChannel = GrpcLibSpanner.ForTcpSocket(tcpAddress, _server.AuthToken))
            {
                var tcpClient = new V1.SpannerLib.SpannerLibClient(tcpChannel);
                Assert.That(tcpClient.Info(new InfoRequest()), Is.Not.Null);
            }
            _server.Stop();

            var socketPath = _server.Start(Server.AddressType.UnixDomainSocket);
            using (var unixChannel = GrpcLibSpanner.ForUnixSocket(socketPath, _server.AuthToken))
            {
                var unixClient = new V1.SpannerLib.SpannerLibClient(unixChannel);
                Assert.That(unixClient.Info(new InfoRequest()), Is.Not.Null);
            }
        }
        finally
        {
            HttpClient.DefaultProxy = previousProxy;
        }
    }

    [Test]
    public void TestStart_InvalidAddressTypeThrowsArgumentOutOfRangeException()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => _server.Start((Server.AddressType)99));
        Assert.That(_server.IsRunning, Is.False);
        Assert.That(_server.AuthToken, Is.Null);
    }

    [Test]
    public void TestStartWithAuth_ReturnsAtomicAddressAndToken()
    {
        var (address, authToken) = _server.StartWithAuth(Server.AddressType.Tcp);
        Assert.That(address, Is.Not.Null.And.Not.Empty);
        AssertValidAuthToken(authToken);
        Assert.That(_server.AuthToken, Is.EqualTo(authToken));
        using var channel = GrpcLibSpanner.ForTcpSocket(address, authToken);
        var client = new V1.SpannerLib.SpannerLibClient(channel);
        Assert.That(client.Info(new InfoRequest()), Is.Not.Null);
    }

    [Test]
    [TestCase("192.0.2.1:50051")]
    [TestCase("127.0.0.1@192.0.2.1:50051")]
    [TestCase("example.com:50051")]
    [TestCase("[[::1]]:50051")]
    public void TestForTcpSocket_WithAuthToken_RejectsNonLoopbackAndMalformedTargets(string address)
    {
        Assert.Throws<InvalidOperationException>(() => GrpcLibSpanner.ForTcpSocket(address, "0123456789abcdef0123456789abcdef"));
    }

    [Test]
    public void TestForTcpSocket_WithoutAuthToken_AllowsExternalHostChannel()
    {
        using var channel = GrpcLibSpanner.ForTcpSocket("192.0.2.1:50051");
        Assert.That(channel.Target, Is.EqualTo("192.0.2.1:50051"));
    }

    [Test]
    [TestCase("127.0.0.1:50051")]
    [TestCase("127.0.1.2:65535")]
    [TestCase("127.255.255.254:1")]
    [TestCase("[::1]:50051")]
    [TestCase("[0:0:0:0:0:0:0:1]:8080")]
    [TestCase("[::ffff:127.0.0.1]:50051")]
    public void TestValidateLoopbackAddress_AllowsValidLiteralLoopback(string address)
    {
        Assert.DoesNotThrow(() => Server.ValidateLoopbackAddress(address));
    }

    [Test]
    [TestCase(null)]
    [TestCase("")]
    [TestCase("127.0.0.1")]
    [TestCase("127.0.0.1:")]
    [TestCase(":50051")]
    [TestCase("127.0.0.1:0")]
    [TestCase("127.0.0.1:00")]
    [TestCase("127.0.0.1:080")]
    [TestCase("127.0.0.1:65536")]
    [TestCase("127.0.0.1:+80")]
    [TestCase("127.0.0.1:-1")]
    [TestCase("127.0.0.1:abc")]
    [TestCase("localhost:50051")]
    [TestCase("127.1:50051")]
    [TestCase("0177.0.0.1:50051")]
    [TestCase("2130706433:50051")]
    [TestCase("127.00.0.1:50051")]
    [TestCase("127.0.0.256:50051")]
    [TestCase("0.0.0.0:50051")]
    [TestCase("192.0.2.1:50051")]
    [TestCase("::1:50051")]
    [TestCase("[::1:50051")]
    [TestCase("::1]:50051")]
    [TestCase("[[::1]]:50051")]
    [TestCase("[::1]]:50051")]
    [TestCase("[]:50051")]
    [TestCase("[127.0.0.1]:50051")]
    [TestCase("[::1%lo0]:50051")]
    [TestCase("[2001:db8::1]:50051")]
    [TestCase("[::]:50051")]
    [TestCase("[::127.0.0.1]:50051")]
    [TestCase("[::ffff:192.0.2.1]:50051")]
    [TestCase("[::ffff:0127.0.0.1]:50051")]
    [TestCase("[::ffff:0177.0.0.1]:50051")]
    [TestCase("[::ffff:127.00.0.1]:50051")]
    [TestCase("127.0.0.1@192.0.2.1:50051")]
    [TestCase("127.0.0.1/path:50051")]
    [TestCase("127.0.0.1?x=1:50051")]
    [TestCase("127.0.0.1#frag:50051")]
    [TestCase(" 127.0.0.1:50051")]
    [TestCase("127.0.0.1:50051\n")]
    public void TestValidateLoopbackAddress_RejectsInvalidOrNonLoopback(string? address)
    {
        Assert.Throws<InvalidOperationException>(() => Server.ValidateLoopbackAddress(address));
    }

    [Test]
    public async Task TestServerLifecycleErrorsAndRestart()
    {
        var firstSocket = _server.Start();
        var firstToken = _server.AuthToken;
        AssertValidAuthToken(firstToken);
        using (var oneArgUnixChannel = GrpcLibSpanner.ForUnixSocket(firstSocket))
        {
            await AssertUnauthenticatedClientAsync(oneArgUnixChannel);
        }
        Assert.Throws<InvalidOperationException>(() => _server.Start());
        _server.Stop();
        _server.Stop();
        Assert.That(_server.IsRunning, Is.False);
        Assert.That(_server.AuthToken, Is.Null);

        var secondSocket = _server.Start();
        Assert.That(secondSocket, Is.Not.EqualTo(firstSocket));
        AssertValidAuthToken(_server.AuthToken);
        Assert.That(_server.AuthToken, Is.Not.EqualTo(firstToken));

        using var oldTokenChannel = GrpcLibSpanner.ForUnixSocket(secondSocket, firstToken);
        await AssertUnauthenticatedClientAsync(oldTokenChannel);

        using var channel = GrpcLibSpanner.ForUnixSocket(secondSocket, _server.AuthToken);
        var client = new V1.SpannerLib.SpannerLibClient(channel);
        Assert.That(client.Info(new InfoRequest()), Is.Not.Null);

        _server.Dispose();
        Assert.That(_server.IsRunning, Is.False);
        Assert.That(_server.AuthToken, Is.Null);
        Assert.That(File.Exists(secondSocket), Is.False);
        Assert.That(Directory.Exists(Path.GetDirectoryName(secondSocket)!), Is.False);
        Assert.DoesNotThrow(() => _server.Stop());
        Assert.Throws<ObjectDisposedException>(() => _server.Start());
    }

    private static void AssertValidAuthToken(string? authToken)
    {
        Assert.That(authToken, Is.Not.Null);
        Assert.That(Regex.IsMatch(authToken!, @"\A[A-Za-z0-9_-]{43}\z"), Is.True, $"Unexpected token format: {authToken}");
    }

    private static async Task AssertTransportAuthChecksAsync(Func<string?, GrpcChannel> createChannel, string validToken)
    {
        using (var authenticatedChannel = createChannel(validToken))
        {
            var client = new V1.SpannerLib.SpannerLibClient(authenticatedChannel);
            Assert.That(client.Info(new InfoRequest()), Is.Not.Null);
        }

        Assert.Throws<FormatException>(() => createChannel("bad\r\ntoken"));

        var firstCharMutated = (validToken[0] == 'a' ? 'b' : 'a') + validToken.Substring(1);
        var lastCharMutated = validToken.Substring(0, validToken.Length - 1) + (validToken[^1] == 'a' ? 'b' : 'a');
        var rejectedTokens = new[]
        {
            null,
            string.Empty,
            "   ",
            "wrong-token-value-123456",
            firstCharMutated,
            lastCharMutated,
            validToken.Substring(0, validToken.Length - 1),
            validToken + "x",
        };
        foreach (var token in rejectedTokens)
        {
            using var channel = createChannel(token);
            await AssertUnauthenticatedClientAsync(channel);
        }

        // Verify wrong/lowercase scheme headers and malformed/duplicate headers are rejected even with the real token.
        // Use a fresh channel per case because repeated InTapHandle early aborts on one connection do not reset
        // grpc-go's keepalive ping-strike counter against SocketsHttpHandler's automatic HTTP/2 RTT pings.
        var rejectedMetadataCases = new[]
        {
            new GrpcMetadata { { "authorization", string.Empty } },
            new GrpcMetadata { { "authorization", "Bearer " } },
            new GrpcMetadata { { "authorization", $" Bearer {validToken}" } },
            new GrpcMetadata { { "authorization", $"Bearer  {validToken}" } },
            new GrpcMetadata { { "authorization", $"Bearer {validToken} " } },
            new GrpcMetadata { { "authorization", $"Basic {validToken}" } },
            new GrpcMetadata { { "authorization", $"bearer {validToken}" } },
            new GrpcMetadata { { "authorization", validToken } },
            new GrpcMetadata
            {
                { "authorization", $"Bearer {validToken}" },
                { "authorization", $"Bearer {validToken}" },
            },
            new GrpcMetadata
            {
                { "authorization", $"Bearer {validToken}" },
                { "authorization", "Bearer wrong-token" },
            },
        };
        foreach (var headers in rejectedMetadataCases)
        {
            using var bareChannel = createChannel(null);
            var bareClient = new V1.SpannerLib.SpannerLibClient(bareChannel);
            var exception = Assert.Throws<RpcException>(() => bareClient.Info(new InfoRequest(), headers))!;
            Assert.That(exception.StatusCode, Is.EqualTo(GrpcStatusCode.Unauthenticated));
        }
    }

    private static async Task AssertUnauthenticatedClientAsync(GrpcChannel channel)
    {
        var client = new V1.SpannerLib.SpannerLibClient(channel);
        var infoException = Assert.Throws<RpcException>(() => client.Info(new InfoRequest()))!;
        Assert.That(infoException.StatusCode, Is.EqualTo(GrpcStatusCode.Unauthenticated));

        var createPoolException = Assert.Throws<RpcException>(() =>
            client.CreatePool(new CreatePoolRequest { ConnectionString = "projects/p/instances/i/databases/d" }))!;
        Assert.That(createPoolException.StatusCode, Is.EqualTo(GrpcStatusCode.Unauthenticated));

        using var serverStream = client.ExecuteStreaming(new ExecuteRequest
        {
            ExecuteSqlRequest = new ExecuteSqlRequest { Sql = "SELECT 1" }
        });
        var streamException = await Assert.ThrowsAsync<RpcException>(async () => await serverStream.ResponseStream.MoveNext(CancellationToken.None));
        Assert.That(streamException!.StatusCode, Is.EqualTo(GrpcStatusCode.Unauthenticated));

        using var bidiStream = client.ConnectionStream();
        try
        {
            await bidiStream.RequestStream.WriteAsync(new ConnectionStreamRequest());
        }
        catch (RpcException exception) when (exception.StatusCode is GrpcStatusCode.Cancelled or GrpcStatusCode.Unauthenticated)
        {
            // When the server rejects the stream immediately in InTapHandle before reading requests,
            // WriteAsync may fail with Cancelled if the server's stream termination arrives first.
        }
        var bidiException = (await Assert.ThrowsAsync<RpcException>(async () =>
            await bidiStream.ResponseStream.MoveNext(CancellationToken.None)))!;
        Assert.That(bidiException.StatusCode, Is.EqualTo(GrpcStatusCode.Unauthenticated));
    }

    [Test]
    [NonParallelizable]
    public void TestGetBinaryFileName_IgnoresCurrentWorkingDirectoryDecoy()
    {
        WithDecoyCurrentDirectory(markerFilePath: null, decoyDirectory =>
        {
            var binaryFileName = Server.GetBinaryFileName();
            Assert.That(Path.IsPathFullyQualified(binaryFileName), Is.True);
            Assert.That(File.Exists(binaryFileName), Is.True);
            Assert.That(IsPathWithinDirectory(binaryFileName, decoyDirectory), Is.False);
        });
    }

    [Test]
    [NonParallelizable]
    public void TestStart_IgnoresCurrentWorkingDirectoryDecoy()
    {
        var markerDirectory = CreateTemporaryDirectory();
        var markerFilePath = Path.Combine(markerDirectory, "executed.marker");
        try
        {
            WithDecoyCurrentDirectory(markerFilePath, _ =>
            {
                try
                {
                    var socketAddress = _server.Start();
                    Assert.That(_server.IsRunning, Is.True);
                    Assert.That(File.Exists(markerFilePath), Is.False);

                    using var channel = GrpcLibSpanner.ForUnixSocket(socketAddress, _server.AuthToken);
                    var client = new V1.SpannerLib.SpannerLibClient(channel);
                    var info = client.Info(new InfoRequest());
                    Assert.That(info, Is.Not.Null);
                }
                finally
                {
                    _server.Stop();
                }
            });
        }
        finally
        {
            DeleteDirectoryIfExists(markerDirectory);
        }
    }

    [Test]
    [NonParallelizable]
    public void TestGetBinaryFileName_IgnoresEmptyAndRelativeSearchDirectories()
    {
        var emptyDirectory = CreateTemporaryDirectory();
        try
        {
            WithDecoyCurrentDirectory(markerFilePath: null, decoyDirectory =>
            {
                var searchDirectories = new string?[]
                {
                    null,
                    string.Empty,
                    "   ",
                    ".",
                    "..",
                    "runtimes",
                    "C:relative",
                    "\\root-relative",
                    emptyDirectory,
                };

                var exception = Assert.Throws<PlatformNotSupportedException>(
                    () => Server.GetBinaryFileName(searchDirectories, "custom-rid"))!;
                Assert.That(exception.Message, Does.Contain(emptyDirectory));
                Assert.That(exception.Message, Does.Not.Contain(decoyDirectory));

                var triedPaths = ExtractTriedPaths(exception.Message);
                Assert.That(triedPaths, Is.Not.Empty);
                foreach (var triedPath in triedPaths)
                {
                    Assert.That(Path.IsPathFullyQualified(triedPath), Is.True, $"Expected fully-qualified path, got: {triedPath}");
                    Assert.That(IsPathWithinDirectory(triedPath, emptyDirectory), Is.True, $"Unexpected search outside trusted directory: {triedPath}");
                }
            });
        }
        finally
        {
            DeleteDirectoryIfExists(emptyDirectory);
        }
    }

    [Test]
    [NonParallelizable]
    public void TestGetBinaryFileName_PrefersRuntimeSpecificOverAnyAndFlat()
    {
        var trustedDirectory = CreateTemporaryDirectory();
        try
        {
            WithDecoyCurrentDirectory(markerFilePath: null, _ =>
            {
                var executableName = GetExecutableName();
                var flatPath = CreateDummyFile(Path.Combine(trustedDirectory, executableName));
                var anyPath = CreateDummyFile(Path.Combine(trustedDirectory, "runtimes", "any", "native", executableName));
                var runtimeSpecificPath = CreateDummyFile(Path.Combine(trustedDirectory, "runtimes", "custom-rid", "native", executableName));

                var resolvedPath = Server.GetBinaryFileName([trustedDirectory], "custom-rid");
                Assert.That(resolvedPath, Is.EqualTo(runtimeSpecificPath));
                Assert.That(resolvedPath, Is.Not.EqualTo(anyPath));
                Assert.That(resolvedPath, Is.Not.EqualTo(flatPath));
            });
        }
        finally
        {
            DeleteDirectoryIfExists(trustedDirectory);
        }
    }

    [Test]
    public void TestGetRuntimeIdentifier_MatchesHostPlatform()
    {
        var hostRuntimeIdentifier = Server.GetRuntimeIdentifier();
        if (OperatingSystem.IsMacOS() && RuntimeInformation.ProcessArchitecture == Architecture.Arm64)
        {
            Assert.That(hostRuntimeIdentifier, Is.EqualTo("osx-arm64"));
        }
        else if (OperatingSystem.IsLinux() && RuntimeInformation.OSArchitecture == Architecture.X64)
        {
            Assert.That(hostRuntimeIdentifier, Is.EqualTo("linux-x64"));
        }
        else if (OperatingSystem.IsLinux() && RuntimeInformation.OSArchitecture == Architecture.Arm64)
        {
            Assert.That(hostRuntimeIdentifier, Is.EqualTo("linux-arm64"));
        }
        else if (OperatingSystem.IsWindows() && RuntimeInformation.OSArchitecture == Architecture.X64)
        {
            Assert.That(hostRuntimeIdentifier, Is.EqualTo("win-x64"));
        }
    }

    [Test]
    [NonParallelizable]
    public void TestGetBinaryFileName_PrefersAnyOverFlat()
    {
        var trustedDirectory = CreateTemporaryDirectory();
        try
        {
            WithDecoyCurrentDirectory(markerFilePath: null, _ =>
            {
                var executableName = GetExecutableName();
                var flatPath = CreateDummyFile(Path.Combine(trustedDirectory, executableName));
                var anyPath = CreateDummyFile(Path.Combine(trustedDirectory, "runtimes", "any", "native", executableName));

                var resolvedPath = Server.GetBinaryFileName([trustedDirectory], "custom-rid");
                Assert.That(resolvedPath, Is.EqualTo(anyPath));
                Assert.That(resolvedPath, Is.Not.EqualTo(flatPath));
            });
        }
        finally
        {
            DeleteDirectoryIfExists(trustedDirectory);
        }
    }

    [Test]
    [NonParallelizable]
    public void TestGetBinaryFileName_FallsBackToFlat()
    {
        var flatOnlyDirectory = CreateTemporaryDirectory();
        try
        {
            WithDecoyCurrentDirectory(markerFilePath: null, _ =>
            {
                var executableName = GetExecutableName();
                var flatPath = CreateDummyFile(Path.Combine(flatOnlyDirectory, executableName));
                var resolvedFlatPath = Server.GetBinaryFileName([flatOnlyDirectory], "custom-rid");
                Assert.That(resolvedFlatPath, Is.EqualTo(flatPath));
            });
        }
        finally
        {
            DeleteDirectoryIfExists(flatOnlyDirectory);
        }
    }

    [Test]
    [NonParallelizable]
    public void TestGetBinaryFileName_HandlesNullRuntimeIdentifier()
    {
        var anyAndFlatDirectory = CreateTemporaryDirectory();
        try
        {
            WithDecoyCurrentDirectory(markerFilePath: null, _ =>
            {
                var executableName = GetExecutableName();
                CreateDummyFile(Path.Combine(anyAndFlatDirectory, executableName));
                CreateDummyFile(Path.Combine(anyAndFlatDirectory, "runtimes", "custom-rid", "native", executableName));
                var anyPath = CreateDummyFile(Path.Combine(anyAndFlatDirectory, "runtimes", "any", "native", executableName));

                var resolvedWithNullRuntimeIdentifier = Server.GetBinaryFileName([anyAndFlatDirectory], runtimeIdentifier: null);
                Assert.That(resolvedWithNullRuntimeIdentifier, Is.EqualTo(anyPath));
            });
        }
        finally
        {
            DeleteDirectoryIfExists(anyAndFlatDirectory);
        }
    }

    [Test]
    public void TestGetBinaryFileName_MultipleSearchDirectoriesPrecedence()
    {
        var primaryDirectory = CreateTemporaryDirectory();
        var secondaryDirectory = CreateTemporaryDirectory();
        try
        {
            var executableName = GetExecutableName();
            var primaryAnyPath = CreateDummyFile(Path.Combine(primaryDirectory, "runtimes", "any", "native", executableName));
            var secondaryAnyPath = CreateDummyFile(Path.Combine(secondaryDirectory, "runtimes", "any", "native", executableName));

            // At the same tier ('any'), primaryDirectory takes precedence over secondaryDirectory.
            var resolvedSameTier = Server.GetBinaryFileName([primaryDirectory, secondaryDirectory], "custom-rid");
            Assert.That(resolvedSameTier, Is.EqualTo(primaryAnyPath));
            Assert.That(resolvedSameTier, Is.Not.EqualTo(secondaryAnyPath));

            // Across tiers, RID-specific in secondaryDirectory takes precedence over 'any' in primaryDirectory.
            var secondaryRuntimeSpecificPath = CreateDummyFile(Path.Combine(secondaryDirectory, "runtimes", "custom-rid", "native", executableName));
            var resolvedCrossTier = Server.GetBinaryFileName([primaryDirectory, secondaryDirectory], "custom-rid");
            Assert.That(resolvedCrossTier, Is.EqualTo(secondaryRuntimeSpecificPath));
        }
        finally
        {
            DeleteDirectoryIfExists(primaryDirectory);
            DeleteDirectoryIfExists(secondaryDirectory);
        }
    }

    [Test]
    public void TestGetBinaryFileName_DeduplicatesSearchDirectories()
    {
        var emptyDirectory = CreateTemporaryDirectory();
        try
        {
            var directoryWithTrailingSeparator = emptyDirectory + Path.DirectorySeparatorChar + Path.DirectorySeparatorChar;
            var exception = Assert.Throws<PlatformNotSupportedException>(
                () => Server.GetBinaryFileName([emptyDirectory, directoryWithTrailingSeparator], "custom-rid"))!;

            var triedPaths = ExtractTriedPaths(exception.Message);
            Assert.That(triedPaths, Is.Unique);
        }
        finally
        {
            DeleteDirectoryIfExists(emptyDirectory);
        }
    }

    [Test]
    public void TestGetBinaryFileName_NullSearchDirectoriesThrowsArgumentNullException()
    {
        Assert.Throws<ArgumentNullException>(() => Server.GetBinaryFileName(null!, "custom-rid"));
    }

    [TestCase("../evil")]
    [TestCase("..\\evil")]
    [TestCase("win/x64")]
    [TestCase("/absolute")]
    public void TestGetBinaryFileName_InvalidRuntimeIdentifierThrowsArgumentException(string invalidRuntimeIdentifier)
    {
        var emptyDirectory = CreateTemporaryDirectory();
        try
        {
            Assert.Throws<ArgumentException>(() => Server.GetBinaryFileName([emptyDirectory], invalidRuntimeIdentifier));
        }
        finally
        {
            DeleteDirectoryIfExists(emptyDirectory);
        }
    }

    [Test]
    public void TestGetDefaultSearchDirectories_IncludesAssemblyAndBaseDirectories()
    {
        var assemblyLocation = Path.Combine(Path.GetTempPath(), "assembly-dir", "Server.dll");
        var baseDirectory = Path.Combine(Path.GetTempPath(), "base-dir");

        var bothDirectories = Server.GetDefaultSearchDirectories(assemblyLocation, baseDirectory);
        Assert.That(bothDirectories, Is.EqualTo(new[] { Path.GetDirectoryName(assemblyLocation)!, baseDirectory }));

        // Single-file publish sets Assembly.Location to empty string; AppContext.BaseDirectory must still be used.
        var singleFileDirectories = Server.GetDefaultSearchDirectories(string.Empty, baseDirectory);
        Assert.That(singleFileDirectories, Is.EqualTo(new[] { baseDirectory }));

        var emptyDirectories = Server.GetDefaultSearchDirectories(string.Empty, null);
        Assert.That(emptyDirectories, Is.Empty);
    }

    [Test]
    public void TestNormalizeSearchDirectories_FiltersRelativeAndDeduplicates()
    {
        var rootDirectory = Path.GetPathRoot(Path.GetTempPath())!;
        var sampleDirectory = Path.Combine(Path.GetTempPath(), "normalize-sample");
        var sampleWithTrailingSeparators = sampleDirectory + Path.DirectorySeparatorChar + Path.DirectorySeparatorChar;

        var normalizedUnix = Server.NormalizeSearchDirectories(
            [null, "", "   ", ".", "..", "relative/path", "C:relative", "\\root-relative", rootDirectory, sampleDirectory, sampleWithTrailingSeparators, sampleDirectory.ToUpperInvariant()],
            isWindows: false);

        Assert.That(normalizedUnix, Is.EqualTo(new[] { rootDirectory, sampleDirectory, sampleDirectory.ToUpperInvariant() }));

        var normalizedWindowsComparison = Server.NormalizeSearchDirectories(
            [sampleDirectory, sampleDirectory.ToUpperInvariant()],
            isWindows: true);
        Assert.That(normalizedWindowsComparison, Is.EqualTo(new[] { sampleDirectory }));
    }

    private static string GetExecutableName() =>
        OperatingSystem.IsWindows() ? $"{BaseExecutableName}.exe" : BaseExecutableName;

    private static string CreateTemporaryDirectory()
    {
        var directory = Path.Combine(Path.GetTempPath(), $"spannerlib-server-test-{Guid.NewGuid():N}");
        Directory.CreateDirectory(directory);
        return directory;
    }

    private static void DeleteDirectoryIfExists(string directory)
    {
        if (Directory.Exists(directory))
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    private static void WithDecoyCurrentDirectory(string? markerFilePath, Action<string> action)
    {
        var previousDirectory = Environment.CurrentDirectory;
        var decoyDirectory = CreateTemporaryDirectory();
        try
        {
            CreateDecoyBinaries(decoyDirectory, markerFilePath);
            Environment.CurrentDirectory = decoyDirectory;
            action(decoyDirectory);
        }
        finally
        {
            Environment.CurrentDirectory = previousDirectory;
            DeleteDirectoryIfExists(decoyDirectory);
        }
    }

    private static void CreateDecoyBinaries(string rootDirectory, string? markerFilePath)
    {
        var executableName = GetExecutableName();
        var candidatePaths = new[]
        {
            Path.Combine(rootDirectory, executableName),
            Path.Combine(rootDirectory, "runtimes", "any", "native", executableName),
            Path.Combine(rootDirectory, "runtimes", "win-x64", "native", executableName),
            Path.Combine(rootDirectory, "runtimes", "linux-x64", "native", executableName),
            Path.Combine(rootDirectory, "runtimes", "linux-arm64", "native", executableName),
            Path.Combine(rootDirectory, "runtimes", "osx-arm64", "native", executableName),
        };
        foreach (var candidatePath in candidatePaths)
        {
            CreateExecutableDecoy(candidatePath, markerFilePath);
        }
    }

    private static string CreateDummyFile(string filePath)
    {
        EnsureParentDirectoryExists(filePath);
        File.WriteAllText(filePath, string.Empty);
        return Path.GetFullPath(filePath);
    }

    private static void CreateExecutableDecoy(string filePath, string? markerFilePath)
    {
        EnsureParentDirectoryExists(filePath);
        if (OperatingSystem.IsWindows())
        {
            File.WriteAllText(filePath, string.Empty);
            return;
        }
        var scriptContent = markerFilePath != null
            ? $"#!/bin/sh\ntouch \"{markerFilePath}\"\n"
            : "#!/bin/sh\nexit 0\n";
        File.WriteAllText(filePath, scriptContent);
        File.SetUnixFileMode(
            filePath,
            UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
    }

    private static void EnsureParentDirectoryExists(string filePath)
    {
        var parentDirectory = Path.GetDirectoryName(filePath);
        if (!string.IsNullOrEmpty(parentDirectory))
        {
            Directory.CreateDirectory(parentDirectory);
        }
    }

    private static bool IsPathWithinDirectory(string filePath, string directoryPath)
    {
        var comparison = OperatingSystem.IsWindows() ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal;
        var fullFilePath = Path.GetFullPath(filePath);
        var fullDirectoryPath = Path.GetFullPath(directoryPath).TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar)
            + Path.DirectorySeparatorChar;
        return fullFilePath.StartsWith(fullDirectoryPath, comparison);
    }

    private static string[] ExtractTriedPaths(string exceptionMessage)
    {
        const string prefix = "Tried: ";
        var prefixIndex = exceptionMessage.IndexOf(prefix, StringComparison.Ordinal);
        if (prefixIndex < 0)
        {
            return [];
        }
        return exceptionMessage
            .Substring(prefixIndex + prefix.Length)
            .Split(['\r', '\n'], StringSplitOptions.RemoveEmptyEntries);
    }

    [Test]
    public void TestTryReadLastDiagnosticLine()
    {
        using var multiLineStream = new MemoryStream(Encoding.UTF8.GetBytes("first error line\nactual cause\n   \n"));
        using var multiLineReader = new StreamReader(multiLineStream, Encoding.UTF8);
        Assert.That(
            Server.TryReadLastDiagnosticLine(multiLineReader, TimeSpan.FromSeconds(1)),
            Is.EqualTo("actual cause"));

        using var emptyStream = new MemoryStream(Encoding.UTF8.GetBytes("\n  \n"));
        using var emptyReader = new StreamReader(emptyStream, Encoding.UTF8);
        Assert.That(
            Server.TryReadLastDiagnosticLine(emptyReader, TimeSpan.FromSeconds(1)),
            Is.Null);
    }
}