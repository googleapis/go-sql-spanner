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

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace Google.Cloud.SpannerLib.Grpc;

/// <summary>
/// Manages the lifecycle of the <c>spannerlib_grpc_server</c> sidecar child process.
///
/// On startup, it generates a per-session bearer token, writes it to the sidecar's stdin (keeping
/// stdin open so the sidecar terminates if the host process exits), configures local-only transport
/// (private Unix domain socket with OS peer-UID checks on Linux/macOS, or loopback TCP), and
/// returns the bound address and token used to authenticate gRPC calls.
/// </summary>
public class Server : IDisposable
{
    private const string BaseFileName = "spannerlib_grpc_server";
    
    public enum AddressType
    {
        UnixDomainSocket,
        /// <summary>
        /// Uses a loopback TCP listener. Unlike <see cref="UnixDomainSocket"/> (which uses a private
        /// directory and peer-UID checks on POSIX), TCP mode does not authenticate the server: if the
        /// sidecar exits unexpectedly while the host stays alive, another local process could bind the
        /// freed port before a client channel reconnects.
        /// </summary>
        Tcp,
    }
    
    private readonly object _syncLock = new object();
    private Process? _process;
    private string? _host;
    private string? _authToken;
    private AddressType _addressType;
    private bool _disposed;
    
    public bool IsRunning
    {
        get
        {
            lock (_syncLock)
            {
                return _process is { HasExited: false };
            }
        }
    }

    public string? AuthToken
    {
        get
        {
            lock (_syncLock)
            {
                return _process is { HasExited: false } ? _authToken : null;
            }
        }
    }

    public Server()
    {
    }

    public string Start(AddressType addressType = AddressType.UnixDomainSocket)
    {
        return StartWithAuth(addressType).Address;
    }

    public (string Address, string AuthToken) StartWithAuth(AddressType addressType = AddressType.UnixDomainSocket)
    {
        lock (_syncLock)
        {
            if (_disposed)
            {
                throw new ObjectDisposedException(nameof(Server));
            }
            if (_process is { HasExited: false })
            {
                throw new InvalidOperationException("The server is already started.");
            }
            CleanupPreviousState();
            (_host, _process, _authToken) = StartGrpcServer(addressType, TimeSpan.FromSeconds(10));
            _addressType = addressType;
            return (_host, _authToken);
        }
    }

    private void CleanupPreviousState()
    {
        _authToken = null;
        if (_addressType == AddressType.UnixDomainSocket && !string.IsNullOrEmpty(_host))
        {
            CleanupUnixSocketDirectory(_host);
        }
        _host = null;
        _process?.Dispose();
        _process = null;
    }
    
    private static (string Address, Process Process, string AuthToken) StartGrpcServer(AddressType addressType, TimeSpan timeout)
    {
        var arguments = addressType switch
        {
            AddressType.UnixDomainSocket => "--auth-token-stdin auto unix",
            AddressType.Tcp => "--auth-token-stdin localhost:0 tcp",
            _ => throw new ArgumentOutOfRangeException(nameof(addressType), addressType, $"Unsupported address type: {addressType}"),
        };
        var token = GenerateAuthToken();

        var binaryFileName = GetBinaryFileName();
        var info = new ProcessStartInfo
        {
            Arguments = arguments,
            UseShellExecute = false,
            FileName = binaryFileName,
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            StandardOutputEncoding = Encoding.UTF8,
            StandardErrorEncoding = Encoding.UTF8,
        };
        // Start the process as a child process. The process will automatically stop when the
        // parent process stops.
        var process = Process.Start(info);
        if (process == null)
        {
            throw new InvalidOperationException("Failed to start spanner");
        }

        string? parsedAddress = null;
        try
        {
            // Start background Task to consume standard output stream to prevent blocking/hanging.
            DrainStream(process.StandardOutput);

            Exception? writeException = null;
            var tokenBytes = Encoding.ASCII.GetBytes(token + "\n");
            try
            {
                // Deliver the per-session bearer token over stdin (kept open until Stop so the
                // sidecar shuts down automatically on stdin EOF if this process exits).
                process.StandardInput.BaseStream.Write(tokenBytes, 0, tokenBytes.Length);
                process.StandardInput.BaseStream.Flush();
            }
            catch (Exception exception)
            {
                writeException = exception;
            }
            finally
            {
                CryptographicOperations.ZeroMemory(tokenBytes);
            }

            if (writeException != null)
            {
                // If the child exited right away (for example with a flag or listen error), writing
                // the token to stdin fails with a broken pipe. Check stderr briefly for its error.
                var diagnostic = TryReadLastDiagnosticLine(process.StandardError, TimeSpan.FromSeconds(1));
                var message = string.IsNullOrEmpty(diagnostic)
                    ? "Failed to pass authentication token to gRPC server"
                    : $"Failed to pass authentication token to gRPC server: {diagnostic}";
                throw new InvalidOperationException(message, writeException);
            }

            parsedAddress = ReadStartupAddress(process.StandardError, timeout);
            if (addressType == AddressType.Tcp)
            {
                ValidateLoopbackAddress(parsedAddress);
            }
            // Start background Task to consume remaining standard error stream.
            DrainStream(process.StandardError);
            return (parsedAddress, process, token);
        }
        catch
        {
            // Kill and dispose the child process (and any temp socket directory) on startup failure
            // so failed launches do not leak orphan sidecar processes or handles.
            TryKillProcess(process);
            try
            {
                process.WaitForExit(1000);
            }
            catch
            {
                // Ignore wait errors during cleanup.
            }
            process.Dispose();
            if (addressType == AddressType.UnixDomainSocket && !string.IsNullOrEmpty(parsedAddress))
            {
                CleanupUnixSocketDirectory(parsedAddress);
            }
            throw;
        }
    }

    // Ensures address is a strict literal loopback IP and port before it is formatted into
    // an http:// URI, blocking hostnames, URL delimiters, zone IDs, and non-canonical IPv4 forms
    // (such as octal, integer, or short-form addresses like 127.1).
    internal static void ValidateLoopbackAddress(string? address)
    {
        if (string.IsNullOrEmpty(address))
        {
            throw new InvalidOperationException("Invalid gRPC loopback address: <empty>");
        }
        foreach (var character in address)
        {
            if (char.IsWhiteSpace(character) || char.IsControl(character) || character == '@' || character == '/' || character == '?' || character == '#' || character == '%')
            {
                throw new InvalidOperationException($"Invalid gRPC loopback address: {address}");
            }
        }
        var colonIndex = address.LastIndexOf(':');
        if (colonIndex <= 0 || colonIndex == address.Length - 1)
        {
            throw new InvalidOperationException($"Invalid gRPC loopback address: {address}");
        }
        var host = address.Substring(0, colonIndex);
        var portText = address.Substring(colonIndex + 1);
        if (!IsValidTcpPort(portText))
        {
            throw new InvalidOperationException($"Invalid gRPC loopback address port: {address}");
        }

        if (host.StartsWith("[", StringComparison.Ordinal) || host.EndsWith("]", StringComparison.Ordinal))
        {
            if (!host.StartsWith("[", StringComparison.Ordinal) || !host.EndsWith("]", StringComparison.Ordinal))
            {
                throw new InvalidOperationException($"Invalid gRPC loopback address: {address}");
            }
            host = host.Substring(1, host.Length - 2);
            if (host.Contains('[') || host.Contains(']') || !host.Contains(':') ||
                !IPAddress.TryParse(host, out var ipv6Address) ||
                ipv6Address.AddressFamily != AddressFamily.InterNetworkV6 ||
                !IPAddress.IsLoopback(ipv6Address))
            {
                throw new InvalidOperationException($"Refusing non-loopback gRPC server address: {address}");
            }
            return;
        }

        if (!IsCanonicalIPv4(host) ||
            !IPAddress.TryParse(host, out var ipv4Address) ||
            ipv4Address.AddressFamily != AddressFamily.InterNetwork ||
            !IPAddress.IsLoopback(ipv4Address))
        {
            throw new InvalidOperationException($"Refusing non-loopback gRPC server address: {address}");
        }
    }

    private static bool IsValidTcpPort(string portText)
    {
        if (string.IsNullOrEmpty(portText) || portText.Length > 5 || (portText.Length > 1 && portText[0] == '0'))
        {
            return false;
        }
        var port = 0;
        foreach (var character in portText)
        {
            if (character < '0' || character > '9')
            {
                return false;
            }
            port = port * 10 + (character - '0');
        }
        return port >= 1 && port <= 65535;
    }

    private static bool IsCanonicalIPv4(string host)
    {
        var parts = host.Split('.');
        if (parts.Length != 4)
        {
            return false;
        }
        foreach (var part in parts)
        {
            if (part.Length == 0 || part.Length > 3 || (part.Length > 1 && part[0] == '0'))
            {
                return false;
            }
            var octet = 0;
            foreach (var character in part)
            {
                if (character < '0' || character > '9')
                {
                    return false;
                }
                octet = octet * 10 + (character - '0');
            }
            if (octet > 255)
            {
                return false;
            }
        }
        return true;
    }

    private static bool TryReadLineWithTimeout(StreamReader reader, TimeSpan timeout, out string? line)
    {
        if (timeout <= TimeSpan.Zero)
        {
            line = null;
            return false;
        }
        var readTask = reader.ReadLineAsync();
        using var cancellationSource = new CancellationTokenSource();
        var delayTask = Task.Delay(timeout, cancellationSource.Token);
        var completedTask = Task.WhenAny(readTask, delayTask).GetAwaiter().GetResult();
        if (completedTask != readTask)
        {
            _ = readTask.ContinueWith(
                task => _ = task.Exception,
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
            line = null;
            return false;
        }
        cancellationSource.Cancel();
        line = readTask.GetAwaiter().GetResult();
        return true;
    }

    internal static string? TryReadLastDiagnosticLine(StreamReader standardError, TimeSpan timeout)
    {
        var watch = Stopwatch.StartNew();
        string? lastLine = null;
        try
        {
            while (TryReadLineWithTimeout(standardError, timeout - watch.Elapsed, out var line))
            {
                if (line == null)
                {
                    break;
                }
                if (!string.IsNullOrWhiteSpace(line))
                {
                    lastLine = line;
                }
            }
        }
        catch
        {
            // Ignore errors reading diagnostics so the caller still reports the original write failure.
        }
        return lastLine;
    }

    private static string ReadStartupAddress(StreamReader standardError, TimeSpan timeout)
    {
        const string prefix = "Starting gRPC server on ";
        var watch = Stopwatch.StartNew();
        string? lastLine = null;
        while (true)
        {
            if (!TryReadLineWithTimeout(standardError, timeout - watch.Elapsed, out var line))
            {
                throw new TimeoutException($"Attempt to start gRPC server timed out after {timeout}");
            }
            if (line == null)
            {
                throw new InvalidOperationException(
                    lastLine == null
                        ? "gRPC server exited before printing startup address"
                        : $"Failed to read gRPC address: {lastLine}");
            }
            if (!string.IsNullOrWhiteSpace(line))
            {
                lastLine = line;
            }
            var prefixIndex = line.IndexOf(prefix, StringComparison.Ordinal);
            if (prefixIndex >= 0)
            {
                var address = line.Substring(prefixIndex + prefix.Length).Trim();
                if (!string.IsNullOrEmpty(address))
                {
                    return address;
                }
            }
        }
    }

    private static string GenerateAuthToken()
    {
        var bytes = new byte[32];
        try
        {
            RandomNumberGenerator.Fill(bytes);
            return Convert.ToBase64String(bytes).TrimEnd('=').Replace('+', '-').Replace('/', '_');
        }
        finally
        {
            CryptographicOperations.ZeroMemory(bytes);
        }
    }

    private static void TryKillProcess(Process process)
    {
        try
        {
            if (!process.HasExited)
            {
                process.Kill();
            }
        }
        catch
        {
            // Ignore cleanup errors when killing failed child process.
        }
    }

    internal static string GetBinaryFileName()
    {
        var searchDirectories = GetDefaultSearchDirectories(typeof(Server).Assembly.Location, AppContext.BaseDirectory);
        return GetBinaryFileName(searchDirectories, GetRuntimeIdentifier());
    }

    internal static string GetBinaryFileName(IEnumerable<string?> searchDirectories, string? runtimeIdentifier)
    {
        if (searchDirectories == null)
        {
            throw new ArgumentNullException(nameof(searchDirectories));
        }
        var isWindows = RuntimeInformation.IsOSPlatform(OSPlatform.Windows);
        var directories = NormalizeSearchDirectories(searchDirectories, isWindows);
        var executableName = isWindows ? $"{BaseFileName}.exe" : BaseFileName;

        var candidateRelativePaths = new List<string>(3);
        if (!string.IsNullOrWhiteSpace(runtimeIdentifier))
        {
            ValidateRuntimeIdentifier(runtimeIdentifier!);
            candidateRelativePaths.Add(Path.Combine("runtimes", runtimeIdentifier, "native", executableName));
        }
        candidateRelativePaths.Add(Path.Combine("runtimes", "any", "native", executableName));
        candidateRelativePaths.Add(executableName);

        var tried = new List<string>();
        foreach (var relativePath in candidateRelativePaths)
        {
            foreach (var directory in directories)
            {
                var candidatePath = Path.Combine(directory, relativePath);
                if (TryExists(candidatePath, tried))
                {
                    return candidatePath;
                }
            }
        }

        throw new PlatformNotSupportedException("Could not find gRPC server executable for SpannerLib. Tried: " + string.Join("\n", tried));
    }

    private static void ValidateRuntimeIdentifier(string runtimeIdentifier)
    {
        if (Path.IsPathRooted(runtimeIdentifier)
            || runtimeIdentifier.IndexOf(Path.DirectorySeparatorChar) >= 0
            || runtimeIdentifier.IndexOf(Path.AltDirectorySeparatorChar) >= 0
            || runtimeIdentifier.Contains(".."))
        {
            throw new ArgumentException($"Invalid runtime identifier: {runtimeIdentifier}", nameof(runtimeIdentifier));
        }
    }

    internal static IReadOnlyList<string> GetDefaultSearchDirectories(string? assemblyLocation, string? baseDirectory)
    {
        var directories = new List<string>(2);
        if (!string.IsNullOrWhiteSpace(assemblyLocation))
        {
            var assemblyDirectory = Path.GetDirectoryName(assemblyLocation);
            if (!string.IsNullOrWhiteSpace(assemblyDirectory))
            {
                directories.Add(assemblyDirectory);
            }
        }
        if (!string.IsNullOrWhiteSpace(baseDirectory))
        {
            directories.Add(baseDirectory);
        }
        return directories;
    }

    internal static IReadOnlyList<string> NormalizeSearchDirectories(IEnumerable<string?> searchDirectories, bool isWindows)
    {
        var result = new List<string>();
        var seen = new HashSet<string>(isWindows ? StringComparer.OrdinalIgnoreCase : StringComparer.Ordinal);
        foreach (var directory in searchDirectories)
        {
            // Never allow empty or relative/drive-relative paths, which would resolve against CWD.
            if (string.IsNullOrWhiteSpace(directory) || !Path.IsPathFullyQualified(directory))
            {
                continue;
            }
            var normalized = TrimEndingDirectorySeparators(Path.GetFullPath(directory));
            if (seen.Add(normalized))
            {
                result.Add(normalized);
            }
        }
        return result;
    }

    private static string TrimEndingDirectorySeparators(string path)
    {
        var rootLength = Path.GetPathRoot(path)?.Length ?? 0;
        var end = path.Length;
        while (end > rootLength && (path[end - 1] == Path.DirectorySeparatorChar || path[end - 1] == Path.AltDirectorySeparatorChar))
        {
            end--;
        }
        return end == path.Length ? path : path.Substring(0, end);
    }

    internal static string? GetRuntimeIdentifier()
    {
        if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
        {
            switch (RuntimeInformation.OSArchitecture)
            {
                case Architecture.X64:
                    return "win-x64";
            }
        }
        else if (RuntimeInformation.IsOSPlatform(OSPlatform.Linux))
        {
            switch (RuntimeInformation.OSArchitecture)
            {
                case Architecture.X64:
                    return "linux-x64";
                case Architecture.Arm64:
                    return "linux-arm64";
            }
        }
        else if (RuntimeInformation.IsOSPlatform(OSPlatform.OSX))
        {
            switch (RuntimeInformation.ProcessArchitecture)
            {
                case Architecture.Arm64:
                    return "osx-arm64";
            }
        }
        return null;
    }

    private static bool TryExists(string fileName, List<string> tried)
    {
        if (!Path.IsPathFullyQualified(fileName))
        {
            return false;
        }
        tried.Add(fileName);
        return File.Exists(fileName);
    }
    
    public void Dispose()
    {
        Dispose(true);
        GC.SuppressFinalize(this);
    }

    public void Stop()
    {
        lock (_syncLock)
        {
            StopLocked();
        }
    }

    private void StopLocked()
    {
        var process = _process;
        if (process != null)
        {
            try
            {
                try
                {
                    // Closing stdin signals EOF so the sidecar shuts down gracefully and cleans up its socket directory.
                    process.StandardInput.Close();
                }
                catch
                {
                    // Ignore if already closed or exited.
                }
                if (!process.WaitForExit(1000))
                {
                    TryKillProcess(process);
                    process.WaitForExit(1000);
                }
            }
            finally
            {
                CleanupPreviousState();
            }
        }
        else
        {
            CleanupPreviousState();
        }
    }

    private static void CleanupUnixSocketDirectory(string socketPath)
    {
        try
        {
            var directory = Path.GetDirectoryName(socketPath);
            if (!string.IsNullOrEmpty(directory) &&
                Path.GetFileName(directory).StartsWith("spannerlib-", StringComparison.Ordinal))
            {
                File.Delete(socketPath);
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, recursive: false);
                }
            }
        }
        catch
        {
            // Ignore cleanup errors during shutdown/dispose.
        }
    }

    protected virtual void Dispose(bool disposing)
    {
        if (!disposing)
        {
            return;
        }
        lock (_syncLock)
        {
            if (_disposed)
            {
                return;
            }
            try
            {
                StopLocked();
            }
            catch (Exception)
            {
                // Ignore exceptions during shutdown/dispose
            }
            finally
            {
                _disposed = true;
            }
        }
    }

    /// <summary>
    /// Asynchronously drains the redirected output or error stream of the child process.
    /// Redirecting standard streams without consuming them can cause the child process to block
    /// and hang indefinitely when the OS pipe buffer size limit (typically 64KB) is reached.
    /// This method uses non-blocking asynchronous reading (ReadAsync) with a shared buffer to continuously drain
    /// the stream without keeping a ThreadPool thread blocked/pinned and with zero memory allocation overhead,
    /// preventing thread pool starvation and GC pressure.
    /// </summary>
    private static void DrainStream(StreamReader reader)
    {
        Task.Run(async () =>
        {
            try
            {
                var buffer = new char[4096];
                while (await reader.ReadAsync(buffer, 0, buffer.Length).ConfigureAwait(false) > 0)
                {
                }
            }
            catch
            {
                // Discard exceptions during shutdown/dispose
            }
        });
    }
}