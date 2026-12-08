package main

import (
	"bufio"
	"context"
	"crypto/subtle"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"cloud.google.com/go/spanner/apiv1/spannerpb"
	"google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	gstatus "google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/structpb"
	"spannerlib/api"
	pb "spannerlib/grpc-server/google/spannerlib/v1"
	"spannerlib/grpc-server/internal/transport"
)

// spannerlib_grpc_server runs the SpannerLib gRPC API as a local sidecar child process
// for language wrappers (such as Java and .NET).
//
// Security and lifecycle model:
//   - Transport isolation: listens only on a local Unix domain socket (default) or a
//     loopback TCP address. On Linux and macOS Unix sockets, kernel peer credentials also
//     verify that the connecting client runs under the same OS user ID as the sidecar.
//   - Per-session bearer auth: the parent process writes a random bearer token (>= 32
//     visible ASCII characters) to stdin at startup. Both an InTapHandle and unary/stream
//     interceptors validate this token in constant time and strip the authorization
//     metadata before RPC handlers run.
//   - Parent-bound lifetime: the sidecar monitors stdin until EOF so that when the host
//     application exits or closes stdin, the server stops and cleans up any auto socket dir.

const (
	minAuthTokenLength    = 32
	maxAuthTokenLineBytes = 4096
	stdinAuthTimeout      = 5 * time.Second
	bearerPrefix          = "Bearer "
)

type serverConfig struct {
	address        string
	network        string
	authTokenStdin bool
}

type serverOptions struct {
	authToken      string
	transportCreds credentials.TransportCredentials
}

// Launch protocol for wrappers:
//   - Invoke as: spannerlib_grpc_server [--auth-token-stdin] <address> [network]
//     (default network is "unix"; "--auth-token-stdin" defaults to true and rejects false).
//   - Write a single UTF-8/ASCII bearer token line (>= 32 visible ASCII chars, ending in '\n') to
//     stdin within stdinAuthTimeout, then keep stdin open for the lifetime of the server.
//   - Read "Starting gRPC server on <address>\n" (UTF-8) from stderr to discover the bound target.
//   - Send "authorization: Bearer <token>" metadata on every RPC.
//   - Close stdin (or send SIGINT/SIGTERM) to stop the server and clean up any auto socket dir.
func main() {
	cfg, err := parseServerConfig(os.Args[1:])
	if err != nil {
		log.Fatalf("%v\n", err)
	}
	lis, grpcServer, cleanup, err := prepareServerWithTimeout(cfg, os.Stdin, stdinAuthTimeout)
	if err != nil {
		log.Fatalf("%v\n", err)
	}
	defer cleanup()

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigs
		grpcServer.Stop()
	}()

	go watchStdinEOF(os.Stdin, func() {
		grpcServer.Stop()
	})

	log.Printf("Starting gRPC server on %s\n", lis.Addr().String())
	err = grpcServer.Serve(lis)
	if err != nil {
		log.Printf("failed to serve: %v\n", err)
	}
}

// watchStdinEOF runs for the lifetime of the server and stops it cleanly if the parent
// process closes stdin or exits without shutting down the sidecar.
func watchStdinEOF(stdin io.Reader, onEOF func()) {
	_, _ = io.Copy(io.Discard, stdin)
	onEOF()
}

func parseServerConfig(rawArgs []string) (serverConfig, error) {
	fs := flag.NewFlagSet("spannerlib_grpc_server", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	// Keep --auth-token-stdin as an explicit flag (defaulting to true and rejecting false).
	// Wrappers pass this flag first so older binaries without flag support reject it as an
	// invalid positional argument instead of starting an unauthenticated server.
	authTokenStdin := fs.Bool("auth-token-stdin", true, "Read a per-session bearer authentication token line from stdin (closing stdin stops the server)")
	if err := fs.Parse(rawArgs); err != nil {
		return serverConfig{}, err
	}
	args := fs.Args()
	if len(args) < 1 {
		return serverConfig{}, errors.New("missing gRPC server address")
	}
	if len(args) > 2 {
		return serverConfig{}, fmt.Errorf("unexpected extra arguments: %v", args[2:])
	}
	cfg := serverConfig{
		address:        args[0],
		network:        "unix",
		authTokenStdin: *authTokenStdin,
	}
	if len(args) > 1 {
		cfg.network = args[1]
	}
	if err := validateServerConfig(cfg); err != nil {
		return serverConfig{}, err
	}
	return cfg, nil
}

func validateServerConfig(cfg serverConfig) error {
	if !cfg.authTokenStdin {
		return errors.New("authentication token via stdin is required")
	}
	return transport.ValidateListenTarget(cfg.network, cfg.address)
}

func prepareServer(cfg serverConfig, stdin io.Reader) (net.Listener, *grpc.Server, func(), error) {
	return prepareServerWithTimeout(cfg, stdin, 0)
}

func prepareServerWithTimeout(cfg serverConfig, stdin io.Reader, timeout time.Duration) (net.Listener, *grpc.Server, func(), error) {
	if err := validateServerConfig(cfg); err != nil {
		return nil, nil, nil, err
	}
	var opts serverOptions
	token, err := readAuthTokenWithTimeout(stdin, timeout)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to read authentication token: %w", err)
	}
	opts.authToken = token
	if cfg.network == "unix" && transport.SupportsPeerCred() {
		opts.transportCreds = transport.NewUnixPeerCreds()
	}
	lis, cleanup, err := transport.Listen(cfg.network, cfg.address)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to listen: %w", err)
	}
	grpcServer, err := createServerWithOptions(opts)
	if err != nil {
		_ = lis.Close()
		cleanup()
		return nil, nil, nil, fmt.Errorf("failed to create server: %w", err)
	}
	return lis, grpcServer, cleanup, nil
}

func readAuthTokenWithTimeout(reader io.Reader, timeout time.Duration) (string, error) {
	if timeout <= 0 {
		return readAuthToken(reader)
	}
	type result struct {
		token string
		err   error
	}
	ch := make(chan result, 1)
	go func() {
		token, err := readAuthToken(reader)
		ch <- result{token: token, err: err}
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case res := <-ch:
		return res.token, res.err
	case <-timer.C:
		return "", fmt.Errorf("timed out waiting for authentication token on stdin after %s", timeout)
	}
}

func readAuthToken(reader io.Reader) (string, error) {
	if reader == nil {
		return "", errors.New("stdin reader must not be nil")
	}
	limited := io.LimitReader(reader, maxAuthTokenLineBytes+1)
	bufReader := bufio.NewReader(limited)
	line, err := bufReader.ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return "", fmt.Errorf("failed reading token from stdin: %w", err)
	}
	if len(line) > maxAuthTokenLineBytes {
		return "", errors.New("authentication token exceeds maximum length")
	}
	if err != nil {
		return "", errors.New("unexpected EOF before newline reading authentication token from stdin")
	}
	token := strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
	if err := validateAuthToken(token); err != nil {
		return "", err
	}
	return token, nil
}

func validateAuthToken(token string) error {
	if len(token) < minAuthTokenLength {
		return fmt.Errorf("authentication token must be at least %d characters", minAuthTokenLength)
	}
	if len(token) > maxAuthTokenLineBytes-1 {
		return errors.New("authentication token exceeds maximum length")
	}
	// Allow only visible ASCII so whitespace/control characters cannot split or inject HTTP/2 headers.
	for i := 0; i < len(token); i++ {
		if token[i] < 0x21 || token[i] > 0x7e {
			return errors.New("authentication token must contain only visible non-whitespace ASCII characters")
		}
	}
	return nil
}

func authenticateMetadata(md metadata.MD, expectedToken string) error {
	if expectedToken == "" {
		return gstatus.Error(codes.Unauthenticated, "authentication token not configured")
	}
	if md == nil {
		return gstatus.Error(codes.Unauthenticated, "missing authentication metadata")
	}
	// Require a single authorization header so conflicting or duplicate headers cannot bypass checks.
	values := md.Get("authorization")
	if len(values) != 1 {
		return gstatus.Error(codes.Unauthenticated, "missing or invalid authorization metadata")
	}
	header := values[0]
	if !strings.HasPrefix(header, bearerPrefix) {
		return gstatus.Error(codes.Unauthenticated, "invalid authorization scheme")
	}
	providedToken := strings.TrimPrefix(header, bearerPrefix)
	if subtle.ConstantTimeCompare([]byte(providedToken), []byte(expectedToken)) != 1 {
		return gstatus.Error(codes.Unauthenticated, "invalid authentication token")
	}
	return nil
}

func authenticateContext(ctx context.Context, expectedToken string) error {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return gstatus.Error(codes.Unauthenticated, "missing authentication metadata")
	}
	return authenticateMetadata(md, expectedToken)
}

// sanitizeAuthContext strips the session bearer token before invoking RPC handlers so
// downstream code or forwarded metadata cannot access or log it.
func sanitizeAuthContext(ctx context.Context) context.Context {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok || len(md.Get("authorization")) == 0 {
		return ctx
	}
	sanitized := md.Copy()
	sanitized.Delete("authorization")
	return metadata.NewIncomingContext(ctx, sanitized)
}

type sanitizedServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

var _ grpc.ServerStream = (*sanitizedServerStream)(nil)

func (s *sanitizedServerStream) Context() context.Context {
	return s.ctx
}

func bearerAuthTapHandle(expectedToken string) tap.ServerInHandle {
	return func(ctx context.Context, info *tap.Info) (context.Context, error) {
		if info == nil {
			return nil, gstatus.Error(codes.Unauthenticated, "missing authentication metadata")
		}
		if err := authenticateMetadata(info.Header, expectedToken); err != nil {
			return nil, err
		}
		return ctx, nil
	}
}

func bearerAuthUnaryInterceptor(expectedToken string) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if err := authenticateContext(ctx, expectedToken); err != nil {
			return nil, err
		}
		return handler(sanitizeAuthContext(ctx), req)
	}
}

func bearerAuthStreamInterceptor(expectedToken string) grpc.StreamServerInterceptor {
	return func(srv any, serverStream grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		ctx := serverStream.Context()
		if err := authenticateContext(ctx, expectedToken); err != nil {
			return err
		}
		return handler(srv, &sanitizedServerStream{
			ServerStream: serverStream,
			ctx:          sanitizeAuthContext(ctx),
		})
	}
}

func createServerWithOptions(serverOpts serverOptions) (*grpc.Server, error) {
	if err := validateAuthToken(serverOpts.authToken); err != nil {
		return nil, err
	}
	opts := []grpc.ServerOption{
		// Set a max message size that is essentially no limit.
		grpc.MaxRecvMsgSize(math.MaxInt32),
		// Check auth in InTapHandle before decoding the request, and also re-check it in
		// interceptors (which strip authorization headers before handlers run) as an extra safeguard.
		grpc.InTapHandle(bearerAuthTapHandle(serverOpts.authToken)),
		grpc.UnaryInterceptor(bearerAuthUnaryInterceptor(serverOpts.authToken)),
		grpc.StreamInterceptor(bearerAuthStreamInterceptor(serverOpts.authToken)),
	}
	if serverOpts.transportCreds != nil {
		opts = append(opts, grpc.Creds(serverOpts.transportCreds))
	}
	grpcServer := grpc.NewServer(opts...)

	server := spannerLibServer{}
	pb.RegisterSpannerLibServer(grpcServer, &server)

	return grpcServer, nil
}

var _ pb.SpannerLibServer = &spannerLibServer{}

type spannerLibServer struct {
	pb.UnimplementedSpannerLibServer
}

func validateConnection(connection *pb.Connection) (int64, int64, error) {
	if connection == nil || connection.Pool == nil {
		return 0, 0, gstatus.Error(codes.InvalidArgument, "connection and pool must not be nil")
	}
	return connection.Pool.Id, connection.Id, nil
}

func validateRows(rows *pb.Rows) (int64, int64, int64, error) {
	if rows == nil || rows.Connection == nil || rows.Connection.Pool == nil {
		return 0, 0, 0, gstatus.Error(codes.InvalidArgument, "rows, connection, and pool must not be nil")
	}
	return rows.Connection.Pool.Id, rows.Connection.Id, rows.Id, nil
}

func (s *spannerLibServer) Info(_ context.Context, _ *pb.InfoRequest) (*pb.InfoResponse, error) {
	return &pb.InfoResponse{}, nil
}

func (s *spannerLibServer) CreatePool(ctx context.Context, request *pb.CreatePoolRequest) (*pb.Pool, error) {
	id, err := api.CreatePool(ctx, request.UserAgentSuffix, request.ConnectionString)
	if err != nil {
		return nil, err
	}
	return &pb.Pool{Id: id}, nil
}

func (s *spannerLibServer) ClosePool(ctx context.Context, pool *pb.Pool) (*emptypb.Empty, error) {
	err := api.ClosePool(ctx, pool.Id)
	if err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (s *spannerLibServer) CreateConnection(ctx context.Context, request *pb.CreateConnectionRequest) (*pb.Connection, error) {
	if request.Pool == nil {
		return nil, gstatus.Error(codes.InvalidArgument, "pool must not be nil")
	}
	id, err := api.CreateConnection(ctx, request.Pool.Id)
	if err != nil {
		return nil, err
	}
	return &pb.Connection{Pool: request.Pool, Id: id}, nil
}

func (s *spannerLibServer) CloseConnection(ctx context.Context, connection *pb.Connection) (*emptypb.Empty, error) {
	poolId, connId, err := validateConnection(connection)
	if err != nil {
		return nil, err
	}
	err = api.CloseConnection(ctx, poolId, connId)
	if err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (s *spannerLibServer) Execute(ctx context.Context, request *pb.ExecuteRequest) (returnedRows *pb.Rows, returnedErr error) {
	if request.ExecuteSqlRequest == nil {
		return nil, gstatus.Error(codes.InvalidArgument, "execute_sql_request must not be nil")
	}
	poolId, connId, err := validateConnection(request.Connection)
	if err != nil {
		return nil, err
	}
	// Only use the context of the gRPC invocation for the DirectExecute option. That is: It is only used
	// for fetching the first results, and can be cancelled after that.
	id, err := api.ExecuteWithDirectExecuteContext(context.Background(), ctx, poolId, connId, request.ExecuteSqlRequest)
	if err != nil {
		return nil, err
	}
	return &pb.Rows{Connection: request.Connection, Id: id}, nil
}

func (s *spannerLibServer) ExecuteStreaming(request *pb.ExecuteRequest, stream grpc.ServerStreamingServer[pb.RowData]) error {
	if request.ExecuteSqlRequest == nil {
		return gstatus.Error(codes.InvalidArgument, "execute_sql_request must not be nil")
	}
	poolId, connId, err := validateConnection(request.Connection)
	if err != nil {
		return err
	}
	queryContext := stream.Context()
	id, err := api.Execute(queryContext, poolId, connId, request.ExecuteSqlRequest)
	if err != nil {
		return err
	}
	rows := &pb.Rows{Connection: request.Connection, Id: id}
	return s.streamRows(queryContext, rows, request.FetchOptions, stream)
}

func (s *spannerLibServer) ContinueStreaming(request *pb.ContinueStreamingRequest, stream grpc.ServerStreamingServer[pb.RowData]) error {
	queryContext := stream.Context()
	return s.streamRows(queryContext, request.Rows, request.FetchOptions, stream)
}

func (s *spannerLibServer) streamRows(queryContext context.Context, rows *pb.Rows, fetchOpts *pb.FetchOptions, stream grpc.ServerStreamingServer[pb.RowData]) error {
	poolId, connId, rowsId, err := validateRows(rows)
	if err != nil {
		return err
	}
	defer func() {
		_ = api.CloseRows(context.Background(), poolId, connId, rowsId)
	}()
	metadata, err := api.Metadata(queryContext, poolId, connId, rowsId)
	if err != nil {
		return err
	}

	batchSize := int64(1)
	if fetchOpts != nil && fetchOpts.NumRows > 0 {
		batchSize = fetchOpts.NumRows
		if batchSize > api.MaxRowsPerBatch {
			batchSize = api.MaxRowsPerBatch
		}
	}

	first := true
	for {
		batch, err := api.Next(queryContext, poolId, connId, rowsId, int32(batchSize))
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			stats, err := api.ResultSetStats(queryContext, poolId, connId, rowsId)
			if err != nil {
				return err
			}
			nextMetadata, nextResultSetErr := api.NextResultSet(queryContext, poolId, connId, rowsId)
			res := &pb.RowData{Rows: rows, Stats: stats, HasMoreResults: nextMetadata != nil || nextResultSetErr != nil}
			if first {
				res.Metadata = metadata
				first = false
			}
			if err := stream.Send(res); err != nil {
				return err
			}
			if nextResultSetErr != nil {
				return nextResultSetErr
			}
			if res.HasMoreResults {
				metadata = nextMetadata
				first = true
				continue
			}
			break
		}
		res := &pb.RowData{Rows: rows, Data: batch}
		if first {
			res.Metadata = metadata
			first = false
		}
		if err := stream.Send(res); err != nil {
			return err
		}
	}
	return nil
}

func (s *spannerLibServer) ConnectionStream(stream grpc.BidiStreamingServer[pb.ConnectionStreamRequest, pb.ConnectionStreamResponse]) error {
	for {
		var err error
		var response *pb.ConnectionStreamResponse
		req, err := stream.Recv()
		if err != nil {
			return err
		}
		if req.GetExecuteRequest() != nil {
			ctx := stream.Context()
			response, err = s.handleExecuteRequest(ctx, req.GetExecuteRequest())
		} else if req.GetExecuteBatchRequest() != nil {
			ctx := stream.Context()
			response, err = s.handleExecuteBatchRequest(ctx, req.GetExecuteBatchRequest())
		} else if req.GetWriteMutationsRequest() != nil {
			ctx := stream.Context()
			response, err = s.handleWriteMutationsRequest(ctx, req.GetWriteMutationsRequest())
		} else if req.GetBeginTransactionRequest() != nil {
			ctx := stream.Context()
			response, err = s.handleBeginTransactionRequest(ctx, req.GetBeginTransactionRequest())
		} else if req.GetCommitRequest() != nil {
			ctx := stream.Context()
			response, err = s.handleCommitRequest(ctx, req.GetCommitRequest())
		} else if req.GetRollbackRequest() != nil {
			ctx := stream.Context()
			response, err = s.handleRollbackRequest(ctx, req.GetRollbackRequest())
		} else {
			return gstatus.Errorf(codes.Unimplemented, "unsupported request type: %v", req.Request)
		}
		if err != nil {
			response = &pb.ConnectionStreamResponse{Status: gstatus.Convert(err).Proto()}
		}
		if sendErr := stream.Send(response); sendErr != nil {
			return sendErr
		}
	}
}

func (s *spannerLibServer) handleExecuteRequest(ctx context.Context, request *pb.ExecuteRequest) (*pb.ConnectionStreamResponse, error) {
	maxFetchRows := int64(50)
	if request.FetchOptions != nil && request.FetchOptions.NumRows > 0 {
		maxFetchRows = request.FetchOptions.NumRows
		if maxFetchRows > api.MaxRowsPerBatch {
			maxFetchRows = api.MaxRowsPerBatch
		}
	}

	rows, err := s.Execute(ctx, request)
	if err != nil {
		return nil, err
	}
	response := &pb.ConnectionStreamResponse_ExecuteResponse{ExecuteResponse: &pb.ExecuteResponse{Rows: rows}}
	defer func() {
		if !response.ExecuteResponse.HasMoreResults {
			_ = api.CloseRows(context.Background(), rows.Connection.Pool.Id, rows.Connection.Id, rows.Id)
		}
	}()

	metadata, err := api.Metadata(ctx, rows.Connection.Pool.Id, rows.Connection.Id, rows.Id)
	numRows := int64(0)
	for {
		resultSet := &spannerpb.ResultSet{}
		if err != nil {
			return nil, err
		}
		resultSet.Metadata = metadata
		response.ExecuteResponse.ResultSets = append(response.ExecuteResponse.ResultSets, resultSet)
		remainingToFetch := maxFetchRows - numRows
		batch, err := api.Next(ctx, rows.Connection.Pool.Id, rows.Connection.Id, rows.Id, int32(remainingToFetch))
		if err != nil {
			if len(response.ExecuteResponse.ResultSets) == 1 {
				return nil, err
			}
			// Remove the last result set from the response and return an error code for it instead.
			response.ExecuteResponse.ResultSets = response.ExecuteResponse.ResultSets[:len(response.ExecuteResponse.ResultSets)-1]
			response.ExecuteResponse.Status = gstatus.Convert(err).Proto()
			return &pb.ConnectionStreamResponse{Status: &status.Status{}, Response: response}, nil
		}
		resultSet.Rows = append(resultSet.Rows, batch...)
		numRows += int64(len(batch))
		if numRows == maxFetchRows {
			response.ExecuteResponse.HasMoreResults = true
			return &pb.ConnectionStreamResponse{Status: &status.Status{}, Response: response}, nil
		}

		stats, err := api.ResultSetStats(ctx, rows.Connection.Pool.Id, rows.Connection.Id, rows.Id)
		if err != nil {
			if len(response.ExecuteResponse.ResultSets) == 1 {
				return nil, err
			}
			// Remove the last result set from the response and return an error code for it instead.
			response.ExecuteResponse.ResultSets = response.ExecuteResponse.ResultSets[:len(response.ExecuteResponse.ResultSets)-1]
			response.ExecuteResponse.Status = gstatus.Convert(err).Proto()
			return &pb.ConnectionStreamResponse{Status: &status.Status{}, Response: response}, nil
		}
		resultSet.Stats = stats

		metadata, err = api.NextResultSet(ctx, rows.Connection.Pool.Id, rows.Connection.Id, rows.Id)
		if err != nil {
			response.ExecuteResponse.Status = gstatus.Convert(err).Proto()
			return &pb.ConnectionStreamResponse{Status: &status.Status{}, Response: response}, nil
		}
		if metadata == nil {
			break
		}
	}
	response.ExecuteResponse.Status = &status.Status{}
	return &pb.ConnectionStreamResponse{Status: &status.Status{}, Response: response}, nil
}

func (s *spannerLibServer) ExecuteBatch(ctx context.Context, request *pb.ExecuteBatchRequest) (*spannerpb.ExecuteBatchDmlResponse, error) {
	if request.ExecuteBatchDmlRequest == nil {
		return nil, gstatus.Error(codes.InvalidArgument, "execute_batch_dml_request must not be nil")
	}
	poolId, connId, err := validateConnection(request.Connection)
	if err != nil {
		return nil, err
	}
	resp, err := api.ExecuteBatch(ctx, poolId, connId, request.ExecuteBatchDmlRequest)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

func (s *spannerLibServer) handleExecuteBatchRequest(ctx context.Context, request *pb.ExecuteBatchRequest) (*pb.ConnectionStreamResponse, error) {
	res, err := s.ExecuteBatch(ctx, request)
	if err != nil {
		return nil, err
	}
	return &pb.ConnectionStreamResponse{Status: &status.Status{}, Response: &pb.ConnectionStreamResponse_ExecuteBatchResponse{ExecuteBatchResponse: res}}, nil
}

func (s *spannerLibServer) Metadata(ctx context.Context, rows *pb.Rows) (*spannerpb.ResultSetMetadata, error) {
	poolId, connId, rowsId, err := validateRows(rows)
	if err != nil {
		return nil, err
	}
	metadata, err := api.Metadata(ctx, poolId, connId, rowsId)
	if err != nil {
		return nil, err
	}
	return metadata, nil
}

func (s *spannerLibServer) Next(ctx context.Context, request *pb.NextRequest) (*structpb.ListValue, error) {
	poolId, connId, rowsId, err := validateRows(request.Rows)
	if err != nil {
		return nil, err
	}
	// TODO: Pass in numRows and encoding option.
	values, err := api.NextBuffered(ctx, poolId, connId, rowsId)
	if err != nil {
		return nil, err
	}
	return values, nil
}

func (s *spannerLibServer) ResultSetStats(ctx context.Context, rows *pb.Rows) (*spannerpb.ResultSetStats, error) {
	poolId, connId, rowsId, err := validateRows(rows)
	if err != nil {
		return nil, err
	}
	stats, err := api.ResultSetStats(ctx, poolId, connId, rowsId)
	if err != nil {
		return nil, err
	}
	return stats, nil
}

func (s *spannerLibServer) NextResultSet(ctx context.Context, rows *pb.Rows) (*spannerpb.ResultSetMetadata, error) {
	poolId, connId, rowsId, err := validateRows(rows)
	if err != nil {
		return nil, err
	}
	metadata, err := api.NextResultSet(ctx, poolId, connId, rowsId)
	if err != nil {
		return nil, err
	}
	return metadata, nil
}

func (s *spannerLibServer) CloseRows(ctx context.Context, rows *pb.Rows) (*emptypb.Empty, error) {
	poolId, connId, rowsId, err := validateRows(rows)
	if err != nil {
		return nil, err
	}
	err = api.CloseRows(ctx, poolId, connId, rowsId)
	if err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (s *spannerLibServer) BeginTransaction(ctx context.Context, request *pb.BeginTransactionRequest) (*emptypb.Empty, error) {
	poolId, connId, err := validateConnection(request.Connection)
	if err != nil {
		return nil, err
	}
	// Create a new context that is used for the transaction. We need to do this, because the context that is passed in
	// to this function will be cancelled once the RPC call finishes. That again would cause further calls on
	// the underlying transaction to fail with a 'Context cancelled' error.
	txContext := context.WithoutCancel(ctx)
	err = api.BeginTransactionWithOptions(txContext, poolId, connId, request.TransactionOptions, request.RequestOptions)
	if err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (s *spannerLibServer) handleBeginTransactionRequest(ctx context.Context, request *pb.BeginTransactionRequest) (*pb.ConnectionStreamResponse, error) {
	res, err := s.BeginTransaction(ctx, request)
	if err != nil {
		return nil, err
	}
	return &pb.ConnectionStreamResponse{Status: &status.Status{}, Response: &pb.ConnectionStreamResponse_BeginTransactionResponse{BeginTransactionResponse: res}}, nil
}

func (s *spannerLibServer) Commit(ctx context.Context, connection *pb.Connection) (*spannerpb.CommitResponse, error) {
	poolId, connId, err := validateConnection(connection)
	if err != nil {
		return nil, err
	}
	resp, err := api.Commit(ctx, poolId, connId)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

func (s *spannerLibServer) handleCommitRequest(ctx context.Context, connection *pb.Connection) (*pb.ConnectionStreamResponse, error) {
	res, err := s.Commit(ctx, connection)
	if err != nil {
		return nil, err
	}
	return &pb.ConnectionStreamResponse{Status: &status.Status{}, Response: &pb.ConnectionStreamResponse_CommitResponse{CommitResponse: res}}, nil
}

func (s *spannerLibServer) Rollback(ctx context.Context, connection *pb.Connection) (*emptypb.Empty, error) {
	poolId, connId, err := validateConnection(connection)
	if err != nil {
		return nil, err
	}
	err = api.Rollback(ctx, poolId, connId)
	if err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (s *spannerLibServer) handleRollbackRequest(ctx context.Context, connection *pb.Connection) (*pb.ConnectionStreamResponse, error) {
	res, err := s.Rollback(ctx, connection)
	if err != nil {
		return nil, err
	}
	return &pb.ConnectionStreamResponse{Status: &status.Status{}, Response: &pb.ConnectionStreamResponse_RollbackResponse{RollbackResponse: res}}, nil
}

func (s *spannerLibServer) WriteMutations(ctx context.Context, request *pb.WriteMutationsRequest) (*spannerpb.CommitResponse, error) {
	if request.Mutations == nil {
		return nil, gstatus.Error(codes.InvalidArgument, "mutations must not be nil")
	}
	poolId, connId, err := validateConnection(request.Connection)
	if err != nil {
		return nil, err
	}
	resp, err := api.WriteMutationsWithOptions(ctx, poolId, connId, request.Mutations, request.RequestOptions)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

func (s *spannerLibServer) handleWriteMutationsRequest(ctx context.Context, request *pb.WriteMutationsRequest) (*pb.ConnectionStreamResponse, error) {
	res, err := s.WriteMutations(ctx, request)
	if err != nil {
		return nil, err
	}
	return &pb.ConnectionStreamResponse{Status: &status.Status{}, Response: &pb.ConnectionStreamResponse_WriteMutationsResponse{WriteMutationsResponse: res}}, nil
}
