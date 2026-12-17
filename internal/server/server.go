package server

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"

	aegisv1 "github.com/mahmoud-rhayel/aegiskv/gen/aegis/v1"
	"github.com/mahmoud-rhayel/aegiskv/internal/auth"
	"github.com/mahmoud-rhayel/aegiskv/internal/metrics"
	"github.com/mahmoud-rhayel/aegiskv/internal/pki"
	"github.com/mahmoud-rhayel/aegiskv/internal/ratelimit"
	"github.com/mahmoud-rhayel/aegiskv/internal/seal"
	"github.com/mahmoud-rhayel/aegiskv/internal/telemetry"
	"github.com/mahmoud-rhayel/aegiskv/internal/transport"
)

// Server is a fully wired AegisKV node.
type Server struct {
	aegisv1.UnimplementedKVServer
	aegisv1.UnimplementedClusterServer

	cfg      Config
	log      *slog.Logger
	replica  *replica
	tokens   *auth.Store
	limiter  *ratelimit.Limiter
	authFail *ratelimit.Limiter
	metrics  *metrics.Metrics
	window   *telemetry.Window
	load     *loadGen

	grpcSrv *grpc.Server
	httpSrv *http.Server

	started time.Time
}

// New validates the configuration, loads credentials and opens the replica.
func New(cfg Config) (*Server, error) {
	cfg.Defaults()
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}
	log := cfg.Logger.With("node", cfg.NodeID)

	serverTLS, err := pki.ServerConfig(cfg.TLS)
	if err != nil {
		return nil, fmt.Errorf("server TLS: %w", err)
	}
	clientTLS, err := pki.ClientConfig(cfg.TLS)
	if err != nil {
		return nil, fmt.Errorf("client TLS: %w", err)
	}
	tokens, err := auth.LoadStore(cfg.TokensFile)
	if err != nil {
		return nil, err
	}
	if tokens.Len() == 0 {
		return nil, errors.New("tokens file contains no tokens")
	}
	var keyring *seal.Keyring
	if cfg.KeyFile != "" {
		if keyring, err = seal.LoadKeyringFile(cfg.KeyFile); err != nil {
			return nil, fmt.Errorf("encryption keyring: %w", err)
		}
		log.Info("encryption at rest enabled", "algorithm", "AES-256-GCM", "active_key", keyring.ActiveID())
	} else {
		log.Warn("encryption at rest is DISABLED; set a key file to enable AES-256-GCM")
	}

	s := &Server{
		cfg: cfg, log: log, tokens: tokens,
		limiter:  ratelimit.New(cfg.RateLimit, cfg.RateBurst, 10000),
		authFail: ratelimit.New(cfg.AuthFailRate, int(cfg.AuthFailRate*4)+1, 10000),
		window:   telemetry.NewWindow(),
		started:  time.Now(),
	}
	s.replica = &replica{
		cfg: &s.cfg, log: log, keyring: keyring, serverTLS: serverTLS, clientTLS: clientTLS,
		faults: transport.NewFaults(), fatal: make(chan error, 1),
	}
	s.metrics = metrics.New(cfg.NodeID, s.replica)
	s.replica.metrics = s.metrics
	s.load = &loadGen{s: s}

	s.grpcSrv = grpc.NewServer(
		grpc.Creds(credentials.NewTLS(serverTLS)),
		grpc.MaxRecvMsgSize(MaxValueBytes+MaxKeyBytes+64<<10),
		grpc.MaxSendMsgSize(16<<20),
		grpc.MaxConcurrentStreams(1024),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 10 * time.Second, PermitWithoutStream: true}),
		grpc.KeepaliveParams(keepalive.ServerParameters{MaxConnectionIdle: 15 * time.Minute, Time: time.Minute, Timeout: 20 * time.Second}),
		grpc.ConnectionTimeout(10*time.Second),
		grpc.ChainUnaryInterceptor(s.recoverUnary, s.observeUnary, s.authUnary),
		grpc.ChainStreamInterceptor(s.recoverStream, s.denyStream),
	)
	aegisv1.RegisterKVServer(s.grpcSrv, s)
	aegisv1.RegisterClusterServer(s.grpcSrv, s)

	httpTLS := serverTLS.Clone()
	httpTLS.NextProtos = []string{"h2", "http/1.1"}
	s.httpSrv = &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           s.httpHandler(),
		TLSConfig:         httpTLS,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       2 * time.Minute,
		MaxHeaderBytes:    32 << 10,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}

	if err := s.replica.start(); err != nil {
		return nil, fmt.Errorf("start replica: %w", err)
	}
	return s, nil
}

// Run serves until ctx is cancelled or a fatal error occurs, then shuts
// down gracefully (handing off leadership first).
func (s *Server) Run(ctx context.Context) error {
	clientLis, err := net.Listen("tcp", s.cfg.ClientAddr)
	if err != nil {
		s.replica.close()
		return fmt.Errorf("listen on client address: %w", err)
	}
	httpLis, err := net.Listen("tcp", s.cfg.HTTPAddr)
	if err != nil {
		_ = clientLis.Close()
		s.replica.close()
		return fmt.Errorf("listen on http address: %w", err)
	}
	errc := make(chan error, 2)
	go func() { errc <- s.grpcSrv.Serve(clientLis) }()
	go func() { errc <- s.httpSrv.Serve(tls.NewListener(httpLis, s.httpSrv.TLSConfig)) }()

	reload := time.NewTicker(10 * time.Second)
	defer reload.Stop()
	s.log.Info("aegiskv node serving",
		"client_addr", s.cfg.ClientAddr, "peer_addr", s.cfg.PeerAddr, "http_addr", s.cfg.HTTPAddr,
		"voters", s.cfg.Voters(), "chaos_enabled", s.cfg.ChaosEnabled, "version", s.cfg.Version)

	var runErr error
loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case err := <-errc:
			if err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, grpc.ErrServerStopped) {
				runErr = err
			}
			break loop
		case err := <-s.replica.fatal:
			runErr = fmt.Errorf("replica failed: %w", err)
			break loop
		case <-reload.C:
			if err := s.tokens.Reload(); err != nil {
				s.log.Error("token reload failed; keeping previous tokens", "error", err)
			}
		}
	}
	s.shutdown()
	return runErr
}

func (s *Server) shutdown() {
	s.log.Info("shutting down")
	s.load.stop()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_ = s.httpSrv.Shutdown(ctx)
	}()
	go func() {
		defer wg.Done()
		done := make(chan struct{})
		go func() { s.grpcSrv.GracefulStop(); close(done) }()
		select {
		case <-done:
		case <-ctx.Done():
			s.grpcSrv.Stop()
		}
	}()
	wg.Wait()
	s.replica.close()
	s.log.Info("shutdown complete")
}

func nodeLabel(id uint64) string { return strconv.FormatUint(id, 10) }
