package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/catdevman/sfn-local/internal/api"
	"github.com/catdevman/sfn-local/internal/connection"
	"github.com/catdevman/sfn-local/internal/exec"
	"github.com/catdevman/sfn-local/internal/mock"
	"github.com/catdevman/sfn-local/internal/sdk"
	"github.com/catdevman/sfn-local/internal/store"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	os.Exit(run(os.Args[1:], os.LookupEnv, os.Stdout, os.Stderr, ctx))
}

func run(args []string, getenv func(string) (string, bool), stdout, stderr io.Writer, ctx context.Context) int {
	fmt.Fprintln(stdout, Name+" "+Version)
	cfg, err := parseArgs(args, getenv)
	if errors.Is(err, errHelp) {
		fmt.Fprint(stdout, helpText())
		return 0
	}
	if errors.Is(err, errVersion) {
		fmt.Fprintln(stdout, Name+" "+Version)
		return 0
	}
	if err != nil {
		fmt.Fprintln(stderr, err.Error())
		fmt.Fprint(stderr, helpText())
		return 1
	}
	if cfg.WaitInvalid {
		fmt.Fprintf(stderr, "invalid wait time scale %q\n", cfg.WaitRaw)
	}
	cfg.Outbound, err = sdk.LoadOutbound(ctx, getenv)
	if err != nil {
		fmt.Fprintln(stderr, err.Error())
		return 1
	}
	if cfg.Outbound.Credentials == nil {
		fmt.Fprintln(stdout, "Failed to load credentials, default to dummy credentials...")
		cfg.Outbound.Credentials = credentials.NewStaticCredentialsProvider("abcd", "1234", "")
	}
	if len(cfg.Outbound.Sources) > 0 {
		fmt.Fprintln(stdout, "Outbound calls use "+strings.Join(cfg.Outbound.Sources, ", "))
	}
	return serve(ctx, cfg, stdout, stderr)
}

func waitScale(v *float64) *float32 {
	if v == nil {
		return nil
	}
	s := float32(math.Abs(*v))
	return &s
}

// consoleURL is the page printed at startup. A wildcard bind is shown as
// loopback. An IPv6 address is bracketed.
func consoleURL(bind string, port int) string {
	host := bind
	switch host {
	case "", "0.0.0.0", "::", "[::]":
		host = "127.0.0.1"
	}
	if strings.Contains(host, ":") && !strings.HasPrefix(host, "[") {
		host = "[" + host + "]"
	}
	return fmt.Sprintf("http://%s:%d/dashboard", host, port)
}

func serve(ctx context.Context, cfg Config, stdout, stderr io.Writer) int {
	if ctx == nil {
		ctx = context.Background()
	}
	surface, err := api.LoadSurface()
	if err != nil {
		fmt.Fprintf(stderr, "surface: %v\n", err)
		return 1
	}
	ln, err := net.Listen("tcp", net.JoinHostPort(cfg.BindAddress, fmt.Sprintf("%d", cfg.Port)))
	if err != nil {
		fmt.Fprintf(stderr, "listen: %v\n", err)
		return 1
	}
	tcp, ok := ln.Addr().(*net.TCPAddr)
	port := cfg.Port
	if ok {
		port = tcp.Port
	}
	fmt.Fprintf(stdout, "Starting server on port %d with account %s, region %s, bind address %s\n",
		port, cfg.Account, cfg.Region, cfg.BindAddress)
	fmt.Fprintf(stdout, "Console at %s\n", consoleURL(cfg.BindAddress, port))
	logOut := &syncWriter{w: stdout}
	st := store.New()
	runner := &exec.Runner{
		Store:                 st,
		Log:                   logOut,
		WaitScale:             waitScale(cfg.WaitTimeScale),
		Mocks:                 &mock.Repo{Path: cfg.MockConfig},
		LambdaEndpoint:        cfg.LambdaEndpoint,
		StepFunctionsEndpoint: cfg.StepFunctionsEndpoint,
		APIGatewayEndpoint:    cfg.APIGatewayEndpoint,
		HTTPClient:            cfg.Outbound.HTTPClient,
		JarContext:            cfg.Profile == api.ProfileSFNLocal,
		Region:                cfg.Region,
		Account:               cfg.Account,
		SDK: sdk.New(sdk.Config{
			Region:            cfg.Region,
			HTTPClient:        cfg.Outbound.HTTPClient,
			Credentials:       cfg.Outbound.Credentials,
			DisableHostPrefix: cfg.Outbound.DisableHostPrefix,
			Endpoints:         cfg.SDKEndpoints,
		}),
	}
	runner.Connections = &connection.Resolver{Path: cfg.ConnectionsConfig, SDK: runner.SDK, HTTPClient: cfg.Outbound.HTTPClient}
	st.OnDrop = runner.Forget
	go exec.Sweep(ctx, st)
	srv := &http.Server{
		Handler: &api.Server{
			Handlers: &api.Service{
				Store:   st,
				Runner:  runner,
				Account: cfg.Account,
				Region:  cfg.Region,
				Profile: cfg.Profile,
				Log:     logOut,
			},
			Surface: surface,
			Profile: cfg.Profile,
			Log:     logOut,
		},
		ReadHeaderTimeout: 10 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() {
		err := srv.Serve(ln)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		errCh <- err
	}()
	select {
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
		for _, done := range st.CancelAll() {
			select {
			case <-done:
			case <-shutdown.Done():
			}
		}
		err = <-errCh
	case err = <-errCh:
	}
	if err != nil {
		fmt.Fprintf(stderr, "serve: %v\n", err)
		return 1
	}
	return 0
}

type syncWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (s *syncWriter) Write(p []byte) (int, error) {
	if s == nil || s.w == nil {
		return len(p), nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.Write(p)
}
