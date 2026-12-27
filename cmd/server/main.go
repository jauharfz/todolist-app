package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/devops-sprint/opsboard/internal/app"
	"github.com/devops-sprint/opsboard/internal/store"
)

// buildVersion can be overridden at compile time via -ldflags="-X main.buildVersion=sha-xxxxxxx"
var buildVersion = "v1.0.0"

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	port := envOr("PORT", "8080")
	podName := envOr("HOSTNAME", "opsboard-local")
	version := envOr("APP_VERSION", buildVersion)
	environment := envOr("ENVIRONMENT", "production")
	dsn := resolveDSN()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	st := initStore(ctx, dsn, podName)
	defer func() { _ = st.Close() }()

	appSrv := app.NewServer(app.Config{
		PodName:     podName,
		Version:     version,
		Environment: environment,
	}, st)

	// Contract #1: Bind 0.0.0.0:<PORT> so Kubernetes kubelet probes and Ingress-Nginx reach the Pod
	httpSrv := &http.Server{
		Addr:              "0.0.0.0:" + port,
		Handler:           appSrv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		slog.Info("opsboard server listening",
			"addr", httpSrv.Addr,
			"pod", podName,
			"version", version,
			"environment", environment,
			"storage", st.Backend(),
		)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		slog.Info("received shutdown signal, draining connections...", "pod", podName)
	case err := <-errCh:
		if err != nil {
			slog.Error("server exited with error", "error", err)
			os.Exit(1)
		}
		return
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		slog.Error("graceful shutdown failed", "error", err)
		os.Exit(1)
	}
	slog.Info("opsboard stopped cleanly", "pod", podName)
}

// initStore connects to PostgreSQL with bounded startup retries (handling simultaneous Pod + DB boot in K8s),
// or uses in-memory storage when DATABASE_URL is unset (for local/CI smoke tests).
func initStore(ctx context.Context, dsn, podName string) store.Store {
	if dsn == "" {
		slog.Info("no DATABASE_URL configured; starting in thread-safe in-memory mode")
		return store.NewMemoryStore(podName)
	}

	var lastErr error
	for attempt := 1; attempt <= 10; attempt++ {
		attemptCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		pgStore, err := store.NewPostgresStore(attemptCtx, dsn)
		cancel()
		if err == nil {
			slog.Info("connected to PostgreSQL and verified schema", "attempt", attempt)
			return pgStore
		}
		lastErr = err
		slog.Warn("waiting for PostgreSQL readiness...", "attempt", attempt, "error", err)
		select {
		case <-time.After(1500 * time.Millisecond):
		case <-ctx.Done():
			os.Exit(1)
		}
	}

	slog.Error("could not connect to PostgreSQL after 10 attempts", "error", lastErr)
	os.Exit(1)
	return nil
}

func resolveDSN() string {
	if dsn := strings.TrimSpace(os.Getenv("DATABASE_URL")); dsn != "" {
		return dsn
	}
	host := strings.TrimSpace(os.Getenv("DB_HOST"))
	user := strings.TrimSpace(os.Getenv("POSTGRES_USER"))
	pass := os.Getenv("POSTGRES_PASSWORD")
	db := envOr("DB_NAME", "appdb")
	port := envOr("DB_PORT", "5432")
	if host != "" && user != "" {
		u := &url.URL{
			Scheme: "postgres",
			User:   url.UserPassword(user, pass),
			Host:   fmt.Sprintf("%s:%s", host, port),
			Path:   "/" + db,
		}
		return u.String()
	}
	return ""
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}
