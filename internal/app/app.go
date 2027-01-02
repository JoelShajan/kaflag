package app

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/JoelShajan/kaflag/internal/collector"
	"github.com/JoelShajan/kaflag/internal/config"
	"github.com/JoelShajan/kaflag/internal/server"
)

var Version = "dev"
var BuildDate = "unknown"
var Revision = "unknown"

func Run(args []string) int {
	flags := flag.NewFlagSet("kaflag", flag.ContinueOnError)
	path := flags.String("config", "config.yaml", "Path to YAML configuration")
	version := flags.Bool("version", false, "Print version")
	check := flags.Bool("check-config", false, "Validate configuration and exit")
	port := flags.Int("port", 0, "Override HTTP port")
	level := flags.String("log-level", "", "debug, info, warn, error")
	format := flags.String("log-format", "", "text, json")
	if err := flags.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return 0
		}
		return 2
	}
	// flag stops parsing at the first positional argument. Otherwise a
	// misplaced filename can silently disable a later -check-config.
	if flags.NArg() != 0 {
		fmt.Fprintln(flags.Output(), "unexpected positional argument, use -config PATH for a configuration file")
		return 2
	}
	if *version {
		fmt.Printf("kaflag %s (built %s, revision %s)\n", Version, BuildDate, Revision)
		return 0
	}
	cfg, err := config.LoadFromFile(*path)
	if err != nil {
		slog.Error("Configuration error", "err", err)
		return 1
	}
	flags.Visit(func(f *flag.Flag) {
		if f.Name == "port" {
			cfg.Server.Port = *port
		}
	})
	if *level != "" {
		cfg.Log.Level = *level
	}
	if *format != "" {
		cfg.Log.Format = *format
	}
	if err := cfg.ValidateAndCompile(); err != nil {
		slog.Error("Configuration error", "err", err)
		return 1
	}
	if *check {
		fmt.Println("Configuration is valid")
		return 0
	}
	var logLevel slog.Level
	if err := logLevel.UnmarshalText([]byte(cfg.Log.Level)); err != nil {
		return 1
	}
	opts := &slog.HandlerOptions{Level: logLevel}
	var handler slog.Handler = slog.NewTextHandler(os.Stdout, opts)
	if cfg.Log.Format == "json" {
		handler = slog.NewJSONHandler(os.Stdout, opts)
	}
	logger := slog.New(handler)
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	col, err := collector.NewCollector(cfg, logger)
	if err != nil {
		logger.Error("Collector initialization failed", "err", err)
		return 1
	}
	defer col.Stop()
	col.StartBackgroundPoller(ctx)
	srv := server.NewServer(&cfg.Server, col, logger)
	errors := make(chan error, 1)
	go func() { errors <- srv.Start() }()
	logger.Info("Started kaflag", "version", Version, "build_date", BuildDate)
	code := 0
	select {
	case <-ctx.Done():
	case err := <-errors:
		if err != nil {
			logger.Error("HTTP server failed", "err", err)
			code = 1
		}
	}
	cancel()
	if err := srv.Shutdown(context.Background()); err != nil {
		logger.Error("HTTP shutdown failed", "err", err)
		code = 1
	}
	return code
}
