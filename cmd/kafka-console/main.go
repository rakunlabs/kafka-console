package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/rakunlabs/into"
	"github.com/rakunlabs/logi"
	"github.com/rakunlabs/tell"

	"github.com/rakunlabs/kafka-console/internal/config"
	"github.com/rakunlabs/kafka-console/internal/kafka"
	"github.com/rakunlabs/kafka-console/internal/metrics"
	"github.com/rakunlabs/kafka-console/internal/server"
)

// Set by the linker; the version goes straight into config.Version.
var (
	commit = "-"
	date   = "-"
)

func main() {
	into.Init(run,
		into.WithLogger(logi.InitializeLog(logi.WithCaller(false))),
		into.WithMsgf("%s version:[%s] commit:[%s] date:[%s]", config.ServiceName, config.Version, commit, date),
	)
}

func run(ctx context.Context) error {
	cfg, err := config.Load(ctx)
	if err != nil {
		return fmt.Errorf("load config; %w", err)
	}

	collector, err := tell.New(ctx, cfg.Telemetry)
	if err != nil {
		return fmt.Errorf("init telemetry; %w", err)
	}
	defer func() {
		if err := collector.Shutdown(); err != nil {
			slog.Warn("telemetry shutdown", "error", err)
		}
	}()

	registry, err := kafka.NewRegistry(cfg)
	if err != nil {
		return fmt.Errorf("connect clusters; %w", err)
	}
	defer registry.Close()

	if cfg.KafkaMetrics.Enabled {
		stop, err := startKafkaMetrics(ctx, cfg, collector, registry)
		if err != nil {
			return fmt.Errorf("kafka metrics; %w", err)
		}
		defer stop()
	}

	ui, err := server.UI()
	if err != nil {
		return fmt.Errorf("load ui; %w", err)
	}

	if err := server.Start(ctx, cfg, registry, ui); err != nil {
		return fmt.Errorf("start server; %w", err)
	}

	return nil
}

func startKafkaMetrics(ctx context.Context, cfg *config.Config, collector *tell.Collector, registry *kafka.Registry) (func(), error) {
	if collector.IsMetricNoop() {
		slog.Warn("kafka_metrics is enabled but telemetry has no metric collector: set telemetry.collector or OTEL_EXPORTER_OTLP_ENDPOINT; cluster metrics are not exported")

		return func() {}, nil
	}

	sources := make(map[string]metrics.Source, len(registry.All()))
	for name, c := range registry.All() {
		sources[name] = c
	}

	exporter, err := metrics.New(cfg.KafkaMetrics, config.Version, collector.MeterProvider, sources, registry.Names(), metrics.SeriesLimit())
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithCancel(ctx)
	exporter.Start(ctx)

	slog.Info("kafka metrics exporting", "namespace", cfg.KafkaMetrics.Namespace, "interval", cfg.KafkaMetrics.Interval)

	return func() {
		cancel()

		if err := exporter.Close(); err != nil && !errors.Is(err, context.Canceled) {
			slog.Warn("kafka metrics: close", "error", err)
		}
	}, nil
}
