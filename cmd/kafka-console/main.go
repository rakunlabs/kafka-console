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
	"github.com/rakunlabs/kafka-console/internal/peers"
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

	// The background work ends with this context before the deferred
	// closes below wait for it, so a signal and a startup error alike stop
	// it first.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	group, err := peers.New(ctx, cfg.Peers)
	if err != nil {
		return err
	}
	defer func() {
		cancel()

		if err := group.Close(); err != nil {
			slog.Warn("peers: leave", "error", err)
		}
	}()

	if group != nil && !cfg.KafkaMetrics.Enabled {
		slog.Warn("peers is enabled but kafka_metrics is not: the instances join each other with nothing to share")
	}

	if cfg.KafkaMetrics.Enabled {
		stop, err := startKafkaMetrics(ctx, cfg, collector, registry, group)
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

// kafkaMetricsLock is the leadership the Kafka metrics are read under.
const kafkaMetricsLock = "kafka-console-kafka-metrics"

func startKafkaMetrics(ctx context.Context, cfg *config.Config, collector *tell.Collector, registry *kafka.Registry, group *peers.Group) (func(), error) {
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

	// With peers, only the leader reads and exports; the others wait to
	// take over. The exporter's Close waits for a running export before
	// the clusters it reads are closed.
	if group != nil {
		group.Lead(ctx, kafkaMetricsLock, exporter.Run)
	} else {
		exporter.Start(ctx)
	}

	slog.Info("kafka metrics exporting", "namespace", cfg.KafkaMetrics.Namespace, "interval", cfg.KafkaMetrics.Interval, "leader_only", group != nil)

	return func() {
		cancel()

		if err := exporter.Close(); err != nil && !errors.Is(err, context.Canceled) {
			slog.Warn("kafka metrics: close", "error", err)
		}
	}, nil
}
