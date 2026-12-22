/*
 * Copyright 2026 ScopeDB, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"go.opentelemetry.io/collector/otelcol"

	"github.com/scopedb/telescope/internal/collector"
	statusapi "github.com/scopedb/telescope/internal/status"
	"github.com/scopedb/telescope/scopedbexporter"
)

func runTelescopeCommand(parent context.Context, args []string, stderr io.Writer) error {
	flags := flag.NewFlagSet("run", flag.ContinueOnError)
	flags.SetOutput(stderr)
	flags.Usage = func() {
		fmt.Fprintln(stderr, "Usage: telescope run [options] [telescope.yaml]")
		fmt.Fprintln(stderr, "\nRun the OTLP-to-ScopeDB data plane from the validated Telescope contract.")
		fmt.Fprintln(stderr, "\nOptions:")
		flags.PrintDefaults()
	}
	bootstrap := addBootstrapFlags(flags)
	httpAddr := flags.String("http-addr", "", "operational HTTP listen address; overrides TELESCOPE_HTTP_ADDR")
	if err := flags.Parse(args); err != nil {
		return err
	}
	configPath, ingestion, err := loadTelescopeConfig(flags, bootstrap)
	if err != nil {
		return err
	}
	printRuntimeWarnings(stderr, ingestion)
	collectorConfigURI, err := collector.ConfigURI(ingestion)
	if err != nil {
		return fmt.Errorf("render Telescope config: %w", err)
	}
	configDigest, err := ingestion.ContractDigest()
	if err != nil {
		return fmt.Errorf("identify Telescope config: %w", err)
	}
	listenAddr := ingestion.HTTPAddr
	if strings.TrimSpace(*httpAddr) != "" {
		listenAddr = strings.TrimSpace(*httpAddr)
	}

	statuses := scopedbexporter.NewStatusRegistry()
	captures := scopedbexporter.NewCaptureRegistry()
	otelCollector, err := collector.New(collectorConfigURI, version, statuses, captures)
	if err != nil {
		return fmt.Errorf("build collector: %w", err)
	}
	operationalServer := statusapi.New(version, configDigest, statuses, captures)
	queueDirectory := ""
	if ingestion.Delivery.Queue.Type == "file" {
		queueDirectory = ingestion.Delivery.Queue.Directory
	}
	operationalServer.ConfigureRuntime(ingestion.Receivers.GRPCAddr, ingestion.Receivers.HTTPAddr, ingestion.Telemetry.MetricsAddr, queueDirectory)
	operationalServer.SetCollectorRunning(func() bool { return otelCollector.GetState() == otelcol.StateRunning })
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	httpServer := &http.Server{
		Addr:              listenAddr,
		Handler:           operationalServer,
		ReadHeaderTimeout: 5 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	defer httpServer.Close()

	fmt.Fprintf(stderr, "telescope starting: version=%s config=%s digest=%s signals=%s\n",
		version,
		configPath,
		configDigest,
		strings.Join(ingestion.EnabledSignals(), ","),
	)

	errCh := make(chan error, 2)
	go func() {
		if err := otelCollector.Run(context.Background()); err != nil {
			errCh <- fmt.Errorf("collector: %w", err)
			return
		}
		errCh <- nil
	}()
	go func() {
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("http: %w", err)
			return
		}
		errCh <- nil
	}()

	readinessDone := make(chan struct{})
	go func() {
		defer close(readinessDone)
		reportReadiness(ctx, operationalServer.Ready, stderr, 200*time.Millisecond, listenAddr, ingestion.Receivers)
	}()

	var runErr error
	remaining := 2
	select {
	case <-ctx.Done():
	case runErr = <-errCh:
		remaining--
	}
	cancel()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), ingestion.ShutdownTimeout)
	defer shutdownCancel()
	// Collector.Shutdown blocks until Run finishes draining, which can outlast shutdown_timeout.
	go otelCollector.Shutdown()
	if err := httpServer.Shutdown(shutdownCtx); err != nil && runErr == nil {
		runErr = fmt.Errorf("shutdown http: %w", err)
	}
	for range remaining {
		select {
		case err := <-errCh:
			runErr = errors.Join(runErr, err)
		case <-shutdownCtx.Done():
			return errors.Join(runErr, fmt.Errorf("shutdown exceeded %s: %w", ingestion.ShutdownTimeout, shutdownCtx.Err()))
		}
	}
	<-readinessDone
	if runErr == nil {
		fmt.Fprintln(stderr, "telescope stopped")
	}

	return runErr
}

func reportReadiness(
	ctx context.Context,
	ready func(context.Context) bool,
	w io.Writer,
	interval time.Duration,
	httpAddr string,
	receivers collector.ReceiverConfig,
) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		if ready(ctx) {
			fmt.Fprintf(
				w,
				"telescope ready: otlp_grpc=%s otlp_http=%s http=%s\n",
				receivers.GRPCAddr,
				receivers.HTTPAddr,
				httpAddr,
			)
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func runAdvanced(ctx context.Context, args []string, stdout io.Writer, stderr io.Writer) error {
	if len(args) == 0 || args[0] != "collector" {
		return errors.New("usage: telescope advanced collector <otelcol command>")
	}
	return runCollector(ctx, args[1:], stdout, stderr)
}

func runCollector(ctx context.Context, args []string, stdout io.Writer, stderr io.Writer) error {
	settings := collector.Settings("", version)
	command := otelcol.NewCommand(settings)
	command.SilenceErrors = true
	command.SetContext(ctx)
	command.SetOut(stdout)
	command.SetErr(stderr)
	command.SetArgs(args)
	return command.Execute()
}
