package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/serverledge-faas/serverledge/internal/api"
	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/container"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/instrument"
	"github.com/serverledge-faas/serverledge/internal/metrics"
	"github.com/serverledge-faas/serverledge/internal/node"
	"github.com/serverledge-faas/serverledge/internal/registration"
	"github.com/serverledge-faas/serverledge/internal/scheduling"
	"github.com/serverledge-faas/serverledge/internal/telemetry"
	"github.com/serverledge-faas/serverledge/internal/workflow"
)

func main() {
	configFileName := ""
	if len(os.Args) > 1 {
		configFileName = os.Args[1]
	}
	config.ReadConfiguration(configFileName)
	if err := container.ConfigureRuntimes(); err != nil {
		log.Fatalf("Invalid configuration: %v", err)
	}

	if err := function.InitCodeStorage(); err != nil {
		log.Fatalf("Invalid configuration: %v", err)
	}

	//setting up cache parameters
	api.CacheSetup()

	// register to etcd, this way server is visible to the others under a given local area
	myArea := config.GetString(config.REGISTRY_AREA, "ROME")
	myId := config.GetString(config.REGISTRY_NODE_ID, "")
	if myId == "" {
		node.LocalNode = node.NewRandomIdentifier(myArea)
	} else {
		node.LocalNode = node.NewIdentifier(myId, myArea)
	}
	log.Printf("Local node id: %s (arch: %v)", node.LocalNode.String(), node.LocalNode.Arch)

	myArch := config.GetString(config.NODE_ARCHITECTURE, "")
	if myArch != "" {
		node.LocalNode.Arch = myArch // otherwise, the auto-detected value is kept
	}

	if config.GetBool(config.FIRECRACKER_ENABLED, false) {
		if _, err := container.InitFirecrackerFactory(); err != nil {
			log.Fatalf("Cannot enable Firecracker: %v", err)
		}
		node.LocalNode.Firecracker = true
	}

	err := registration.RegisterNode()
	if err != nil {
		log.Fatal(err)
	}

	metrics.Init()

	if config.GetBool(config.TRACING_ENABLED, false) {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
		defer stop()

		tracesOutfile := config.GetString(config.TRACING_OUTFILE, "")
		if len(tracesOutfile) < 1 {
			tracesOutfile = fmt.Sprintf("traces-%s.json", time.Now().Format("20060102-150405"))
		}
		log.Printf("Enabling tracing to %s\n", tracesOutfile)
		otelShutdown, err := telemetry.SetupOTelSDK(ctx, tracesOutfile)
		if err != nil {
			log.Fatal(err)
		}
		// Handle shutdown properly so nothing leaks.
		defer func() {
			err = errors.Join(err, otelShutdown(context.Background()))
		}()
	}

	if config.GetBool(config.INSTRUMENTATION_ENABLED, false) {
		logFile := config.GetString(config.INSTRUMENTATION_LOG, "")
		if logFile == "" {
			logFile = fmt.Sprintf("events-%s.jsonl", time.Now().Format("20060102-150405"))
		}
		locks := config.GetBool(config.INSTRUMENTATION_LOCKS, true)
		log.Printf("Enabling instrumentation, event log: %s (lock events: %v)\n", logFile, locks)
		err := instrument.Enable(logFile, instrument.Options{Locks: locks, Start: map[string]any{
			"node": node.LocalNode.Key, "area": node.LocalNode.Area}})
		if err != nil {
			log.Fatal(err)
		}
	}

	e := echo.New()

	// Register a signal handler to cleanup things on termination
	api.RegisterTerminationHandler(e)

	// Function scheduling policy
	schedulingPolicy := api.CreateSchedulingPolicy()
	go scheduling.Run(schedulingPolicy)

	// Workflow offloading policy
	workflow.CreateOffloadingPolicy()

	err = registration.StartMonitoring()
	if err != nil {
		log.Fatal(err)
	}

	api.StartAPIServer(e)

}
