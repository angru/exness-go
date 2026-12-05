package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"strings"

	exness "github.com/angru/exness-go"
)

func run(ctx context.Context) error {
	credentials, err := exness.NewCredentials(os.Getenv("EXN_API_KEY"), os.Getenv("EXN_PRIVATE_KEY"))
	if err != nil {
		return err
	}
	client, err := exness.NewClient(exness.Config{
		Credentials: credentials, AccountID: os.Getenv("EXN_ACCOUNT_ID"),
		DiscoveryURL: os.Getenv("EXN_DISCOVERY_BASE_URL"),
	})
	if err != nil {
		return err
	}
	defer client.Close()
	kind := os.Getenv("EXN_STREAM")
	if kind == "" {
		kind = "account_state"
	}
	if kind != "account_state" && kind != "instruments" && kind != "hmr" {
		return errors.New("EXN_STREAM must be account_state, instruments or hmr")
	}
	rawNames := os.Getenv("EXN_INSTRUMENTS")
	if rawNames == "" {
		rawNames = "EURUSD"
	}
	names := strings.Split(rawNames, ",")
	options := exness.ServerStreamOptions{MaxReconnects: 3}
	gap := func() { fmt.Println("Gap: invalidate cached state; see README.md for recovery rules.") }
	defer fmt.Println("Stream ended: cached state is no longer current.")
	switch kind {
	case "account_state":
		for event, err := range client.StreamAccountState(ctx, options) {
			if err != nil {
				return err
			}
			if event.Gap != nil {
				gap()
				continue
			}
			fmt.Printf("Account observation %s: equity=%s\n", event.AccountState.EventTime, event.AccountState.Payload.AccountState.Equity)
		}
	case "instruments":
		for event, err := range client.StreamInstruments(ctx, names, options) {
			if err != nil {
				return err
			}
			if event.Gap != nil {
				gap()
				continue
			}
			instrument := event.Instrument
			switch instrument.Action {
			case "del":
				fmt.Printf("Instrument %s: del (remove from cache).\n", instrument.Payload.Instrument)
			case "new", "upd":
				fmt.Printf("Instrument %s: %s (event contains full conditions).\n", instrument.Payload.Instrument, instrument.Action)
			}
		}
	case "hmr":
		for event, err := range client.StreamHMR(ctx, names, options) {
			if err != nil {
				return err
			}
			if event.Gap != nil {
				gap()
				continue
			}
			if event.Snapshot != nil {
				fmt.Printf("Replace HMR baseline with %d periods.\n", len(event.Snapshot.Periods))
			} else {
				fmt.Printf("HMR: upsert %d periods, remove IDs %v from latest baseline.\n", len(event.Update.UpsertedPeriods), event.Update.RemovedPeriodIDs)
			}
		}
	}
	return nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
