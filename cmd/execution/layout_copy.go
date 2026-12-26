package main

import (
	"context"
	"errors"
	"log/slog"
	"strings"

	"github.com/claudioed/fulfillment-execution/internal/application/errdesc"

	inboundkafka "github.com/claudioed/fulfillment-execution/internal/adapters/inbound/kafka"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/layoutcopy"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
)

// parseLayoutConsumerGroup reads FACILITY_LAYOUT_CONSUMER_GROUP (ADR 0073):
// the stable consumer group of the facility-layout consumer, shared by every
// replica. It is required once the equipment policy is shadow or on and
// unused in off (nothing consumes then), so a deployment that never sets the
// policy needs no new variable. The message names the variable and says
// "is required" so the chart test can hold the chart to rendering it.
func parseLayoutConsumerGroup(mode equipmentMode, raw string) (string, error) {
	group := strings.TrimSpace(raw)
	if group == "" && (mode == equipmentShadow || mode == equipmentOn) {
		return "", errors.New("FACILITY_LAYOUT_CONSUMER_GROUP is required when EQUIPMENT_REQUIREMENTS is shadow or on " +
			"(a stable consumer group id for the warehouse.facility.events consumer that fills the layout copy)")
	}
	return group, nil
}

// layoutCopyWiring is what the composition root needs from the layout copy
// (ADR 0073): the two read sides the creation-time derivation will use and the
// facility-layout consumer that feeds them. Its zero value is the policy off:
// nothing is built, no table is read, no goroutine can start.
type layoutCopyWiring struct {
	aisles   ports.AisleAccessLookup
	slots    ports.SlotHandlingUnitLookup
	consumer *inboundkafka.FacilityLayoutConsumer
	close    func()
}

func (w layoutCopyWiring) enabled() bool { return w.consumer != nil }

// buildLayoutCopy applies the policy gate. In off it builds nothing and needs
// no database: tasks and the process behave exactly as before. In shadow and
// on it reads and writes the Postgres copy (migration 0030), dedupes on the
// SAME processed_events store and UnitOfWork the other consumers use, and
// builds (but does not start) the warehouse.facility.events consumer. A
// storage without a Postgres pool is then an error: there is no in-memory copy.
func buildLayoutCopy(cfg equipmentBootConfig, storage storageAdapters, brokers []string, logger *slog.Logger) (layoutCopyWiring, error) {
	if cfg.mode != equipmentShadow && cfg.mode != equipmentOn {
		return layoutCopyWiring{close: func() {}}, nil
	}
	if storage.pool == nil {
		return layoutCopyWiring{}, errNoDatabase
	}
	store := layoutcopy.NewPostgresStore(storage.pool)
	apply := &usecases.ApplyFacilityLayoutEvent{Processed: storage.processedEvents, Copy: store, UnitOfWork: storage.uow}
	consumer, err := inboundkafka.NewFacilityLayoutConsumer(brokers, inboundkafka.FacilityLayoutTopic, cfg.layoutGroup, apply, logger)
	if err != nil {
		return layoutCopyWiring{}, err
	}
	logger.Info("facility-layout copy configured", "mode", string(cfg.mode),
		"topic", inboundkafka.FacilityLayoutTopic, "consumer_group", cfg.layoutGroup)
	return layoutCopyWiring{aisles: store, slots: store, consumer: consumer, close: func() { _ = consumer.Close() }}, nil
}

// startFacilityLayoutConsumer runs the consumer loop in the background and
// returns a channel closed once it has returned. A disabled wiring starts
// nothing and returns nil: the caller then neither watches it for death nor
// waits for it at shutdown (the same convention as the transport members).
func startFacilityLayoutConsumer(w layoutCopyWiring, ctx context.Context, logger *slog.Logger) <-chan struct{} {
	if !w.enabled() {
		return nil
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		logger.Info("facility-layout consumer starting", "topic", inboundkafka.FacilityLayoutTopic)
		if err := w.consumer.Run(ctx); err != nil {
			logger.Error("facility-layout consumer stopped", "error", errdesc.Safe(err))
		}
	}()
	return done
}
