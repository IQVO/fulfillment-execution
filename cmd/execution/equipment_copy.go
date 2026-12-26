package main

import (
	"context"
	"errors"
	"log/slog"
	"strings"

	"github.com/claudioed/fulfillment-execution/internal/application/errdesc"

	inboundkafka "github.com/claudioed/fulfillment-execution/internal/adapters/inbound/kafka"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/equipmentcopy"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/observability"
)

// errNoEquipmentCopy is returned when the equipment policy is shadow or on but
// the copy the claim reads was not built: matching with no grants would refuse
// every equipment task (ADR 0072).
var errNoEquipmentCopy = errors.New("equipment requirements: the equipment copy is not wired, nothing to grant a station's capabilities from")

// parseEquipmentConsumerGroup reads EQUIPMENT_CONSUMER_GROUP (ADR 0074): the
// stable consumer group of the equipment-management consumer, shared by every
// replica. It is required once the equipment policy is shadow or on and unused
// in off (nothing consumes then), so a deployment that never sets the policy
// needs no new variable. The message names the variable and says "is required"
// so the chart test can hold the chart to rendering it.
func parseEquipmentConsumerGroup(mode equipmentMode, raw string) (string, error) {
	group := strings.TrimSpace(raw)
	if group == "" && (mode == equipmentShadow || mode == equipmentOn) {
		return "", errors.New("EQUIPMENT_CONSUMER_GROUP is required when EQUIPMENT_REQUIREMENTS is shadow or on " +
			"(a stable consumer group id for the warehouse.equipment-management.events consumer that fills the equipment copy)")
	}
	return group, nil
}

// equipmentCopyWiring is what the composition root needs from the equipment
// copy (ADR 0074): the grants the claim reads and the equipment-management
// consumer that feeds them. Its zero value is the policy off: nothing is
// built, no table is read, no goroutine can start.
type equipmentCopyWiring struct {
	grants   ports.EquipmentGrants
	consumer *inboundkafka.EquipmentConsumer
	close    func()
}

func (w equipmentCopyWiring) enabled() bool { return w.consumer != nil }

// buildEquipmentCopy applies the policy gate. In off it builds nothing and
// needs no database: claims and the process behave exactly as before. In
// shadow and on it reads and writes the Postgres copy (migration 0031), dedupes
// on the SAME processed_events store and UnitOfWork the other consumers use,
// and builds (but does not start) the warehouse.equipment-management.events
// consumer. A storage without a Postgres pool is then an error: there is no
// in-memory copy at runtime.
func buildEquipmentCopy(cfg equipmentBootConfig, storage storageAdapters, brokers []string, logger *slog.Logger) (equipmentCopyWiring, error) {
	if cfg.mode != equipmentShadow && cfg.mode != equipmentOn {
		return equipmentCopyWiring{close: func() {}}, nil
	}
	if storage.pool == nil {
		return equipmentCopyWiring{}, errNoDatabase
	}
	store := equipmentcopy.NewPostgresStore(storage.pool)
	apply := &usecases.ApplyEquipmentEvent{Processed: storage.processedEvents, Copy: store, UnitOfWork: storage.uow}
	consumer, err := inboundkafka.NewEquipmentConsumer(brokers, inboundkafka.EquipmentTopic, cfg.equipmentGroup, apply, logger)
	if err != nil {
		return equipmentCopyWiring{}, err
	}
	logger.Info("equipment copy configured", "mode", string(cfg.mode),
		"topic", inboundkafka.EquipmentTopic, "consumer_group", cfg.equipmentGroup)
	return equipmentCopyWiring{grants: store, consumer: consumer, close: func() { _ = consumer.Close() }}, nil
}

// claims is the equipment rule ClaimNext and FormWorkBatch run (ADR 0072): the
// zero value, which is the policy off, unless the policy is shadow or on. In
// off nothing of the copy reaches the use cases, so no grants are read and no
// answer changes. A missing copy under an active policy is a wiring error, not
// a silent open or closed claim path. A missing counter is logged, never fatal,
// like the task counters.
func (w equipmentCopyWiring) claims(cfg equipmentBootConfig, logger *slog.Logger) (usecases.EquipmentClaims, error) {
	if cfg.mode != equipmentShadow && cfg.mode != equipmentOn {
		return usecases.EquipmentClaims{}, nil
	}
	if w.grants == nil {
		return usecases.EquipmentClaims{}, errNoEquipmentCopy
	}
	claims := usecases.EquipmentClaims{
		Policy: usecases.EquipmentPolicy{Mode: usecases.EquipmentMode(cfg.mode), Sites: cfg.sites},
		Grants: w.grants,
	}
	metrics, err := observability.NewEquipmentMetrics()
	if err != nil {
		logger.Error("equipment metrics unavailable; claim refusals will not be counted", "error", errdesc.Safe(err))
	} else {
		claims.Observer = metrics
	}
	logger.Info("equipment claim rule configured", "mode", string(cfg.mode), "sites", cfg.sites)
	return claims, nil
}

// startEquipmentConsumer runs the consumer loop in the background and returns
// a channel closed once it has returned. A disabled wiring starts nothing and
// returns nil: the caller then neither watches it for death nor waits for it at
// shutdown (the same convention as the layout consumer).
func startEquipmentConsumer(w equipmentCopyWiring, ctx context.Context, logger *slog.Logger) <-chan struct{} {
	if !w.enabled() {
		return nil
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		logger.Info("equipment consumer starting", "topic", inboundkafka.EquipmentTopic)
		if err := w.consumer.Run(ctx); err != nil {
			logger.Error("equipment consumer stopped", "error", errdesc.Safe(err))
		}
	}()
	return done
}

// wireEquipmentCopy builds the equipment copy and the rule the claim paths run
// over it (a pair run() needs together; extracted from lookupSources for its
// size). On error nothing is left open.
func wireEquipmentCopy(cfg equipmentBootConfig, storage storageAdapters, brokers []string, logger *slog.Logger) (equipmentCopyWiring, usecases.EquipmentClaims, error) {
	copyWiring, err := buildEquipmentCopy(cfg, storage, brokers, logger)
	if err != nil {
		return equipmentCopyWiring{}, usecases.EquipmentClaims{}, err
	}
	claims, err := copyWiring.claims(cfg, logger)
	if err != nil {
		copyWiring.close()
		return equipmentCopyWiring{}, usecases.EquipmentClaims{}, err
	}
	return copyWiring, claims, nil
}
