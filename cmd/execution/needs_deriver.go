package main

import (
	"errors"
	"log/slog"

	"github.com/claudioed/fulfillment-execution/internal/application/errdesc"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/observability"
)

// errNoLayoutCopy is returned when the equipment policy is shadow or on but
// the layout copy the derivation reads was not built: starting would leave
// every equipment task unconstrained, the unsafe outcome (ADR 0072).
var errNoLayoutCopy = errors.New("equipment requirements: the layout copy is not wired, nothing to derive needs from")

// buildNeedsDeriver builds the creation-time derivation (ADR 0072). It is
// built only in shadow or on, from the SAME lookups the layout consumer fills;
// with the policy off it returns nil, which CreateTask reads as "no
// derivation": no copy is read and tasks are created exactly as before. A
// missing metric is logged, never fatal, like the task counters.
func buildNeedsDeriver(cfg equipmentBootConfig, layout layoutCopyWiring, logger *slog.Logger) (*usecases.NeedsDeriver, error) {
	if cfg.mode != equipmentShadow && cfg.mode != equipmentOn {
		return nil, nil
	}
	if layout.aisles == nil || layout.slots == nil {
		return nil, errNoLayoutCopy
	}
	d := &usecases.NeedsDeriver{
		Policy: usecases.EquipmentPolicy{Mode: usecases.EquipmentMode(cfg.mode), Sites: cfg.sites},
		Aisles: layout.aisles,
		Slots:  layout.slots,
		Logger: logger,
	}
	metrics, err := observability.NewEquipmentMetrics()
	if err != nil {
		logger.Error("equipment metrics unavailable; derived needs will not be counted", "error", errdesc.Safe(err))
	} else {
		d.Observer = metrics
	}
	logger.Info("equipment needs derivation configured", "mode", string(cfg.mode), "sites", cfg.sites)
	return d, nil
}

// wireCreateTask is newCreateTask plus the equipment derivation of the
// policy: the one CreateTask the HTTP surface and the WorkReleased consumer
// share, so every creator derives alike.
func wireCreateTask(cfg equipmentBootConfig, storage storageAdapters, publisher ports.EventPublisher, request *usecases.RequestTransport, layout layoutCopyWiring, logger *slog.Logger) (*usecases.CreateTask, error) {
	needs, err := buildNeedsDeriver(cfg, layout, logger)
	if err != nil {
		return nil, err
	}
	createTask := newCreateTask(storage, publisher, request)
	createTask.Needs = needs
	return createTask, nil
}
