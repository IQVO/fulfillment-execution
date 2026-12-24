package main_test

// Step definitions for the creation-time derivation of equipment needs (ADR
// 0072 decision 5): they put the policy and an in-memory copy of the
// facility-layout facts on the CreateTask the scenario's REST handlers and
// WorkReleased consumer share, so every creation path derives alike. The
// scenario world wires no deriver (the policy is off), so a feature that does
// not use these steps is untouched.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/layoutcopy"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/equipmentneed"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
	"github.com/cucumber/godog"
)

// needsState is the scenario's layout copy and what the derivation did.
type needsState struct {
	store      *layoutcopy.MemoryStore
	reads      int
	unreadable bool
	derived    []string // "<TYPE> <need>"
}

// scenarioLayout reads the in-memory copy, counts reads and can be made to
// fail like a database that is down.
type scenarioLayout struct{ s *needsState }

func (l scenarioLayout) AccessProfileOf(ctx context.Context, aisleId string) (equipmentneed.AisleProfile, bool, error) {
	l.s.reads++
	if l.s.unreadable {
		return equipmentneed.AisleProfile{}, false, errors.New("layout copy unavailable")
	}
	return l.s.store.AccessProfileOf(ctx, aisleId)
}

func (l scenarioLayout) HandlingUnitOf(ctx context.Context, code string) (string, bool, error) {
	l.s.reads++
	if l.s.unreadable {
		return "", false, errors.New("layout copy unavailable")
	}
	return l.s.store.HandlingUnitOf(ctx, code)
}

func (s *needsState) NeedDerived(_ context.Context, tt task.Type, need shared.Capability) {
	s.derived = append(s.derived, string(tt)+" "+string(need))
}

func (s *needsState) NeedsReadFailed(context.Context, task.Type) {}

var _ ports.EquipmentNeedsObserver = (*needsState)(nil)

func (w *world) layout() *needsState {
	if w.needs == nil {
		w.needs = &needsState{store: layoutcopy.NewMemoryStore()}
	}
	return w.needs
}

func (w *world) equipmentNeedsAreDerived(mode, sitesCSV string) error {
	s := w.layout()
	l := scenarioLayout{s}
	w.handlers.CreateTask.Needs = &usecases.NeedsDeriver{
		Policy:   usecases.EquipmentPolicy{Mode: usecases.EquipmentMode(mode), Sites: splitList(sitesCSV)},
		Aisles:   l,
		Slots:    l,
		Observer: s,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	return nil
}

func (w *world) layoutDeclaresAisle(aisleId, level, class string) error {
	_, err := w.layout().store.ReplaceAisleAccess(context.Background(), ports.AisleAccessRecord{
		AisleId: aisleId, SiteCode: strings.SplitN(aisleId, "-", 2)[0], LevelAccess: map[string]string{level: class}, DeclaredAt: time.Now(),
	})
	return err
}

func (w *world) layoutDeclaresSlot(code, unit string) error {
	_, err := w.layout().store.SetSlotHandlingUnit(context.Background(), ports.SlotHandlingUnitRecord{LocationCode: code, HandlingUnit: unit, At: time.Now()})
	return err
}

func (w *world) layoutCopyReadable(readable bool) error {
	w.layout().unreadable = !readable
	return nil
}

func (w *world) layoutCopyWasReadTimes(want int) error {
	if got := w.layout().reads; got != want {
		return fmt.Errorf("the layout copy was read %d times, want %d", got, want)
	}
	return nil
}

func (w *world) derivationCounted(need, taskType string) error {
	if !slices.Contains(w.layout().derived, taskType+" "+need) {
		return fmt.Errorf("the derivation did not count %s for %s: %v", need, taskType, w.layout().derived)
	}
	return nil
}

func (w *world) registerNeedsDerivationSteps(sc *godog.ScenarioContext) {
	sc.Step(`^equipment needs are derived with the policy "(off|shadow|on)"(?: for sites "([^"]*)")?$`, w.equipmentNeedsAreDerived)
	sc.Step(`^facility-layout has declared aisle "([^"]*)" with level "([^"]*)" reached by "([^"]*)"$`, w.layoutDeclaresAisle)
	sc.Step(`^facility-layout has declared that slot "([^"]*)" takes "([^"]*)"$`, w.layoutDeclaresSlot)
	sc.Step(`^the layout copy cannot be read$`, func() error { return w.layoutCopyReadable(false) })
	sc.Step(`^the layout copy can be read again$`, func() error { return w.layoutCopyReadable(true) })
	sc.Step(`^the layout copy was read (\d+) times$`, w.layoutCopyWasReadTimes)
	sc.Step(`^the derivation counted the need "([^"]*)" for "([^"]*)"$`, w.derivationCounted)
}
