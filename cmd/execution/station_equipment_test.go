package main

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/equipmentcopy"
	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/system"
	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/station"
)

// panickingSessions fails the test, and the process, if anything reads it.
type panickingSessions struct{}

func (panickingSessions) ActiveSessionsOf(context.Context, shared.StationId, station.OccupantId, time.Time) ([]ports.EquipmentActiveSession, error) {
	panic("the sessions adapter was read with the equipment policy off")
}

// The station equipment read (ADR 0078) is wired from the same rule as the
// claim: off is the zero value whatever adapter is around, shadow and on carry
// the copy's sessions read next to its grants read.
func TestEquipmentClaims_TheSessionsReadFollowsThePolicyLikeTheGrants(t *testing.T) {
	off, err := equipmentCopyWiring{grants: panickingGrants{}, sessions: panickingSessions{}}.claims(equipmentBootConfig{mode: equipmentOff}, quietLogger())
	if err != nil || off.Sessions != nil || off.Grants != nil {
		t.Fatalf("off = %+v, %v, want the zero value with no copy read reachable", off, err)
	}
	store := equipmentcopy.NewMemoryStore()
	for _, mode := range []equipmentMode{equipmentShadow, equipmentOn} {
		claims, err := equipmentCopyWiring{grants: store, sessions: store}.claims(equipmentBootConfig{mode: mode}, quietLogger())
		if err != nil || claims.Sessions != store {
			t.Fatalf("%s: sessions = %v, %v, want the wired copy", mode, claims.Sessions, err)
		}
	}
}

// buildHandlers gives GET /stations/{stationId}/equipment the very rule the two
// claim paths run, so the read and the claim can never be configured apart.
func TestBuildHandlers_TheStationEquipmentReadSharesTheClaimsRule(t *testing.T) {
	rig := newTransportRig(t, transportBootConfig{})
	w, err := buildTransport(rig.deps)
	if err != nil {
		t.Fatal(err)
	}
	store := equipmentcopy.NewMemoryStore()
	for _, want := range []usecases.EquipmentClaims{
		{Policy: usecases.EquipmentPolicy{Mode: usecases.EquipmentOn, Sites: []string{"WH1"}}, Grants: store, Sessions: store},
		{},
	} {
		h := buildHandlers(rig.deps.storage, rig.deps.publisher, system.Clock{}, nil, nil, nil, nil,
			newCreateTask(rig.deps.storage, rig.deps.publisher, w.request), nil, quietLogger(), nil, w.request, want)
		if h.GetStationEquipment == nil || !reflect.DeepEqual(h.GetStationEquipment.Equipment, want) || !reflect.DeepEqual(h.ClaimNext.Equipment, want) {
			t.Fatalf("read = %+v, claim = %+v, want %+v on both", h.GetStationEquipment, h.ClaimNext.Equipment, want)
		}
	}
}
