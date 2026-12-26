//go:build integration

package postgres_test

import (
	"context"
	"testing"

	"github.com/claudioed/fulfillment-execution/internal/adapters/outbound/postgres"
	pack "github.com/claudioed/fulfillment-execution/internal/domain/package"
)

// ADR 0077: the case's units per pack round-trips with the own container, and
// a row written without it (NULL) reads back as unknown, so no lines.
func TestPackageRepo_OwnContainerUnitsPerPackRoundTrips(t *testing.T) {
	pool := outboxDB(t)
	repo := postgres.NewPackageRepo(pool)
	ctx := context.Background()

	p := pack.New("pkg-case", "order-case", "task-case", false, false)
	if err := p.ScanItem("sku-1"); err != nil {
		t.Fatalf("ScanItem: %v", err)
	}
	if err := p.WithOwnContainer(pack.OwnContainer{
		Source: pack.ContainerSourceCase, GTIN: "10012345678902", UnitsPerPack: 12,
		Dims: pack.Dimensions{LengthMM: 400, WidthMM: 300, HeightMM: 200, WeightG: 6500},
	}); err != nil {
		t.Fatalf("WithOwnContainer: %v", err)
	}
	if err := p.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if err := repo.Save(ctx, p); err != nil {
		t.Fatalf("Save: %v", err)
	}

	got, err := repo.FindById(ctx, "pkg-case")
	if err != nil {
		t.Fatalf("FindById: %v", err)
	}
	if got.OwnContainer() == nil || *got.OwnContainer() != *p.OwnContainer() {
		t.Fatalf("own container = %+v, want %+v", got.OwnContainer(), p.OwnContainer())
	}

	if _, err := pool.Exec(ctx, `UPDATE packages SET container_units_per_pack = NULL WHERE id = 'pkg-case'`); err != nil {
		t.Fatalf("clear units per pack: %v", err)
	}
	old, err := repo.FindById(ctx, "pkg-case")
	if err != nil {
		t.Fatalf("FindById(old row): %v", err)
	}
	if old.OwnContainer() == nil || old.OwnContainer().UnitsPerPack != 0 || old.Lines() != nil {
		t.Fatalf("old row: container %+v lines %+v, want units 0 and no lines", old.OwnContainer(), old.Lines())
	}
}
