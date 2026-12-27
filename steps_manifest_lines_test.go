package main_test

// Step definitions of features/package_manifest_lines.feature (ADR 0077).

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"

	"github.com/cucumber/godog"

	"github.com/claudioed/fulfillment-execution/internal/application/ports"
	pack "github.com/claudioed/fulfillment-execution/internal/domain/package"
	"github.com/claudioed/fulfillment-execution/internal/domain/shared"
	"github.com/claudioed/fulfillment-execution/internal/domain/task"
)

func (w *world) registerManifestLinesSteps(sc *godog.ScenarioContext) {
	sc.Step(`^product-master has declared the CASE GTIN "([0-9]+)" of SKU "([^"]*)" with (\d+) units per pack measuring (\d+) x (\d+) x (\d+) mm and (\d+) g$`, w.caseLevelWithDimsDeclared)
	sc.Step(`^Station "([^"]*)" sealed a Package for the claimed Task in the case of SKU "([^"]*)" for a line of (\d+) eaches$`, w.stationSealsInOwnContainer)
	sc.Step(`^a sealed Package "([^"]*)" of order "([^"]*)" is stored with no scan list$`, w.aPackageStoredWithoutScanList)
	sc.Step(`^the "([^"]*)" integration message data is exactly (.+)$`, w.integrationMessageDataIsExactly)
}

func (w *world) caseLevelWithDimsDeclared(gtin, sku string, units, length, width, height, weight int) error {
	_, err := w.rules.packView.UpsertIfNewer(context.Background(), ports.PackRecord{
		GTIN: gtin, SKU: sku, Level: task.PackLevelCase, UnitsPerPack: units, Version: 1,
		Dims: &ports.PackDims{LengthMM: length, WidthMM: width, HeightMM: height, WeightG: weight},
	})
	return err
}

func (w *world) stationSealsInOwnContainer(stationId, sku string, lineQuantity int) error {
	w.handlers.SealPackage.CaseLevels = w.rules.packView
	if err := w.do(http.MethodPost, "/tasks/"+w.claimedTaskId+"/package-seals", map[string]any{
		"stationId": stationId, "contents": []string{sku},
		"shipInOwnContainer": true, "lineQuantity": lineQuantity,
	}); err != nil {
		return err
	}
	if w.status != http.StatusCreated {
		return fmt.Errorf("seal in own container: status %d: %s", w.status, w.body)
	}
	var sealed struct {
		Id string `json:"id"`
	}
	if err := w.decodeLast(&sealed); err != nil {
		return err
	}
	w.packageId = sealed.Id
	return nil
}

// aPackageStoredWithoutScanList rehydrates a sealed package that holds nothing
// this service can describe, as a row written without the data would.
func (w *world) aPackageStoredWithoutScanList(id, orderRef string) error {
	p := pack.Rehydrate(shared.PackageId(id), shared.OrderRef(orderRef), "", pack.Sealed, nil, false, nil, false)
	w.packageId = id
	return w.handlers.RunSlam.Packages.Save(context.Background(), p)
}

func (w *world) integrationMessageDataIsExactly(name, want string) error {
	m, err := w.lastWireMessage(name)
	if err != nil {
		return err
	}
	got, _, err := jsonAt(m.Value, "data")
	if err != nil {
		return err
	}
	wantValue, _, err := jsonAt([]byte(`{"data":`+want+`}`), "data")
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(got, wantValue) {
		raw, _ := json.Marshal(got)
		return fmt.Errorf("%s data = %s, want %s", name, raw, want)
	}
	return nil
}
