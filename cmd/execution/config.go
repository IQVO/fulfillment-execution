package main

import (
	"errors"
	"fmt"
	"strings"

	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
)

// Boot errors of the mandatory configuration. Each names its variable
// (the real-wiring ADR): the service runs on real Postgres and real Kafka,
// with no default and no degraded mode behind either.
var (
	errNoDatabase          = errors.New("DATABASE_URL is required: this context runs on real Postgres")
	errNoBrokers           = errors.New("KAFKA_BROKERS is required: this context runs on real Kafka")
	errNoWorkReleasedGroup = errors.New("WORK_RELEASED_CONSUMER_GROUP is required: the WorkReleased consumer always runs on real Kafka (a stable consumer group id for the warehouse.work-planning.events consumer)")
)

// bootConfig is the validated mandatory configuration of cmd/execution.
type bootConfig struct {
	databaseURL string
	// migrationsDatabaseURL is a DIRECT (non-pooled, session-mode) Postgres
	// connection string used ONLY for the golang-migrate startup step; it
	// falls back to databaseURL (see openStorage's doc comment and ADR-0031).
	migrationsDatabaseURL string
	// migrationsPath is the golang-migrate source directory (MIGRATIONS_PATH,
	// default "migrations", the directory the image ships).
	migrationsPath    string
	kafkaBrokers      []string
	countTasks        bool
	workReleasedGroup string
	classification    classificationConfig
	interleaving      interleavingConfig
	// packViewGroup is PACK_VIEW_CONSUMER_GROUP (ADR 0054).
	packViewGroup string
	// inventoryStorageURL is INVENTORY_STORAGE_BASE_URL (ADR 0054).
	inventoryStorageURL string
	// transport is the material-flow-control edge (plan 05b): off by default.
	transport transportBootConfig
	// equipment is the equipment-requirements policy (ADR 0072): off by
	// default, parsed and validated here. Off starts nothing; shadow and on
	// start the facility-layout consumer (ADR 0073).
	equipment equipmentBootConfig
}

// parseBrokers splits KAFKA_BROKERS (comma separated), trimming blanks. It
// returns nil when nothing is configured: there is no localhost default.
func parseBrokers(raw string) []string {
	var brokers []string
	for _, b := range strings.Split(raw, ",") {
		if b = strings.TrimSpace(b); b != "" {
			brokers = append(brokers, b)
		}
	}
	return brokers
}

// checkEventPublisher validates EVENT_PUBLISHER. The only publisher is the
// Kafka-backed transactional outbox: unset and "kafka" are accepted (the
// variable is kept because the chart and warehouse-infra set it), "log" and
// anything else is a boot error naming the variable.
func checkEventPublisher(raw string) error {
	raw = strings.TrimSpace(raw)
	if raw == "" || strings.EqualFold(raw, "kafka") {
		return nil
	}
	if strings.EqualFold(raw, "log") {
		return errors.New("EVENT_PUBLISHER=log is not supported: this context publishes to real Kafka")
	}
	return fmt.Errorf("unknown EVENT_PUBLISHER %q: this context publishes to real Kafka (want kafka)", raw)
}

// loadBootConfig reads and validates the mandatory environment of
// cmd/execution. Every problem is reported at once, each naming its
// variable, so the process fails fast at boot, before it opens a connection
// or binds the listener.
func loadBootConfig(env func(string) string) (bootConfig, error) {
	databaseURL := env("DATABASE_URL")
	cfg := bootConfig{
		databaseURL:           databaseURL,
		migrationsDatabaseURL: databaseURL,
		migrationsPath:        "migrations",
		kafkaBrokers:          parseBrokers(env("KAFKA_BROKERS")),
		workReleasedGroup:     strings.TrimSpace(env("WORK_RELEASED_CONSUMER_GROUP")),
	}
	if v := env("MIGRATIONS_DATABASE_URL"); v != "" {
		cfg.migrationsDatabaseURL = v
	}
	if v := env("MIGRATIONS_PATH"); v != "" {
		cfg.migrationsPath = v
	}
	var errs []error
	if cfg.databaseURL == "" {
		errs = append(errs, errNoDatabase)
	}
	if len(cfg.kafkaBrokers) == 0 {
		errs = append(errs, errNoBrokers)
	}
	if cfg.workReleasedGroup == "" {
		errs = append(errs, errNoWorkReleasedGroup)
	}
	errs = append(errs, checkEventPublisher(env("EVENT_PUBLISHER")))
	var err error
	if cfg.classification, err = parseClassificationConfig(env("PRODUCT_CLASSIFICATION_MODE"), env("PRODUCT_CLASSIFICATION_CONSUMER_GROUP")); err != nil {
		errs = append(errs, err)
	}
	if cfg.interleaving, err = parseInterleavingConfig(env("TASK_INTERLEAVING_MODE"), env("TASK_INTERLEAVING_CONSUMER_GROUP")); err != nil {
		errs = append(errs, err)
	}
	if cfg.packViewGroup, err = parsePackViewGroup(env("PACK_VIEW_CONSUMER_GROUP"), env("PRODUCT_CLASSIFICATION_CONSUMER_GROUP")); err != nil {
		errs = append(errs, err)
	}
	if err := checkPickBatchMode(env("PICK_BATCH_MODE")); err != nil {
		errs = append(errs, err)
	}
	// CLAIM_REQUIRES_CHECKIN (ADR 0071): a rule switch, so a typo fails the
	// boot instead of silently running a rule the operator did not choose.
	if _, err := parseClaimRequiresCheckIn(env("CLAIM_REQUIRES_CHECKIN")); err != nil {
		errs = append(errs, err)
	}
	if cfg.inventoryStorageURL = strings.TrimSpace(env("INVENTORY_STORAGE_BASE_URL")); cfg.inventoryStorageURL == "" {
		errs = append(errs, errNoInventoryStorage)
	}
	if cfg.transport, err = parseTransportBootConfig(env); err != nil {
		errs = append(errs, err)
	}
	// EQUIPMENT_REQUIREMENTS, EQUIPMENT_REQUIREMENTS_SITES (ADR 0072) and
	// FACILITY_LAYOUT_CONSUMER_GROUP (ADR 0073): a rule switch, so a typo fails
	// the boot; unset is off.
	if cfg.equipment, err = loadEquipmentBootConfig(env); err != nil {
		errs = append(errs, err)
	}
	// COUNT_TASKS_MODE (ADR 0081): off|on, default off; a typo fails the boot.
	cfg.countTasks, err = parseCountTasksMode(env("COUNT_TASKS_MODE"))
	errs = append(errs, err) // errors.Join drops a nil
	if err := errors.Join(errs...); err != nil {
		return bootConfig{}, fmt.Errorf("invalid configuration: %w", err)
	}
	return cfg, nil
}

// checkPickBatchMode validates PICK_BATCH_MODE (ADR 0063, D5): a typo must
// fail the boot, not silently run the fleet default off — unlike a tuning
// knob, a mode the operator believes is on but is not would poison the
// shadow measurements. Empty is the fleet default (off).
func checkPickBatchMode(v string) error {
	if v == "" {
		return nil
	}
	if _, err := usecases.ParseBatchMode(v); err != nil {
		return fmt.Errorf("PICK_BATCH_MODE: %w", err)
	}
	return nil
}

// parseClaimRequiresCheckIn reads CLAIM_REQUIRES_CHECKIN (ADR 0071): "true"
// or empty (the code default) refuses a claim at a station nobody is
// checked in at, "false" is the operator's switch back to claiming at any
// registered station. Anything else is an error naming the variable.
func parseClaimRequiresCheckIn(v string) (bool, error) {
	switch v {
	case "", "true":
		return true, nil
	case "false":
		return false, nil
	}
	return true, fmt.Errorf("CLAIM_REQUIRES_CHECKIN: %q is not true or false", v)
}

// parseCountTasksMode reads COUNT_TASKS_MODE: unset or "off" refuses COUNT
// work, "on" creates COUNT tasks (ADR 0081).
func parseCountTasksMode(raw string) (bool, error) {
	switch strings.TrimSpace(raw) {
	case "", string(equipmentOff):
		return false, nil
	case "on":
		return true, nil
	default:
		return false, fmt.Errorf("COUNT_TASKS_MODE: %q is not off or on", raw)
	}
}
