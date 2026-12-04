//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	neturl "net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
	"gopkg.in/yaml.v3"

	inboundkafka "github.com/claudioed/fulfillment-execution/internal/adapters/inbound/kafka"
)

// The real WCS floor of plan 05b Task 9 (decision D12), mirroring
// material-flow-control's `startFloor` (cmd/api/e2e_floor_integration_test.go
// at v0.1.1): the four RELEASED WCS images (material-flow-control,
// asrs-control, amr-fleet-control, equipment-emulator), each built from its
// pinned commit by CI's `integration` job (never pulled: GHCR is amd64-only,
// and the host may be arm64), plus Postgres, Kafka and Mosquitto, all on ONE
// docker network. The test process keeps the mapped 127.0.0.1 ports (the
// service under test runs in-process); the containers reach Postgres and
// Kafka by their network aliases "postgres" and "kafka".
//
// The images come from environment variables whose absence is a t.Fatal,
// never a skip (a skipped e2e reads as green):
//
//	MATERIAL_FLOW_CONTROL_IMAGE, ASRS_CONTROL_IMAGE, AMR_FLEET_CONTROL_IMAGE,
//	EQUIPMENT_EMULATOR_IMAGE, AMR_FLEET_CONTROL_MAP (amr-fleet-control's
//	config/map.example.yaml at the pinned commit).
//
// Locally: scripts/e2e-wcs-images.sh builds the four images from the pinned
// commits and prints the exports; the command is
//
//	go test -tags=integration ./cmd/execution -run WCS -race -count=1 -timeout 25m

const (
	mfcTopic         = "warehouse.material-flow-control.events"
	fulfillmentTopic = "warehouse.fulfillment.events"
	asrsLocation     = "WH1-AUTO-ASRS-ASRS1-00-00-S"
	decantLocation   = "WH1-RCV-DEC1"
	forwardLocation  = "WH1-FWD-FWD1"
	asrsBin          = "WH1-AUTO-ASRS-ASRS1-01-01-A" // an AutomatedStorage slot of ASRS1
)

// wcsEnv is a required environment variable of CI's integration job.
func wcsEnv(t *testing.T, name string) string {
	t.Helper()
	v := os.Getenv(name)
	if v == "" {
		t.Fatalf("%s is required: CI's integration job builds the image from the pinned commit; locally run scripts/e2e-wcs-images.sh (see the header of e2e_wcs_floor_integration_test.go)", name)
	}
	return v
}

// wcsFloor is the running floor: the endpoints the test process uses.
type wcsFloor struct {
	t          *testing.T
	net        string
	pgDSN      func(db string, inNetwork bool) string
	brokers    []string // mapped, for the test process (127.0.0.1)
	mfc        string   // http://127.0.0.1:<port>
	emu        string
	httpClient *http.Client
	n          int
	due        string
}

// internalBroker is the broker for a CONTAINER on the network.
const internalBroker = "kafka:9092"

// startWCSFloor boots the whole floor. Topics are created BEFORE any
// consumer joins (the kafka-go group-consumer lesson of e2e_integration_test.go).
func startWCSFloor(t *testing.T) *wcsFloor {
	t.Helper()
	ctx := context.Background()
	mfcImage := wcsEnv(t, "MATERIAL_FLOW_CONTROL_IMAGE")
	asrsImage := wcsEnv(t, "ASRS_CONTROL_IMAGE")
	amrImage := wcsEnv(t, "AMR_FLEET_CONTROL_IMAGE")
	emuImage := wcsEnv(t, "EQUIPMENT_EMULATOR_IMAGE")
	amrMap := wcsEnv(t, "AMR_FLEET_CONTROL_MAP")

	nw, err := network.New(ctx)
	if err != nil {
		t.Fatalf("create the floor network: %v", err)
	}
	t.Cleanup(func() { _ = nw.Remove(context.Background()) })
	f := &wcsFloor{t: t, net: nw.Name, httpClient: &http.Client{Timeout: 15 * time.Second}, due: time.Now().Add(time.Hour).UTC().Format(time.RFC3339)}

	pg, err := tcpostgres.Run(ctx, "postgres:16-alpine", tcpostgres.WithDatabase("postgres"), tcpostgres.WithUsername("wcs"),
		tcpostgres.WithPassword("wcs"), network.WithNetwork([]string{"postgres"}, nw),
		testcontainers.WithWaitStrategy(wait.ForLog("database system is ready to accept connections").WithOccurrence(2).WithStartupTimeout(90*time.Second)))
	if err != nil {
		t.Fatalf("start postgres: %v", err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(pg) })
	base, err := pg.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	f.pgDSN = func(db string, inNetwork bool) string {
		u, perr := neturl.Parse(base)
		if perr != nil {
			t.Fatal(perr)
		}
		u.Path = "/" + db
		if inNetwork {
			u.Host = "postgres:5432"
		}
		return u.String()
	}

	kc, err := tckafka.Run(ctx, "confluentinc/confluent-local:7.6.1", tckafka.WithClusterID("fe-wcs-e2e"),
		network.WithNetwork([]string{"kafka"}, nw),
		testcontainers.WithConfigModifier(func(c *container.Config) { c.Hostname = "kafka" }))
	if err != nil {
		t.Fatalf("start kafka: %v", err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(kc) })
	f.brokers, err = kc.Brokers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i, b := range f.brokers { // IP literals skip the resolver (MFC kafkatest lesson)
		if host, port, serr := net.SplitHostPort(b); serr == nil && (host == "localhost" || host == "") {
			f.brokers[i] = net.JoinHostPort("127.0.0.1", port)
		}
	}
	for _, topic := range []string{
		"warehouse.asrs-control.events", "warehouse.asrs-control.analytics", "warehouse.amr-fleet-control.events",
		"warehouse.amr-fleet-control.analytics", mfcTopic, "warehouse.material-flow-control.analytics",
		"warehouse.asrs-control.events.dlq", "warehouse.amr-fleet-control.events.dlq",
		fulfillmentTopic, "warehouse.fulfillment.analytics", workReleasedTopic, inboundkafka.ProductMasterTopic, inboundkafka.TaskInterleavingTopic,
	} {
		createTopic(t, ctx, f.brokers[0], topic)
	}

	f.runContainer("mosquitto", testcontainers.ContainerRequest{Image: "eclipse-mosquitto:2.0.20", ExposedPorts: []string{"1883/tcp"},
		Cmd: []string{"mosquitto", "-c", "/mosquitto-no-auth.conf"}, WaitingFor: wait.ForListeningPort("1883/tcp")})
	world := f.fixture("world.yaml")
	_, f.emu = f.runContainer("equipment-emulator", testcontainers.ContainerRequest{Image: emuImage,
		Env:        map[string]string{"MQTT_URL": "tcp://mosquitto:1883", "SIM_SPEED": "10", "WORLD_FILE": "/tmp/world.yaml"},
		Files:      []testcontainers.ContainerFile{{HostFilePath: world, ContainerFilePath: "/tmp/world.yaml", FileMode: 0o644}},
		WaitingFor: wait.ForHTTP("/readyz").WithPort("8080/tcp").WithStartupTimeout(60 * time.Second)})
	f.runContainer("asrs-control", testcontainers.ContainerRequest{Image: asrsImage,
		Env: map[string]string{"DATABASE_URL": f.newDB("asrs", true), "KAFKA_BROKERS": internalBroker, "MQTT_URL": "tcp://mosquitto:1883",
			"MQTT_CLIENT_ID": "asrs-control-e2e", "ASRS_LAYOUT_FILE": "/tmp/layout.yaml", "OUTBOX_INTERVAL_MS": "50"},
		Files: []testcontainers.ContainerFile{{HostFilePath: f.fixture("asrs-layout.yaml"), ContainerFilePath: "/tmp/layout.yaml", FileMode: 0o644}}})
	f.runContainer("amr-fleet-control", testcontainers.ContainerRequest{Image: amrImage,
		Env: map[string]string{"DATABASE_URL": f.newDB("amr", true), "KAFKA_BROKERS": internalBroker, "MQTT_URL": "tcp://mosquitto:1883",
			"MQTT_CLIENT_ID": "amr-fleet-control-e2e", "AMR_MAP_FILE": "/tmp/map.yaml", "OUTBOX_INTERVAL_MS": "50"},
		Files: []testcontainers.ContainerFile{{HostFilePath: f.copyOf(amrMap), ContainerFilePath: "/tmp/map.yaml", FileMode: 0o644}}})
	// material-flow-control, the REAL image: its own empty database (it migrates at boot), the two subsystems by alias.
	_, f.mfc = f.runContainer("material-flow-control", testcontainers.ContainerRequest{Image: mfcImage,
		Env: map[string]string{"DATABASE_URL": f.newDB("mfc", true), "KAFKA_BROKERS": internalBroker,
			"ASRS_CONTROL_URL": "http://asrs-control:8080", "AMR_FLEET_CONTROL_URL": "http://amr-fleet-control:8080",
			"MFC_LAYOUT_FILE": "/tmp/flow-layout.yaml", "OUTBOX_INTERVAL_MS": "50"},
		Files: []testcontainers.ContainerFile{{HostFilePath: f.fixture("flow-layout.yaml"), ContainerFilePath: "/tmp/flow-layout.yaml", FileMode: 0o644}},
		// /readyz stays not-ready until the boot catch-up gate (P4-R20) has replayed the subsystem topics.
		WaitingFor: wait.ForHTTP("/readyz").WithPort("8080/tcp").WithStartupTimeout(180 * time.Second)})
	return f
}

// fixture is a copy of cmd/execution/testdata/wcs/<name> (bytes of
// material-flow-control v0.1.1's e2e fixtures) readable by a non-root container user.
func (f *wcsFloor) fixture(name string) string {
	f.t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "wcs", name))
	if err != nil {
		f.t.Fatal(err)
	}
	return f.write(b)
}

func (f *wcsFloor) copyOf(path string) string {
	f.t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		f.t.Fatal(err)
	}
	// The pin-raise guard (MFC plan 06 D6): the map must carry the handoff points the floor files name.
	var m struct {
		Nodes []struct {
			HandoffPoint string `yaml:"handoffPoint"`
		} `yaml:"nodes"`
	}
	if err := yaml.Unmarshal(b, &m); err != nil {
		f.t.Fatal(err)
	}
	have := map[string]bool{}
	for _, n := range m.Nodes {
		have[n.HandoffPoint] = true
	}
	for _, id := range []string{"PK1", "FWD1", "CLR1"} {
		if !have[id] {
			f.t.Fatalf("the amr-fleet-control map lacks handoff point %s: the pinned commit is older than the floor files", id)
		}
	}
	return f.write(b)
}

func (f *wcsFloor) write(b []byte) string {
	f.t.Helper()
	p := filepath.Join(f.t.TempDir(), "f.yaml")
	if err := os.WriteFile(p, b, 0o644); err != nil { //nolint:gosec // read by a container's non-root user
		f.t.Fatal(err)
	}
	return p
}

// newDB creates an EMPTY database of the floor's Postgres and returns its DSN (for a container when inNetwork).
func (f *wcsFloor) newDB(name string, inNetwork bool) string {
	f.t.Helper()
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, f.pgDSN("postgres", false))
	if err != nil {
		f.t.Fatalf("connect postgres: %v", err)
	}
	defer func() { _ = conn.Close(ctx) }()
	if _, err := conn.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		f.t.Fatalf("create database %s: %v", name, err)
	}
	return f.pgDSN(name, inNetwork)
}

// runContainer starts one container on the floor network (its alias = name) and returns it with its mapped 8080 endpoint.
func (f *wcsFloor) runContainer(name string, req testcontainers.ContainerRequest) (testcontainers.Container, string) {
	f.t.Helper()
	ctx := context.Background()
	req.Networks = []string{f.net}
	req.NetworkAliases = map[string][]string{f.net: {name}}
	if len(req.ExposedPorts) == 0 {
		req.ExposedPorts = []string{"8080/tcp"}
	}
	if req.WaitingFor == nil {
		req.WaitingFor = wait.ForHTTP("/readyz").WithPort("8080/tcp").WithStartupTimeout(120 * time.Second)
	}
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{Started: true, ContainerRequest: req})
	if c != nil {
		f.t.Cleanup(func() { f.dumpOnFailure(name, c); _ = c.Terminate(ctx) })
	}
	if err != nil {
		f.t.Fatalf("start %s (%s): %v", name, req.Image, err)
	}
	if req.ExposedPorts[0] != "8080/tcp" {
		return c, ""
	}
	ep, err := c.PortEndpoint(ctx, "8080/tcp", "http")
	if err != nil {
		f.t.Fatal(err)
	}
	return c, strings.Replace(ep, "localhost", "127.0.0.1", 1)
}

// dumpOnFailure writes the tail of a container's log when the test failed: the suite's first runs are in CI.
func (f *wcsFloor) dumpOnFailure(name string, c testcontainers.Container) {
	if !f.t.Failed() {
		return
	}
	r, err := c.Logs(context.Background())
	if err != nil {
		return
	}
	defer func() { _ = r.Close() }()
	b, _ := io.ReadAll(r)
	if len(b) > 64<<10 {
		b = b[len(b)-64<<10:]
	}
	fmt.Fprintf(os.Stderr, "===== %s log (tail) =====\n%s\n===== end %s =====\n", name, b, name)
}

// call is one bounded HTTP call to material-flow-control (or the emulator) returning the status and the JSON object.
func (f *wcsFloor) call(method, url string, body any, key string) (int, map[string]any) {
	f.t.Helper()
	var rd io.Reader = http.NoBody
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, _ := http.NewRequestWithContext(context.Background(), method, url, rd)
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	res, err := f.httpClient.Do(req)
	if err != nil {
		f.t.Fatalf("%s %s: %v", method, url, err)
	}
	defer func() { _ = res.Body.Close() }()
	b, _ := io.ReadAll(res.Body)
	var m map[string]any
	_ = json.Unmarshal(b, &m)
	return res.StatusCode, m
}

// mfcTransport POSTs a transport request straight to the REAL material-flow-control, as a WES-side seed
// (the putaways that put a tote INTO the AS/RS are not FE work: D12 row 1 seeds them through MFC's own REST).
func (f *wcsFloor) mfcTransport(id, containerID, src, dst, purpose string) (int, map[string]any) {
	f.t.Helper()
	f.n++
	return f.call(http.MethodPost, f.mfc+"/transport-requests", map[string]any{"transport_request_id": id, "container_id": containerID,
		"source": src, "destination": dst, "purpose": purpose, "priority": "NORMAL", "due_by": f.due}, fmt.Sprintf("e2e-seed-%d", f.n))
}

// putaway stores a tote INTO the AS/RS (decant handoff -> AS/RS logical location) and waits for the track.
func (f *wcsFloor) putaway(containers ...string) {
	f.t.Helper()
	for _, c := range containers {
		code, m := f.mfcTransport("put-"+c, c, decantLocation, asrsLocation, "PUTAWAY")
		if code != http.StatusAccepted {
			f.t.Fatalf("putaway %s = %d %v", c, code, m)
		}
		f.track(c, 90*time.Second, "IN_ASRS", asrsLocation)
	}
}

// track polls GET /container-tracks/{id} until the position is kind/code.
func (f *wcsFloor) track(containerID string, timeout time.Duration, kind, code string) {
	f.t.Helper()
	var last map[string]any
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		_, last = f.call(http.MethodGet, f.mfc+"/container-tracks/"+containerID, nil, "")
		if p, _ := last["position"].(map[string]any); p["kind"] == kind && p["code"] == code {
			return
		}
		time.Sleep(250 * time.Millisecond)
	}
	f.t.Fatalf("track of %s did not reach %s %s within %s; last seen: %v", containerID, kind, code, timeout, last)
}
