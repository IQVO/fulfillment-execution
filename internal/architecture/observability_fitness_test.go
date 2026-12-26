package architecture_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// Sensors for the observability standard (ADR 0075): every outbound HTTP
// client is traced, and no consumer decodes event data with the SDK's
// payload-quoting e.DataAs.
func TestObservabilityStandard(t *testing.T) {
	for _, dir := range []string{"../../cmd", "../../internal"} {
		if err := filepath.WalkDir(dir, checkObservability(t)); err != nil {
			t.Fatal(err)
		}
	}
}

var (
	rawClient = regexp.MustCompile(`&?http\.Client\{`)
	sdkDataAs = regexp.MustCompile(`\be\.DataAs\(`)
)

func checkObservability(t *testing.T) fs.WalkDirFunc {
	return func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return err
		}
		src, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if rawClient.Match(src) && !strings.Contains(string(src), "otelhttp.NewTransport") {
			t.Errorf("%s: an http.Client without otelhttp.NewTransport", path)
		}
		if sdkDataAs.Match(src) && !strings.HasSuffix(filepath.ToSlash(path), "kafka/cloudevents/decodeerr.go") {
			t.Errorf("%s: use cloudevents.DataAs, e.DataAs errors quote the payload", path)
		}
		return nil
	}
}
