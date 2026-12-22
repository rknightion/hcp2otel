package proof

import (
	"debug/buildinfo"
	"testing"
)

// The proof binary must be built with the same path setting as the test binary.
// With -trimpath, go build recompiles every dependency that go test has just
// compiled, which under -race can outlast the build deadline.
func TestProofBinaryReusesTestBuildCache(t *testing.T) {
	info, err := buildinfo.ReadFile(BuildBinary(t))
	if err != nil {
		t.Fatalf("read proof binary build info: %v", err)
	}
	for _, s := range info.Settings {
		if s.Key == "-trimpath" && s.Value == "true" {
			t.Fatal("proof binary was built with -trimpath, so it cannot reuse the test build cache")
		}
	}
}
