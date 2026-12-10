package codec

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestArtifactDrift holds go-zenon's copy of the serialization suite,
// vm/embedded/definition/testdata/serialization-conformance-v1.json,
// equal byte for byte to this repository's source. It reads the copy
// from the go-zenon directory go.mod's replace names, which
// scripts/check-go-zenon.sh holds at the pinned commit.
func TestArtifactDrift(t *testing.T) {
	out, err := exec.Command("go", "list", "-m", "-f", "{{.Dir}}", "github.com/zenon-network/go-zenon").Output()
	if err != nil {
		t.Fatalf("locate go-zenon module dir: %v", err)
	}
	dir := strings.TrimSpace(string(out))

	sourcePath := filepath.Join("testdata", "serialization-conformance-v1.json")
	copyPath := filepath.Join(dir, "vm", "embedded", "definition", "testdata", "serialization-conformance-v1.json")
	source, err := os.ReadFile(sourcePath)
	if err != nil {
		t.Fatalf("read source suite %s: %v", sourcePath, err)
	}
	copied, err := os.ReadFile(copyPath)
	if err != nil {
		t.Fatalf("read go-zenon copy %s: %v", copyPath, err)
	}
	if !bytes.Equal(source, copied) {
		s, c := sha256.Sum256(source), sha256.Sum256(copied)
		t.Fatalf("go-zenon's copy of the serialization suite differs from the source\n"+
			"source %s: SHA-256 %s\ncopy   %s: SHA-256 %s\n"+
			"copy the source into go-zenon, commit it there, and move go.mod's pin to that commit",
			sourcePath, hex.EncodeToString(s[:]), copyPath, hex.EncodeToString(c[:]))
	}
}
