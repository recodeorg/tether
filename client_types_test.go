//go:build !dev

package tether

import (
	"os"
	"testing"
)

func TestProductionIgnoresClientTypesConfig(t *testing.T) {
	t.Chdir(t.TempDir())
	if err := os.WriteFile("tether.json", []byte("invalid JSON"), 0644); err != nil {
		t.Fatal(err)
	}
	newTestEngine(t).Close()
}
