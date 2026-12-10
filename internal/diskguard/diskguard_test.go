package diskguard

import (
	"strings"
	"testing"
)

func TestCheckPassAndFailThreshold(t *testing.T) {
	dir := t.TempDir()
	freeGiB, err := Check(dir, 0.001)
	if err != nil {
		t.Fatalf("expected Check to pass for tiny floor, got: %v", err)
	}
	if freeGiB <= 0 {
		t.Fatalf("expected positive freeGiB, got %.4f", freeGiB)
	}

	_, err = Check(dir, 1_000_000_000.0)
	if err == nil || !strings.Contains(err.Error(), "DISK GUARD ABORT") {
		t.Fatalf("expected DISK GUARD ABORT error for impossible floor, got %v", err)
	}

	// Empty path disables disk guard cleanly.
	if g, err := Check("", 50); err != nil || g != 0 {
		t.Fatalf("expected empty path to skip diskguard, got (%.2f, %v)", g, err)
	}
}
