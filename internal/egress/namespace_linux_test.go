package egress

import (
	"errors"
	"os"
	"strings"
	"testing"
)

func TestInstallRefusesWorkerNamespace(t *testing.T) {
	const initNS = "/proc/1/ns/net"
	for _, path := range []string{"/proc/self/ns/net", initNS} {
		ns, err := Install(t.Context(), path, "192.0.2.1", "invalid", false)
		if ns != nil || err == nil {
			t.Fatalf("accepted worker namespace %s", path)
		}
		// A non-root runner may not open PID 1's namespace. Require that
		// exact failure only when procfs independently confirms the restriction.
		if path == initNS {
			if _, statErr := os.Stat(initNS); errors.Is(statErr, os.ErrPermission) {
				var pathErr *os.PathError
				if !errors.As(err, &pathErr) || pathErr.Path != initNS || !errors.Is(err, os.ErrPermission) {
					t.Fatalf("expected access denial for %s, got %v", path, err)
				}
				continue
			}
		}
		if !strings.Contains(err.Error(), "worker network namespace") {
			t.Fatalf("expected worker namespace refusal for %s, got %v", path, err)
		}
	}
	ns, err := os.CreateTemp(t.TempDir(), "ordinary-file")
	if err != nil {
		t.Fatal(err)
	}
	ns.Close()
	if pin, err := Install(t.Context(), ns.Name(), "192.0.2.1", "invalid", false); pin != nil || err == nil {
		t.Fatal("accepted non-namespace descriptor")
	}
}
