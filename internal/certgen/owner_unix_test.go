//go:build unix

package certgen

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestServiceOwnersApplied(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("chown requires root")
	}
	out := t.TempDir()
	_, err := Init(Options{
		Out: out, Nodes: 1, Owner: Owner{UID: 4001, GID: 4001},
		ServiceOwners: map[string]Owner{"grafana": {UID: 472, GID: 0}, "prometheus": {UID: 65534, GID: 65534}},
	})
	if err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]int{
		"node1/node.key":         4001,
		"dashboard/client.key":   4001,
		"grafana/admin_password": 472,
		"prometheus/client.key":  65534,
		"prometheus":             65534,
		"node1":                  4001,
	} {
		fi, err := os.Stat(filepath.Join(out, path))
		if err != nil {
			t.Fatal(err)
		}
		if got := int(fi.Sys().(*syscall.Stat_t).Uid); got != want {
			t.Errorf("%s owned by %d, want %d", path, got, want)
		}
	}
}
