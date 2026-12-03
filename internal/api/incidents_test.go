package api

import (
	"testing"

	apiv1 "github.com/openetl-io/openetl/gen/openetl/api/v1"
	"github.com/openetl-io/openetl/internal/heal"
)

// Every kind of action heal records has a value in the API, and every value
// is a kind heal records.
func TestHealActionKinds(t *testing.T) {
	seen := map[apiv1.HealActionKind]bool{}
	for _, k := range heal.ActionKinds {
		v := healActionKind(k)
		if v == apiv1.HealActionKind_HEAL_ACTION_KIND_UNSPECIFIED {
			t.Errorf("heal's %q has no HealActionKind", k)
		}
		seen[v] = true
	}
	for v := range apiv1.HealActionKind_name {
		if k := apiv1.HealActionKind(v); k != apiv1.HealActionKind_HEAL_ACTION_KIND_UNSPECIFIED && !seen[k] {
			t.Errorf("%s isn't a kind heal records", k)
		}
	}
}
