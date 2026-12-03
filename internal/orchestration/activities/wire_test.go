package activities

import (
	"testing"

	"github.com/openetl-io/openetl/internal/platform/wiretest"
)

// syncs.stats keeps what a sync committed as this encodes it.
// OPENETL_UPDATE_GOLDEN=1 rewrites the file, for a change meant to change
// what every release still has to read.
func TestEncodings(t *testing.T) {
	wiretest.Golden(t, "testdata/wire/rows.json", map[string]any{"syncs.stats": wiretest.Encodings[syncStats](t)})
}
