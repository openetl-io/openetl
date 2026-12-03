package heal

import (
	"testing"

	"github.com/openetl-io/openetl/internal/platform/wiretest"
)

// incidents.actions keeps an incident's actions as this encodes them; its
// details are a map of strings. OPENETL_UPDATE_GOLDEN=1 rewrites the file,
// for a change meant to change what every release still has to read.
func TestEncodings(t *testing.T) {
	wiretest.Golden(t, "testdata/wire/rows.json", map[string]any{"incidents.actions": wiretest.Encodings[[]Action](t)})
}
