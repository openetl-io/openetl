package api

import (
	"testing"

	"github.com/openetl-io/openetl/internal/platform/wiretest"
)

// The columns the API keeps as JSON it encodes, which SQL reads and every
// release has to. OPENETL_UPDATE_GOLDEN=1 rewrites the file, for a change
// meant to change what every release still has to read.
func TestEncodings(t *testing.T) {
	wiretest.Golden(t, "testdata/wire/rows.json", map[string]any{
		"checkpoint_mirror.streams":  wiretest.Encodings[[]mirroredStream](t),
		"checkpoint_mirror.progress": wiretest.Encodings[[]mirroredProgress](t),
		"quarantine_files.causes":    wiretest.Encodings[[]indexedCause](t),
	})
}
