package events

import (
	"reflect"
	"testing"

	"github.com/openetl-io/openetl/internal/platform/wiretest"
)

// The outbox keeps each event's data as this encodes it, and webhooks
// deliver it in a Payload. OPENETL_UPDATE_GOLDEN=1 rewrites the file, for a
// change meant to change what every release still has to read.
func TestEncodings(t *testing.T) {
	got := map[string]any{"payload": wiretest.Encodings[Payload](t)}
	for _, typ := range Types {
		if dataOf[typ] == nil {
			t.Errorf("%s has no data in dataOf", typ)
			continue
		}
		got[typ] = wiretest.EncodingsOf(t, reflect.TypeOf(dataOf[typ]))
	}
	wiretest.Golden(t, "testdata/wire/outbox.json", got)
}
