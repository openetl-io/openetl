package dbosbackend

import "context"

// Collect removes finished workflows past their keep.
func (b *Backend) Collect(ctx context.Context) error { return b.collect(ctx) }

// The openetl schema's format, and its version after this binary's steps.
const SchemaFormat = schemaFormat

var SchemaVersion = len(steps)
