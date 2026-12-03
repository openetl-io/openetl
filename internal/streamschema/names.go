package streamschema

import (
	"strings"
	"unicode"
)

// ReservedPrefix starts the names that are OpenETL's, in any case: the
// columns the engine adds, and the tables, topics, collections and object
// keys that destinations keep beside the user's. A stream, an output, a
// view, a table or a namespace never has such a name, and the engine gives
// a source's column that would have one the name of _ and the column, so
// _openetl_id is __openetl_id.
const ReservedPrefix = "_openetl"

// Reserved reports whether name starts with ReservedPrefix, in any ASCII
// case.
func Reserved(name string) bool {
	if len(name) < len(ReservedPrefix) {
		return false
	}
	for i := range len(ReservedPrefix) {
		c := name[i]
		if 'A' <= c && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != ReservedPrefix[i] {
			return false
		}
	}
	return true
}

// TableName is a stream's table as the engine names it, before collisions
// and identifier limits: as it is with keep, or else lowercase with _ for
// anything outside [a-z0-9_] and before a leading digit; _ for none.
func TableName(stream string, keep bool) string {
	name := stream
	if !keep {
		var b strings.Builder
		for _, r := range stream {
			// İ lowercases to i and a combining dot, which isn't in [a-z0-9_].
			if r == 'İ' {
				b.WriteString("i_")
				continue
			}
			if r = unicode.ToLower(r); r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '_' {
				b.WriteRune(r)
			} else {
				b.WriteByte('_')
			}
		}
		name = b.String()
		if name != "" && name[0] >= '0' && name[0] <= '9' {
			name = "_" + name
		}
	}
	if name == "" {
		return "_"
	}
	return name
}
