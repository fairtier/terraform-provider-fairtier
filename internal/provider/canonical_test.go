package provider

import "testing"

func TestCanonicalJSON(t *testing.T) {
	for in, want := range map[string]string{
		`{"b": 1.50, "a": {"y": [1.0, 2], "x": "<&>"}}`: `{"a":{"x":"\u003c\u0026\u003e","y":[1,2]},"b":1.5}`,
		`{"n": -0.0, "e": 1.0e3, "i": 10}`:              `{"e":1.0e3,"i":10,"n":-0}`,
		`not json`:                                      `not json`,
		`{} {}`:                                         `{} {}`,
	} {
		if got := canonicalJSON(in); got != want {
			t.Errorf("canonicalJSON(%s) = %s, want %s", in, got, want)
		}
	}
}
