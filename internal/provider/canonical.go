package provider

import (
	"bytes"
	"encoding/json"
	"strings"
)

// canonicalJSON rewrites a JSON document in the spelling Terraform's
// jsonencode produces: compact, object keys sorted, numbers without trailing
// zeros. The workspace stores source_config as Postgres JSONB, which answers
// with its own spacing and key order (and keeps "1.0" as written); a read
// stored in that spelling would differ, as text, from a configuration
// written with jsonencode, and Terraform compares configuration to state as
// text when it plans. Anything that does not parse is returned unchanged.
func canonicalJSON(s string) string {
	dec := json.NewDecoder(strings.NewReader(s))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return s
	}
	if dec.More() {
		return s
	}
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	if err := enc.Encode(trimNumbers(v)); err != nil {
		return s
	}
	return strings.TrimSuffix(b.String(), "\n")
}

func trimNumbers(v any) any {
	switch x := v.(type) {
	case map[string]any:
		for k, e := range x {
			x[k] = trimNumbers(e)
		}
	case []any:
		for i, e := range x {
			x[i] = trimNumbers(e)
		}
	case json.Number:
		n := string(x)
		if strings.ContainsAny(n, "eE") || !strings.Contains(n, ".") {
			return x
		}
		n = strings.TrimRight(n, "0")
		n = strings.TrimSuffix(n, ".")
		if n == "" || n == "-" {
			n = "0"
		}
		return json.Number(n)
	}
	return v
}
