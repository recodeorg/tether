//go:build dev

package tether

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/recodeorg/tether/schema"
)

type typeNode struct {
	name, input, output string
	children            map[string]*typeNode
}

func (c *clientTypes) render() []byte {
	var b bytes.Buffer
	b.WriteString(generatedHeader)
	for _, kind := range []string{"query", "mutation"} {
		root := c.roots[kind]
		// Dots cannot occur in a path segment, so even a function that
		// doubles as a namespace can have children with arbitrary names.
		if len(root.children) > 0 {
			fmt.Fprintf(&b, `
function %[1]sRef<Input, Output>(name: string): {
  readonly "tether.%[1]s": string
  readonly "tether.types"?: [Input, Output]
} {
  return { "tether.%[1]s": name }
}
`, kind)
		}
		fmt.Fprintf(&b, "\nexport const %s = ", kind)
		root.write(&b, kind, "")
		b.WriteString(" as const\n")
	}
	return b.Bytes()
}

func (node *typeNode) write(b *bytes.Buffer, kind, indent string) {
	if len(node.children) == 0 && node.input != "" {
		fmt.Fprintf(b, "%sRef<%s, %s>(%s)", kind, node.input, node.output, tsLiteral(node.name))
		return
	}
	b.WriteString("{\n")
	if node.input != "" {
		fmt.Fprintf(b, "%s  ...%sRef<%s, %s>(%s),\n", indent, kind, node.input, node.output, tsLiteral(node.name))
	}
	for _, key := range slices.Sorted(maps.Keys(node.children)) {
		// Computed keys also make "__proto__" an ordinary own property.
		fmt.Fprintf(b, "%s  [%s]: ", indent, tsLiteral(key))
		node.children[key].write(b, kind, indent+"  ")
		b.WriteString(",\n")
	}
	b.WriteString(indent + "}")
}

func tsLiteral(value any) string {
	data, err := json.Marshal(value)
	if err != nil {
		return "never" // Non-finite numbers cannot appear in JSON.
	}
	return string(data)
}

func schemaType(s schema.Schema) string {
	if s == nil {
		return "unknown"
	}
	return tsType(schema.JSONSchema(s))
}

// tsType handles the JSON Schema subset emitted by schema.JSONSchema. Checks
// like minimum and pattern affect validation, but not the TypeScript shape.
func tsType(doc map[string]any) string {
	if value, ok := doc["const"]; ok {
		return tsLiteral(value)
	}
	if values, ok := doc["enum"].([]any); ok {
		types := make([]string, len(values))
		for i, value := range values {
			types[i] = tsLiteral(value)
		}
		return strings.Join(types, " | ")
	}
	if options, ok := doc["anyOf"].([]any); ok {
		types := make([]string, len(options))
		for i, option := range options {
			types[i] = tsType(option.(map[string]any))
		}
		return strings.Join(types, " | ")
	}
	kind, _ := doc["type"].(string)
	suffix := ""
	if nullable, ok := doc["type"].([]any); ok {
		kind = nullable[0].(string)
		suffix = " | null"
	}
	switch kind {
	case "boolean", "string", "number", "null":
		return kind + suffix
	case "integer":
		return "number" + suffix
	case "array":
		return "Array<" + tsType(doc["items"].(map[string]any)) + ">" + suffix
	case "object":
		if value, ok := doc["additionalProperties"].(map[string]any); ok {
			return "Record<string, " + tsType(value) + ">" + suffix
		}
		fields := doc["properties"].(map[string]any)
		if len(fields) == 0 {
			return "Record<string, never>" + suffix
		}
		required, _ := doc["required"].([]any)
		var properties []string
		for _, key := range slices.Sorted(maps.Keys(fields)) {
			name := tsLiteral(key)
			if !slices.Contains(required, any(key)) {
				name += "?"
			}
			properties = append(properties, name+": "+tsType(fields[key].(map[string]any)))
		}
		return "{ " + strings.Join(properties, "; ") + " }" + suffix
	default:
		return "unknown"
	}
}
