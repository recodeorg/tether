package tether

import (
	"encoding/json"
	"net/http"
	"reflect"
	"testing"

	"github.com/recodeorg/tether/schema"
)

func TestIntrospectSchema(t *testing.T) {
	e := newTestEngine(t)
	input := schema.Object(schema.Shape{"id": schema.Int()})
	output := schema.Bool()
	query := func(*QueryCtx) (any, error) { return nil, nil }
	mutation := func(*MutationCtx) (any, error) { return nil, nil }
	action := func(*ActionCtx, http.ResponseWriter, *http.Request) {}

	e.RegisterQuery("lookup", query, WithInputSchema(input), WithOutputSchema(output))
	e.RegisterQuery("internalQuery", query, WithInputSchema(input), Internal())
	e.RegisterQuery("plainQuery", query)
	e.RegisterMutation("lookup", mutation, WithOutputSchema(output))
	e.RegisterMutation("internalMutation", mutation, WithOutputSchema(output), Internal())
	e.RegisterMutation("plainMutation", mutation, WithOutputSchema(output), WithOutputSchema(nil))
	e.RegisterGuard("guard", func(*GuardCtx) (any, error) { return nil, nil }, WithOutputSchema(output))
	e.HTTPAction(action, WithInputSchema(input))
	e.HTTPAction(action)
	e.HTTPAction(action, WithOutputSchema(output))

	inputJSON := map[string]any{
		"type":       "object",
		"properties": map[string]any{"id": map[string]any{"type": "integer"}},
		"required":   []any{"id"},
	}
	outputJSON := map[string]any{"type": "boolean"}
	object := func(properties map[string]any) map[string]any {
		return map[string]any{"type": "object", "properties": properties}
	}
	want := object(map[string]any{
		"queries": object(map[string]any{
			"lookup": object(map[string]any{"input": inputJSON, "output": outputJSON}),
		}),
		"mutations": object(map[string]any{
			"lookup": object(map[string]any{"output": outputJSON}),
		}),
		"actions": map[string]any{
			"type": "array",
			"prefixItems": []any{
				object(map[string]any{"input": inputJSON}),
				object(map[string]any{"output": outputJSON}),
			},
		},
	})
	want["$schema"] = "https://json-schema.org/draft/2020-12/schema"
	document := e.IntrospectSchema()
	if _, err := json.Marshal(document); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(document, want) {
		t.Errorf("IntrospectSchema() = %#v\nwant %#v", document, want)
	}
}
