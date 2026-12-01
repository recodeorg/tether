package tether

import (
	"slices"

	"github.com/recodeorg/tether/schema"
)

// IntrospectSchema returns a draft 2020-12 JSON Schema document ready for
// encoding/json. Its top-level properties are queries, mutations, and actions.
// Queries and mutations are object properties keyed by registration name.
// HTTP actions appear in the actions array's prefixItems in HTTPAction call
// order, since the application mounts their routes separately.
//
// Each public handler with at least one configured schema has an entry with
// an input and/or output property. Call this after registering queries and
// mutations. Each call returns a new document.
func (e *Engine) IntrospectSchema() map[string]any {
	queries := make(map[string]any)
	for name, query := range e.queries {
		if !query.Internal && (query.InputSchema != nil || query.OutputSchema != nil) {
			queries[name] = handlerJSONSchema(query.InputSchema, query.OutputSchema)
		}
	}

	mutations := make(map[string]any)
	for name, mutation := range e.mutations {
		if !mutation.Internal && (mutation.InputSchema != nil || mutation.OutputSchema != nil) {
			mutations[name] = handlerJSONSchema(mutation.InputSchema, mutation.OutputSchema)
		}
	}

	e.httpActionsMu.Lock()
	httpActions := slices.Clone(e.httpActions)
	e.httpActionsMu.Unlock()
	var actionItems []any
	for _, action := range httpActions {
		if action.InputSchema != nil || action.OutputSchema != nil {
			actionItems = append(actionItems, handlerJSONSchema(action.InputSchema, action.OutputSchema))
		}
	}
	actions := map[string]any{"type": "array"}
	if len(actionItems) > 0 {
		actions["prefixItems"] = actionItems
	}

	document := objectJSONSchema(map[string]any{
		"queries":   objectJSONSchema(queries),
		"mutations": objectJSONSchema(mutations),
		"actions":   actions,
	})
	document["$schema"] = schema.JSONSchemaDialect
	return document
}

func handlerJSONSchema(input, output schema.Schema) map[string]any {
	properties := make(map[string]any, 2)
	if input != nil {
		document := schema.JSONSchema(input)
		delete(document, "$schema")
		properties["input"] = document
	}
	if output != nil {
		document := schema.JSONSchema(output)
		delete(document, "$schema")
		properties["output"] = document
	}
	return objectJSONSchema(properties)
}

func objectJSONSchema(properties map[string]any) map[string]any {
	return map[string]any{"type": "object", "properties": properties}
}
