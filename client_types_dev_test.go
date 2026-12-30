//go:build dev

package tether

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/recodeorg/tether/schema"
)

func TestDevClientTypes(t *testing.T) {
	t.Chdir(t.TempDir())
	if err := os.WriteFile("tether.json", []byte(`{"typesDir":"./frontend/src/types"}`), 0644); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join("frontend", "src", "types", "tether.ts")
	read := func() string {
		t.Helper()
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}

	input := WithInputSchema(schema.Object(schema.Shape{
		"room":  schema.String(),
		"limit": schema.Int().Default(10),
	}))
	output := WithOutputSchema(schema.Array(schema.Object(schema.Shape{"body": schema.String()})))
	e := newTestEngine(t)
	e.RegisterQuery("messages.getMessages", nil, input, output)
	e.RegisterQuery("messages", nil, input)
	e.RegisterQuery("getMessages", nil, output)
	e.RegisterMutation("messages.getMessages", nil, input, WithOutputSchema(schema.Bool()))
	e.RegisterQuery("private", nil, output, Internal())
	e.RegisterMutation("private", nil, input, Internal())
	e.RegisterQuery("untyped", nil)
	e.RegisterMutation("untyped", nil)
	e.RegisterQuery("privateUntyped", nil, Internal())
	e.RegisterMutation("privateUntyped", nil, Internal())
	e.RegisterGuard("guard", nil, output)

	// A running server should generate the module without serving a request.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if data, err := os.ReadFile(path); err == nil && strings.Contains(string(data), "mutationRef") {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	got := read()
	for _, want := range []string{
		`export const query = {`,
		`["getMessages"]: queryRef<Record<string, unknown>, Array<{ "body": string }>>("getMessages")`,
		`["messages"]: {`,
		`...queryRef<{ "limit"?: number; "room": string }, unknown>("messages")`,
		`["getMessages"]: queryRef<{ "limit"?: number; "room": string }, Array<{ "body": string }>>("messages.getMessages")`,
		`["untyped"]: queryRef<Record<string, unknown>, unknown>("untyped")`,
		`export const mutation = {`,
		`["getMessages"]: mutationRef<{ "limit"?: number; "room": string }, boolean>("messages.getMessages")`,
		`["untyped"]: mutationRef<Record<string, unknown>, unknown>("untyped")`,
	} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in:\n%s", want, got)
		}
	}
	for _, hidden := range []string{"private", "guard"} {
		if strings.Contains(got, hidden) {
			t.Errorf("unexpected %q in:\n%s", hidden, got)
		}
	}
	e.Close()

	// Start again in a different order. Even a rewrite with identical bytes
	// would disturb the modification time and cause a frontend reload.
	old := time.Unix(1234567890, 0)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatal(err)
	}
	e = newTestEngine(t)
	e.RegisterMutation("untyped", nil)
	e.RegisterQuery("untyped", nil)
	e.RegisterMutation("messages.getMessages", nil, input, WithOutputSchema(schema.Bool()))
	e.RegisterQuery("getMessages", nil, output)
	e.RegisterQuery("messages", nil, input)
	e.RegisterQuery("messages.getMessages", nil, input, output)
	e.Close()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if !info.ModTime().Equal(old) || read() != got {
		t.Error("unchanged exports rewrote the file")
	}

	e = newTestEngine(t)
	e.RegisterQuery("getMessages", nil, WithOutputSchema(schema.Number()))
	e.Close()
	if data := read(); !strings.Contains(data, `number>("getMessages")`) || strings.Contains(data, "messages.") {
		t.Errorf("stale exports after schema change:\n%s", data)
	}
	newTestEngine(t).Close()
	if data := read(); strings.Contains(data, "getMessages") || strings.Contains(data, "Ref<") {
		t.Errorf("stale exports after removing all functions:\n%s", data)
	}
}

func TestClientTypesConfig(t *testing.T) {
	t.Chdir(t.TempDir())
	newTestEngine(t).Close()
	if _, err := os.Stat("tether.ts"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("unexpected generation without tether.json: %v", err)
	}
	for _, config := range []string{"{", "{}", `{"typesDir":" "}`} {
		if err := os.WriteFile("tether.json", []byte(config), 0644); err != nil {
			t.Fatal(err)
		}
		if e, err := NewEngine(newTestDB(t)); err == nil {
			e.Close()
			t.Errorf("accepted bad config %q", config)
		}
	}
	if err := os.WriteFile("tether.ts", []byte("handwritten"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := writeClientTypes("tether.ts", []byte(generatedHeader)); err == nil {
		t.Error("overwrote a handwritten file")
	}
}

func TestTypeScriptSchema(t *testing.T) {
	for _, tc := range []struct {
		s    schema.Schema
		want string
	}{
		{schema.Object(schema.Shape{}), "Record<string, never>"},
		{schema.Any(), "unknown"},
		{schema.Array(schema.Number().Nullable()).Nullable(), "Array<number | null> | null"},
		{schema.Record(schema.Enum("user", "admin").Nullable()), `Record<string, "user" | "admin" | null>`},
		{schema.Literal(false).Nullable(), "false | null"},
		{schema.Union(schema.Literal(42), schema.Literal("a\"b"), schema.Bool()).Nullable(), `42 | "a\"b" | boolean | null`},
		{schema.Object(schema.Shape{"a\nb": schema.String().Optional(), "id": schema.Int()}).Nullable(), `{ "a\nb"?: string; "id": number } | null`},
	} {
		if got := schemaType(tc.s); got != tc.want {
			t.Errorf("%T = %s, want %s", tc.s, got, tc.want)
		}
	}
}

func TestClientTypesWindowsCheckout(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tether.ts")
	header := strings.ReplaceAll(generatedHeader, "\n", "\r\n")
	if err := os.WriteFile(path, []byte(header+"old\r\n"), 0644); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeClientTypes(path, []byte(generatedHeader+"old\n")); err != nil {
		t.Fatal(err)
	}
	if after, err := os.Stat(path); err != nil || !os.SameFile(before, after) {
		t.Fatal("replaced file with unchanged exports")
	}
	if err := writeClientTypes(path, []byte(generatedHeader+"new\n")); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != header+"new\r\n" {
		t.Errorf("unexpected updated module %q, error %v", data, err)
	}
}
