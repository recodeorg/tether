package tether

import (
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestRegisterAuthFailsFast(t *testing.T) {
	for _, ns := range []string{
		"", "default_", "dash_", "dash@tether", "@tether_", "dash@_",
		"dash@@tether_", "dash@te@ther_", "dash@tether__", "da_sh@tether_",
		"dash@te_ther_", "dash@tether_extra", " dash@tether_", "dash@tether_\n",
		"dash@tether_", // duplicate
	} {
		t.Run(ns, func(t *testing.T) {
			e := newTestEngine(t)
			e.RegisterAuth("dash@tether_", &stubAuth{})
			want := "invalid auth namespace"
			if ns == "dash@tether_" {
				want = "already registered"
			}
			defer func() {
				if r := recover(); r == nil || !strings.Contains(fmt.Sprint(r), want) {
					t.Errorf("RegisterAuth(%q) panic = %v, want %q", ns, r, want)
				}
				if !e.isClosed() {
					t.Error("engine still running after failed registration")
				}
			}()
			e.RegisterAuth(ns, &stubAuth{})
		})
	}
}

func TestAuthNamespaceRouting(t *testing.T) {
	e := newTestEngine(t)
	client := trackClient(t, e)
	main := &stubAuth{userID: "dash@tether_admin"}
	dash := &stubAuth{userID: "default_alice_1", expiresAt: time.Now().Add(time.Hour)}
	other := &stubAuth{userID: "bob"}
	e.RegisterAuth("dash@tether_", dash)
	e.RegisterAuth("other-app@tether2_", other)
	e.SetAuth(main)

	for _, tc := range []struct {
		token, ns, payload string
		verifier           *stubAuth
	}{
		{"plain", "default_", "plain", main},
		{"default_token", "default_", "default_token", main},
		{"unknown@app_token", "default_", "unknown@app_token", main},
		{"x_dash@tether_token", "default_", "x_dash@tether_token", main},
		{"Dash@tether_token", "default_", "Dash@tether_token", main},
		{"dash@tether_other-app@tether2_a_b", "dash@tether_", "other-app@tether2_a_b", dash},
		{"other-app@tether2_token", "other-app@tether2_", "token", other},
	} {
		t.Run(tc.token, func(t *testing.T) {
			main.tokens, dash.tokens, other.tokens = nil, nil, nil
			if err := e.onReceiveMessage(client.ID, map[string]any{"type": "auth", "token": tc.token}); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(tc.verifier.tokens, []string{tc.payload}) || len(main.tokens)+len(dash.tokens)+len(other.tokens) != 1 {
				t.Fatalf("verifier tokens: main %q, dash %q, other %q", main.tokens, dash.tokens, other.tokens)
			}
			stored := client.GetAuth()
			if stored.UserID != tc.ns+tc.verifier.userID || !stored.ExpiresAt.Equal(tc.verifier.expiresAt) {
				t.Fatalf("stored auth = %+v", stored)
			}
			msgs := drain(client)
			if len(msgs) != 1 || msgs[0]["data"].(map[string]any)["user_id"] != tc.verifier.userID {
				t.Fatalf("expected unprefixed ID in auth response, got %v", msgs)
			}
			auth := newAuthCtx(stored.UserID, nil, nil)
			for _, ns := range []string{"", "dash", "dash@tether", "dash@tether_default_", "dash@tether_", "other-app@tether2_", "default_"} {
				want := ""
				if ns == tc.ns {
					want = tc.verifier.userID
				}
				if id, err := auth.GetNamespacedIdentity(ns); err != nil || id != want {
					t.Errorf("GetNamespacedIdentity(%q) = %q, %v, want %q", ns, id, err, want)
				}
				if ns == "default_" {
					if id, err := auth.GetIdentity(); err != nil || id != want {
						t.Errorf("GetIdentity() = %q, %v, want %q", id, err, want)
					}
				}
			}
		})
	}
}

func TestNamespacedAuthFailureAndAnonymous(t *testing.T) {
	e := newTestEngine(t)
	client := trackClient(t, e)
	main := &stubAuth{userID: "alice"}
	dash := &stubAuth{err: errors.New("rejected")}
	e.SetAuth(main)
	e.RegisterAuth("dash@tether_", dash)
	if err := e.onReceiveMessage(client.ID, map[string]any{"type": "auth", "token": "plain"}); err != nil {
		t.Fatal(err)
	}
	msg := map[string]any{"type": "auth", "token": "dash@tether_bad"}
	if err := e.onReceiveMessage(client.ID, msg); !errors.Is(err, dash.err) {
		t.Fatalf("rejected auth returned %v", err)
	}
	if got := client.GetAuth().UserID; got != "default_alice" || len(main.tokens) != 1 {
		t.Fatalf("failed auth changed identity or fell back: id %q, main tokens %q", got, main.tokens)
	}
	dash.err = nil
	if err := e.onReceiveMessage(client.ID, msg); err != nil {
		t.Fatal(err)
	}
	if got := client.GetAuth().UserID; got != "" {
		t.Fatalf("anonymous ID = %q, want empty", got)
	}
}

func TestNamespaceChangeRechecksGuardsAndSeparatesSubscriptions(t *testing.T) {
	e := newTestEngine(t)
	e.SetAuth(&stubAuth{userID: "alice"})
	e.RegisterAuth("dash@tether_", &stubAuth{userID: "alice"})
	e.RegisterGuard("dashboard", func(ctx *GuardCtx) (any, error) {
		return ctx.Auth.GetNamespacedIdentity("dash@tether_")
	})
	e.RegisterQuery("me", func(ctx *QueryCtx) (any, error) {
		ctx.TrackTable("refresh")
		id, err := ctx.Auth.GetNamespacedIdentity("dash@tether_")
		if err != nil {
			return nil, err
		}
		guardID, err := ctx.Auth.ExecuteGuard("dashboard", nil)
		return fmt.Sprintf("%s/%s", id, guardID), err
	})

	main, dash := trackClient(t, e), trackClient(t, e)
	if err := e.onReceiveMessage(main.ID, map[string]any{"type": "auth", "token": "plain"}); err != nil {
		t.Fatal(err)
	}
	if err := e.onReceiveMessage(dash.ID, map[string]any{"type": "auth", "token": "dash@tether_token"}); err != nil {
		t.Fatal(err)
	}
	mainSub := subscribe(t, e, main, "me", "me", nil)
	dashSub := subscribe(t, e, dash, "me", "me", nil)
	if !e.tracker.SubscriptionHasTag(mainSub.SubID, "*user_identity:default_alice") ||
		!e.tracker.SubscriptionHasTag(dashSub.SubID, "*user_identity:dash@tether_alice") {
		t.Fatal("query dependencies did not include the full identity")
	}
	drain(main)
	drain(dash)
	e.invalidateTag("table_refresh:mutated")
	if got, _ := lastQueryData(t, main); got != "/" {
		t.Errorf("main query = %v", got)
	}
	if got, _ := lastQueryData(t, dash); got != "alice/alice" {
		t.Errorf("dashboard query = %v", got)
	}
	if err := e.onReceiveMessage(dash.ID, map[string]any{"type": "auth", "token": "plain"}); err != nil {
		t.Fatal(err)
	}
	if got, _ := lastQueryData(t, dash); got != "/" {
		t.Errorf("query after leaving dashboard = %v, want both identities cleared", got)
	}
}

func TestNamespacedMutationAndHTTPAction(t *testing.T) {
	e := newTestEngine(t)
	dash := &stubAuth{userID: "alice"}
	e.RegisterAuth("dash@tether_", dash)
	e.RegisterGuard("dashboard", func(ctx *GuardCtx) (any, error) {
		return ctx.Auth.GetNamespacedIdentity("dash@tether_")
	})
	check := func(auth *AuthCtx) {
		t.Helper()
		if id, err := auth.GetIdentity(); id != "" || !errors.Is(err, dash.err) {
			t.Errorf("default identity = %q, %v", id, err)
		}
		if id, err := auth.GetNamespacedIdentity("dash@tether_"); id != dash.userID || !errors.Is(err, dash.err) {
			t.Errorf("dashboard identity = %q, %v", id, err)
		}
		if id, err := auth.ExecuteGuard("dashboard", nil); !errors.Is(err, dash.err) || (err == nil && id != dash.userID) {
			t.Errorf("guard = %v, %v", id, err)
		}
	}
	e.RegisterMutation("me", func(ctx *MutationCtx) (any, error) {
		check(ctx.Auth)
		return nil, nil
	})
	client := trackClient(t, e)
	if err := e.onReceiveMessage(client.ID, map[string]any{"type": "auth", "token": "dash@tether_ws"}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.executeMutation("me", nil, client.ID, "m"); err != nil {
		t.Fatal(err)
	}
	action := func(ctx *ActionCtx, w http.ResponseWriter, r *http.Request) { check(ctx.Auth) }
	callAction(e, map[string]string{"Authorization": "Bearer dash@tether_http"}, action)
	dash.userID, dash.err = "", errors.New("expired")
	callAction(e, map[string]string{"Authorization": "Bearer dash@tether_bad"}, action)
	if !slices.Equal(dash.tokens, []string{"ws", "http", "bad"}) {
		t.Errorf("tokens = %q", dash.tokens)
	}
}
