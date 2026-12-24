package tether

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"time"

	"gorm.io/gorm"
)

const (
	defaultAuthNamespace = "default_"
	authNamespacePart    = `[A-Za-z0-9]+(-[A-Za-z0-9]+)*`
)

var authNamespacePattern = regexp.MustCompile("^" + authNamespacePart + "@" + authNamespacePart + "_$")

type defaultAuth struct{}

func (defaultAuth) VerifyToken(_ context.Context, _ *gorm.DB, _ string) (string, time.Time, error) {
	return "", time.Time{}, nil
}

// SetAuth sets the default verifier. Tokens without a prefix registered by
// [Engine.RegisterAuth] reach this verifier unchanged. Without SetAuth, those
// tokens are accepted as anonymous. [AuthCtx.GetIdentity] returns only IDs
// from this verifier.
func (e *Engine) SetAuth(auth Auth) {
	e.auth = auth
}

// RegisterAuth registers a verifier for a case-sensitive token prefix such as
// "dash@tether_". The namespace must be module@app_, with each part made of
// ASCII letters and digits, optionally separated by hyphens. An invalid or
// duplicate namespace closes the engine and panics during registration.
//
// WebSocket and HTTP bearer tokens lose the prefix before verification.
// Only this verifier handles matching tokens, even if verification fails.
// Use [AuthCtx.GetNamespacedIdentity] with the same prefix to read the ID.
func (e *Engine) RegisterAuth(namespace string, auth Auth) {
	if !authNamespacePattern.MatchString(namespace) {
		e.Close()
		panic(fmt.Sprintf("invalid auth namespace %q: expected module@app_", namespace))
	}
	if _, exists := e.authNamespaces[namespace]; exists {
		e.Close()
		panic(fmt.Sprintf("auth namespace %q already registered", namespace))
	}
	e.authNamespaces[namespace] = auth
}

// Only the first underscore can end a namespace. The rest of a token or
// user ID is opaque, even when it starts with another registered namespace.
func splitAuthNamespace(value string) (namespace, rest string) {
	i := strings.IndexByte(value, '_')
	if i < 0 {
		return "", value
	}
	return value[:i+1], value[i+1:]
}

func (e *Engine) verifyToken(ctx context.Context, token string) (string, time.Time, error) {
	namespace, rest := splitAuthNamespace(token)
	auth, ok := e.authNamespaces[namespace]
	if ok {
		token = rest
	} else {
		namespace, auth = defaultAuthNamespace, e.auth
	}
	userID, expiresAt, err := auth.VerifyToken(ctx, e.db, token)
	if err != nil || userID == "" {
		return "", expiresAt, err
	}
	return namespace + userID, expiresAt, nil
}

func newAuthCtx(authID string, authErr error, deps *[]string) *AuthCtx {
	namespace, userID := splitAuthNamespace(authID)
	lookup := func(ns string) (string, error) {
		// Track the full identity even on a mismatch. Two apps can issue
		// the same user ID without sharing identity-dependent query results.
		if deps != nil {
			tagID := authID
			if tagID == "" {
				tagID = "anonymous"
			}
			*deps = append(*deps, "*user_identity:"+tagID)
		}
		if authErr != nil || namespace == "" || ns != namespace {
			return "", authErr
		}
		return userID, nil
	}
	return &AuthCtx{
		GetIdentity: func() (string, error) {
			return lookup(defaultAuthNamespace)
		},
		GetNamespacedIdentity: lookup,
		ExecuteGuard: func(string, map[string]interface{}) (interface{}, error) {
			return nil, fmt.Errorf("guards cannot execute other guards")
		},
	}
}

// Mutations and HTTP actions run guards once, without a subscription.
func (e *Engine) requestAuth(ctx context.Context, authID string, authErr error) *AuthCtx {
	auth := newAuthCtx(authID, authErr, nil)
	auth.ExecuteGuard = func(name string, params map[string]interface{}) (interface{}, error) {
		guardCtx := &GuardCtx{
			DB:     e.readOnlyDB(ctx),
			Auth:   newAuthCtx(authID, authErr, nil),
			Params: params,
		}
		result, err := executeGuard(e, guardCtx, name)
		if err != nil {
			return nil, err
		}
		decoded, _, err := canonicalGuardResult(result)
		return decoded, err
	}
	return auth
}
