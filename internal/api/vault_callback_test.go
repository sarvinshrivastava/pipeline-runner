package api

// The env-gated vault-callback allowance: by default no client may register
// the reserved host "secret-manager" (a job calling the vault could replay its
// bearer or read its answers); a client named in VAULT_CALLBACK_CLIENTS may —
// that is the unused-secret sweep's callback target. The runner itself and
// localhost stay refused for everyone.

import (
	"net/http"
	"testing"
)

// withVaultCallbacks builds an env whose API deps allow the given client names.
func withVaultCallbacks(names ...string) func(*Deps) {
	return func(d *Deps) { d.VaultCallbackClients = names }
}

func TestVaultCallbackDefaultRefused(t *testing.T) {
	e := newEnv(t)
	r := e.do("POST", "/v1/clients", adminToken, map[string]any{
		"name": "secret-manager", "scopes": []string{"jobs:read"},
		"callback_hosts": []string{"secret-manager"},
	})
	if r.status != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400: %s", r.status, r.body)
	}
	if code := r.code(); code != "invalid" {
		t.Fatalf("error code = %q, want invalid", code)
	}
}

func TestVaultCallbackAllowedForListedClient(t *testing.T) {
	e := newEnvWith(t, nil, withVaultCallbacks("secret-manager"))
	r := e.do("POST", "/v1/clients", adminToken, map[string]any{
		"name": "secret-manager", "scopes": []string{"jobs:read"},
		"callback_hosts": []string{"secret-manager"},
		"secret_ref_prefixes": []string{
			"Root/SECRET_MANAGER_SWEEP_TOKEN", "Root/KUMA_PUSH_SECRET_MANAGER_SWEEP",
		},
	})
	if r.status != http.StatusCreated {
		t.Fatalf("status = %d, want 201: %s", r.status, r.body)
	}
	client := r.json(t)["client"].(map[string]any)
	hosts := client["callback_hosts"].([]any)
	if len(hosts) != 1 || hosts[0] != "secret-manager" {
		t.Fatalf("callback_hosts = %v, want [secret-manager]", hosts)
	}
}

func TestVaultCallbackStillRefusedForOtherClients(t *testing.T) {
	e := newEnvWith(t, nil, withVaultCallbacks("secret-manager"))
	// Another client: the allowance is per-client, not global.
	r := e.do("POST", "/v1/clients", adminToken, map[string]any{
		"name": "bridge-mcp", "scopes": []string{"jobs:read"},
		"callback_hosts": []string{"secret-manager"},
	})
	if r.status != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400: %s", r.status, r.body)
	}
	// The runner itself and localhost stay refused for EVERYONE, including a
	// listed client.
	r2 := e.do("POST", "/v1/clients", adminToken, map[string]any{
		"name": "secret-manager", "scopes": []string{"jobs:read"},
		"callback_hosts": []string{"pipeline-runner", "localhost"},
	})
	if r2.status != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400: %s", r2.status, r2.body)
	}
}

func TestVaultCallbackPatchRefusedForUnlistedClient(t *testing.T) {
	e := newEnvWith(t, nil, withVaultCallbacks("secret-manager"))
	id, _ := e.client("gws")
	r := e.do("PATCH", "/v1/clients/"+id, adminToken, map[string]any{
		"callback_hosts": []string{"secret-manager"},
	})
	if r.status != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400: %s", r.status, r.body)
	}
}
