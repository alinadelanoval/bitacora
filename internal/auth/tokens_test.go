package auth

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const clusterToken = "secreto-de-cluster"

// writeTokens escribe un archivo de tokens con los principales dados, cada uno
// con el hash del token que se le indica.
func writeTokens(t *testing.T, entries ...tokenEntry) string {
	t.Helper()
	data, err := json.Marshal(tokensFile{Principals: entries})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "tokens.json")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func entry(name, role, token string) tokenEntry {
	return tokenEntry{Name: name, Role: role, SHA256: HashToken(token)}
}

func TestLoadTokens_ValidFile_EachTokenResolvesToItsPrincipal(t *testing.T) {
	path := writeTokens(t, entry("svc-pedidos", "producer", "t-prod"), entry("svc-informes", "consumer", "t-cons"),
		entry("operadora", "admin", "t-admin"))
	tokens, err := LoadTokens(path, clusterToken)
	if err != nil {
		t.Fatal(err)
	}
	for token, want := range map[string]Principal{
		"t-prod":     {"svc-pedidos", RoleProducer},
		"t-cons":     {"svc-informes", RoleConsumer},
		"t-admin":    {"operadora", RoleAdmin},
		clusterToken: {ClusterPrincipal, RoleNode},
	} {
		if got, ok := tokens.Authenticate(token); !ok || got != want {
			t.Errorf("Authenticate(%q) = %+v, %v; se esperaba %+v", token, got, ok, want)
		}
	}
	for _, token := range []string{"", "t-pro", "t-prod ", "T-PROD", HashToken("t-prod")} {
		if p, ok := tokens.Authenticate(token); ok {
			t.Errorf("Authenticate(%q) aceptó un token inválido como %+v", token, p)
		}
	}
}

// El archivo guarda hashes: el token no aparece en él.
func TestHashToken_FileHoldsOnlyTheHash(t *testing.T) {
	path := writeTokens(t, entry("svc-pedidos", "producer", "mi-token-secreto"))
	data, _ := os.ReadFile(path)
	if strings.Contains(string(data), "mi-token-secreto") {
		t.Fatal("el archivo de tokens contiene el secreto")
	}
	if got := HashToken("abc"); got != "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad" {
		t.Fatalf("HashToken(abc) = %s; no es SHA-256", got)
	}
}

func TestLoadTokens_InvalidFiles_RejectedWhole(t *testing.T) {
	good := entry("svc-pedidos", "producer", "t-prod")
	cases := map[string]struct {
		entries []tokenEntry
		cluster string
		want    string
	}{
		"rol node en un cliente":        {[]tokenEntry{good, entry("intruso", "node", "t-x")}, clusterToken, "token de clúster"},
		"rol desconocido":               {[]tokenEntry{entry("x", "root", "t-x")}, clusterToken, "rol desconocido"},
		"sin nombre":                    {[]tokenEntry{entry("", "producer", "t-x")}, clusterToken, "sin nombre"},
		"nombre repetido":               {[]tokenEntry{good, entry("svc-pedidos", "consumer", "t-y")}, clusterToken, "repetido"},
		"nombre reservado":              {[]tokenEntry{entry(ClusterPrincipal, "admin", "t-y")}, clusterToken, "reservado"},
		"mismo token en dos clientes":   {[]tokenEntry{good, entry("otro", "consumer", "t-prod")}, clusterToken, "otro principal"},
		"token de cliente = de clúster": {[]tokenEntry{entry("x", "admin", clusterToken)}, clusterToken, "clúster"},
		"hash que no es hexadecimal":    {[]tokenEntry{{Name: "x", Role: "producer", SHA256: "zz"}}, clusterToken, "SHA-256"},
		"hash corto":                    {[]tokenEntry{{Name: "x", Role: "producer", SHA256: "abcd"}}, clusterToken, "SHA-256"},
		"token en claro en vez de hash": {[]tokenEntry{{Name: "x", Role: "producer", SHA256: "t-prod"}}, clusterToken, "SHA-256"},
		"sin token de clúster":          {[]tokenEntry{good}, "", "token de clúster"},
	}
	for name, c := range cases {
		_, err := LoadTokens(writeTokens(t, c.entries...), c.cluster)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err %v; se esperaba uno que mencione %q", name, err, c.want)
		}
	}
	// Un campo desconocido, por ejemplo un token en claro con otro nombre.
	path := filepath.Join(t.TempDir(), "tokens.json")
	os.WriteFile(path, []byte(`{"principals":[{"name":"x","role":"producer","token":"t-x","token_sha256":"`+HashToken("t-x")+`"}]}`), 0o600)
	if _, err := LoadTokens(path, clusterToken); err == nil || !strings.Contains(err.Error(), "unknown field") {
		t.Errorf("campo desconocido: %v", err)
	}
}
