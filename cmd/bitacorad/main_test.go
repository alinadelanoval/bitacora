package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func baseArgs(extra ...string) []string {
	return append([]string{"--node-id", "n1", "--cluster-id", "c", "--raft-addr", "127.0.0.1:1", "--data-dir", "d"}, extra...)
}

// --tokens y --cluster-token-file van juntos: con uno solo, el nodo creería
// estar protegido sin estarlo, o no podría hablar con los demás.
func TestParseFlags_TokensAndClusterToken_GoTogether(t *testing.T) {
	for _, extra := range [][]string{{"--tokens", "t.json"}, {"--cluster-token-file", "c"}} {
		if _, err := parseFlags(baseArgs(extra...)); err == nil || !strings.Contains(err.Error(), "van juntos") {
			t.Errorf("%v: err %v", extra, err)
		}
	}
	o, err := parseFlags(baseArgs("--tokens", "t.json", "--cluster-token-file", "c"))
	if err != nil || o.tokens != "t.json" || o.clusterToken != "c" {
		t.Fatalf("con los dos: %+v %v", o, err)
	}
	if o, err := parseFlags(baseArgs()); err != nil || o.tokens != "" {
		t.Fatalf("sin ninguno: %+v %v", o, err)
	}
}

func TestReadClusterToken_SecretFileRules(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string, perm os.FileMode) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(content), perm); err != nil {
			t.Fatal(err)
		}
		os.Chmod(p, perm) // por si la umask quitó permisos
		return p
	}
	good := strings.Repeat("ab", 32)
	if tok, err := readClusterToken(write("bueno", good+"\n", 0o600)); err != nil || tok != good {
		t.Fatalf("token válido: %q %v", tok, err)
	}
	cases := map[string]struct {
		path string
		want string
	}{
		"legible por otros":    {write("abierto", good, 0o644), "permisos"},
		"legible por el grupo": {write("grupo", good, 0o640), "permisos"},
		"demasiado corto":      {write("corto", "abc123", 0o600), "al menos"},
		"vacío":                {write("vacio", "\n", 0o600), "al menos"},
		"no existe":            {filepath.Join(dir, "nada"), "no such file"},
	}
	for name, c := range cases {
		if _, err := readClusterToken(c.path); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err %v; se esperaba uno que mencione %q", name, err, c.want)
		}
	}
}
