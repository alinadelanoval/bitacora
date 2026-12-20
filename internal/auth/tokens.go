package auth

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
)

// Formato del archivo de tokens de los clientes: una lista de principales,
// cada uno con el hash SHA-256 de su token en hexadecimal, nunca el token.
//
//	{"principals": [
//	  {"name": "svc-pedidos", "role": "producer", "token_sha256": "9f86d0…"}
//	]}
type tokensFile struct {
	Principals []tokenEntry `json:"principals"`
}

type tokenEntry struct {
	Name   string `json:"name"`
	Role   string `json:"role"`
	SHA256 string `json:"token_sha256"`
}

// ClusterPrincipal es el nombre del principal del token de clúster.
const ClusterPrincipal = "cluster"

type stored struct {
	principal Principal
	hash      [sha256.Size]byte
}

// Tokens resuelve un token en su principal. Solo guarda hashes.
type Tokens struct {
	entries []stored
}

// HashToken devuelve el hash SHA-256 de un token en hexadecimal: lo que se
// guarda en el archivo de tokens.
func HashToken(token string) string {
	h := sha256.Sum256([]byte(token))
	return hex.EncodeToString(h[:])
}

// LoadTokens lee el archivo de tokens de los clientes y le añade el token de
// clúster, con el rol node. Rechaza el archivo entero ante cualquier entrada
// mal formada, un nombre o un hash repetidos, una entrada con el rol node o
// un token de clúster que coincida con el de un cliente: el rol node solo lo
// da el token de clúster.
func LoadTokens(path, clusterToken string) (*Tokens, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var f tokensFile
	dec := json.NewDecoder(strings.NewReader(string(data)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&f); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	t, err := newTokens(f.Principals, clusterToken)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return t, nil
}

func newTokens(entries []tokenEntry, clusterToken string) (*Tokens, error) {
	if clusterToken == "" {
		return nil, errors.New("falta el token de clúster")
	}
	t := &Tokens{}
	names := map[string]bool{ClusterPrincipal: true}
	hashes := map[[sha256.Size]byte]bool{sha256.Sum256([]byte(clusterToken)): true}
	for i, e := range entries {
		role, err := parseRole(e.Role)
		switch {
		case err != nil:
			return nil, fmt.Errorf("principal %d: %w", i, err)
		case role == RoleNode:
			return nil, fmt.Errorf("principal %q: el rol node solo lo da el token de clúster", e.Name)
		case e.Name == "":
			return nil, fmt.Errorf("principal %d: sin nombre", i)
		case names[e.Name]:
			return nil, fmt.Errorf("principal %q repetido o reservado", e.Name)
		}
		raw, err := hex.DecodeString(e.SHA256)
		if err != nil || len(raw) != sha256.Size {
			return nil, fmt.Errorf("principal %q: token_sha256 debe ser un SHA-256 en hexadecimal", e.Name)
		}
		var h [sha256.Size]byte
		copy(h[:], raw)
		if hashes[h] {
			return nil, fmt.Errorf("principal %q: su token es el de otro principal o el de clúster", e.Name)
		}
		names[e.Name], hashes[h] = true, true
		t.entries = append(t.entries, stored{Principal{Name: e.Name, Role: role}, h})
	}
	t.entries = append(t.entries, stored{Principal{Name: ClusterPrincipal, Role: RoleNode}, sha256.Sum256([]byte(clusterToken))})
	return t, nil
}

// Authenticate devuelve el principal del token. Compara el hash del token con
// todos los guardados en tiempo constante y sin parar en el primero que
// coincide, de modo que el tiempo de respuesta no dice cuánto se parece un
// token a uno válido ni en qué posición está.
func (t *Tokens) Authenticate(token string) (Principal, bool) {
	h := sha256.Sum256([]byte(token))
	var found Principal
	ok := 0
	for _, e := range t.entries {
		match := subtle.ConstantTimeCompare(h[:], e.hash[:])
		if match == 1 {
			found = e.principal
		}
		ok |= match
	}
	return found, ok == 1
}
