package controller

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/alinadelanoval/bitacora/internal/metadata"
)

// Muchos productores a la vez, cada uno con su petición repetida: ningún
// identificador se da a dos, y el reintento recibe el mismo.
func TestInitProducerID_ConcurrentAndRepeated_UniquePerRequest(t *testing.T) {
	g := startGroup(t, 3, longSession())
	c := g.controller(t)
	ids := make([][2]int64, 20)
	var wg sync.WaitGroup
	for i := range ids {
		for j := range 2 {
			wg.Go(func() {
				id, err := c.c.InitProducerID(t.Context(), fmt.Sprint("r", i))
				if err != nil {
					t.Errorf("petición %d: %v", i, err)
				}
				ids[i][j] = id
			})
		}
	}
	wg.Wait()
	owner := map[int64]int{}
	for i, p := range ids {
		if other, dup := owner[p[0]]; p[0] != p[1] || dup {
			t.Errorf("petición %d: %v; la %d ya tenía ese identificador: %v", i, p, other, dup)
		}
		owner[p[0]] = i
	}
}

func TestInitProducerID_InvalidOrNotController_Rejected(t *testing.T) {
	g := startGroup(t, 3, longSession())
	c := g.controller(t)
	for _, r := range []string{"", strings.Repeat("r", requestIDMax+1)} {
		if _, err := c.c.InitProducerID(t.Context(), r); !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("petición de %d caracteres: %v; se esperaba ErrInvalidRequest", len(r), err)
		}
	}
	g.askFollower(t, "NotControllerError", func(f, _ *member) bool {
		_, err := f.c.InitProducerID(t.Context(), "r")
		var nc *metadata.NotControllerError
		return errors.As(err, &nc)
	})
}
