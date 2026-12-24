package coordinator

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/alinadelanoval/bitacora/internal/group"
)

func TestExpire_SilentMember_LeavesAndItsPartitionsMove(t *testing.T) {
	b := newBench(t)
	b.beat("c1", EpochJoin)
	b.beat("c2", EpochJoin)
	b.at = b.at.Add(8 * time.Second)
	b.beat("c2", 2)
	b.expire(context.Background())
	b.expectMembers("c1", "c2")
	if n := b.Expelled(); n != 0 {
		t.Fatalf("%d expulsiones antes de vencer ningún plazo", n)
	}
	b.at = b.at.Add(3 * time.Second) // c1 lleva 11 s sin latir; c2, 3 s
	b.expire(context.Background())
	b.expectMembers("c2")
	if n := b.Expelled(); n != 1 {
		t.Fatalf("%d expulsiones contadas; se esperaba 1", n)
	}
	if a := b.beat("c2", 2); len(a.Usable) != 4 {
		t.Fatalf("c2 recibió %+v; se esperaban las cuatro particiones", a)
	}
	if _, err := b.Heartbeat(context.Background(), "g", "c1", 1, nil, parts(0, 1, 2, 3)); !errors.Is(err, group.ErrUnknownMember) {
		t.Fatalf("latido del expulsado: %v", err)
	}
}

// Un miembro que late pero no deja lo que se le pide bloquearía a los demás.
func TestExpire_MemberKeepsRevokedPartitions_LeavesAfterTheRebalanceTimeout(t *testing.T) {
	b := newBench(t)
	b.beat("c1", EpochJoin)
	b.beat("c2", EpochJoin)
	for range 5 { // de 0 a 16 s, con latidos cada 4 s
		b.beat("c1", 1, 0, 1, 2, 3)
		b.beat("c2", 2)
		b.expire(context.Background())
		b.expectMembers("c1", "c2")
		b.at = b.at.Add(3500 * time.Millisecond)
	}
	b.beat("c2", 2)
	b.expire(context.Background()) // 17,5 s desde que se le pidió
	b.expectMembers("c2")
	if n := b.Expelled(); n != 1 {
		t.Fatalf("%d expulsiones contadas; se esperaba 1", n)
	}
}

func TestExpire_NewController_GrantsAFullSessionBeforeExpelling(t *testing.T) {
	b := newBench(t)
	b.beat("c1", EpochJoin)
	b.at = b.at.Add(time.Hour)
	b.term++
	b.restart()
	b.expire(context.Background())
	b.expectMembers("c1")
	if a := b.beat("c1", 1, 0, 1, 2, 3); len(a.Usable) != 4 || a.GroupEpoch != 1 {
		t.Fatalf("tras el cambio de controlador: %+v", a)
	}
	b.at = b.at.Add(11 * time.Second)
	b.expire(context.Background())
	b.expectMembers()
}

// El mismo proceso pierde el liderazgo y lo recupera: los latidos que anotó la
// primera vez ya no valen.
func TestExpire_SameNodeLeadsAgain_ForgetsOldSessions(t *testing.T) {
	b := newBench(t)
	b.beat("c1", EpochJoin)
	b.at, b.term = b.at.Add(time.Hour), b.term+2
	b.expire(context.Background())
	b.expectMembers("c1")
}

// Muchos miembros a la vez, con la revisión de plazos en marcha: cada estado
// que llega al log mantiene cada partición en un solo miembro (la máquina de
// estados rechaza cualquier otro) y el grupo converge.
func TestHeartbeat_ConcurrentMembers_ConvergeWithOnePartitionEach(t *testing.T) {
	b := newBench(t)
	ctx, stop := context.WithCancel(context.Background())
	b.cfg.CheckInterval = time.Millisecond
	done := make(chan struct{})
	go func() { b.Run(ctx); close(done) }()
	defer func() { stop(); <-done }()

	var wg sync.WaitGroup
	for _, id := range []string{"c1", "c2", "c3", "c4"} {
		wg.Go(func() {
			deadline := time.Now().Add(10 * time.Second)
			a, err := b.Heartbeat(ctx, "g", id, EpochJoin, []string{"t"}, nil)
			// Con la época del grupo, el miembro ya ha comunicado lo que dejó.
			for err == nil && (len(a.Usable) != 1 || a.MemberEpoch != 4) && time.Now().Before(deadline) {
				a, err = b.Heartbeat(ctx, "g", id, a.MemberEpoch, nil, a.Usable)
			}
			if err != nil || len(a.Usable) != 1 {
				t.Errorf("%s terminó con %+v, %v; se esperaba una partición", id, a, err)
			}
		})
	}
	wg.Wait()
}
