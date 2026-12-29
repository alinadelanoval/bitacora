package client

import (
	"context"
	"testing"
	"time"
)

// Si el primer nodo acepta la conexión y no contesta, los metadatos se piden
// al siguiente antes de que venza el plazo, y la próxima vez, directamente a él.
func TestMetadataCache_FirstNodeNeverAnswers_AsksTheNext(t *testing.T) {
	t.Parallel()
	fc := newFakeCluster(t, 1, false)
	fc.topic("t", 0)
	c := newConns(nil)
	t.Cleanup(func() { c.close() })
	m := newMetadataCache([]string{silentAddr(t), fc.nodes[0].addr}, c, time.Minute)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := m.refresh(ctx, "t"); err != nil {
		t.Fatalf("con el segundo nodo sano: %v", err)
	}
	ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	start := time.Now()
	if _, err := m.refresh(ctx, "t"); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Fatalf("la segunda petición tardó %v: se volvió a esperar al nodo callado", d)
	}
}

// Dar metadatos no convierte a un nodo en el preferido para los latidos: uno
// aislado los da y, en cambio, retiene los latidos.
func TestMetadataCache_NodeThatGivesMetadata_NotPreferredForOtherCalls(t *testing.T) {
	t.Parallel()
	fc := newFakeCluster(t, 1, false)
	fc.topic("t", 0)
	c := newConns(nil)
	t.Cleanup(func() { c.close() })
	m := newMetadataCache([]string{fc.nodes[0].addr, "sano:1"}, c, time.Minute)
	m.answeredBy("sano:1")
	if _, err := m.refresh(testCtx(t), "t"); err != nil {
		t.Fatal(err)
	}
	if got := m.anyTargets()[0]; got != "sano:1" {
		t.Fatalf("los latidos empezarían por %s, que solo ha dado metadatos", got)
	}
}

// Poll no pone plazo a los metadatos: aunque quien llama tampoco lo ponga, un
// primer nodo callado no detiene la lectura.
func TestConsumer_PollWithoutDeadlineAndSilentNode_ReadsThroughTheNext(t *testing.T) {
	t.Parallel()
	fc := newFakeCluster(t, 1, false)
	fc.topic("t", 0)
	fc.write("t", 0, "a")
	c, err := NewConsumer(ConsumerConfig{Seeds: []string{silentAddr(t), fc.nodes[0].addr}, MaxWait: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	c.Assign(TopicPartition{"t", 0})
	ctx, cancel := context.WithCancel(context.Background()) // sin plazo, como un bucle de lectura
	defer cancel()
	time.AfterFunc(2*metadataTimeout, cancel)
	start := time.Now()
	for ctx.Err() == nil {
		if recs, _ := c.Poll(ctx); len(recs) > 0 {
			if d := time.Since(start); d > metadataTimeout {
				t.Fatalf("la primera lectura tardó %v", d)
			}
			return
		}
	}
	t.Fatal("no leyó nada: el nodo callado detuvo la lectura")
}

// Si los metadatos se piden justo cuando la partición no tiene líder, el
// consumidor vuelve a pedirlos y sigue leyendo en cuanto hay otra: no conserva
// esa respuesta hasta que caduca.
func TestConsumer_MetadataWithoutLeader_ReadsOnceThereIsOne(t *testing.T) {
	t.Parallel()
	fc := newFakeCluster(t, 2, true)
	fc.topic("t", 0)
	fc.write("t", 0, "a")
	fc.setLeader("t", 0, 9) // un nodo que no se anuncia: líder sin dirección
	c, err := NewConsumer(ConsumerConfig{Seeds: []string{fc.nodes[0].addr}, MaxWait: 20 * time.Millisecond,
		RetryBackoff: 5 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	c.Assign(TopicPartition{"t", 0})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if recs, err := c.Poll(ctx); len(recs) != 0 || err != nil {
		t.Fatalf("sin líder: %v, %v; se esperaba una lectura vacía", recs, err)
	}
	fc.setLeader("t", 0, 1)
	for ctx.Err() == nil {
		if recs, _ := c.Poll(ctx); len(recs) > 0 {
			return
		}
	}
	t.Fatal("no volvió a leer: conserva los metadatos sin líder")
}
