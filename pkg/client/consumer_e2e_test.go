package client

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

// Prueba de punta a punta del consumidor contra una implementación real, con
// el mismo código para el prototipo y para bitacorad:
//
//	BITACORA_ENDPOINTS=127.0.0.1:9091 go test -run TestConsumerE2E ./pkg/client/
//
// Publica con Producer, lee con Consumer y comprueba que cada partición se lee
// entera y en el orden en que se escribió. Sin BITACORA_ENDPOINTS se salta.
func TestConsumerE2E_ProducedRecords_ReadInOrderPerPartition(t *testing.T) {
	endpoints := os.Getenv("BITACORA_ENDPOINTS")
	if endpoints == "" {
		t.Skip("BITACORA_ENDPOINTS sin definir")
	}
	seeds := strings.Split(endpoints, ",")
	admin, err := Dial(seeds[0])
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	b := make([]byte, 4)
	rand.Read(b)
	topic := "consumidor-" + hex.EncodeToString(b)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if _, err := admin.CreateTopic(ctx, "req-"+topic, topic, 3, 3); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	p, err := NewProducer(ProducerConfig{Seeds: seeds})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	const total = 150
	ds := make([]*Delivery, total)
	for i := range total {
		ds[i] = p.Send(ctx, Message{Topic: topic, Key: []byte(fmt.Sprintf("k%d", i%15)), Value: []byte(fmt.Sprintf("%03d", i))})
	}
	want := map[int32][]string{}
	for i, d := range ds {
		r := d.Wait(ctx)
		if r.Err != nil {
			t.Fatalf("mensaje %d: %v", i, r.Err)
		}
		want[r.Partition] = append(want[r.Partition], fmt.Sprintf("%d:%03d", r.Offset, i))
	}

	cons, err := NewConsumer(ConsumerConfig{Seeds: seeds, MaxWait: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer cons.Close()
	cons.Assign(TopicPartition{topic, 0}, TopicPartition{topic, 1}, TopicPartition{topic, 2})
	got := map[int32][]string{}
	n := 0
	for r, err := range cons.Records(ctx) {
		if err != nil {
			t.Fatalf("Poll: %v", err)
		}
		got[r.Partition] = append(got[r.Partition], fmt.Sprintf("%d:%s", r.Offset, r.Value))
		if n++; n == total {
			break
		}
	}
	for partition, w := range want {
		g := got[partition]
		if len(g) != len(w) {
			t.Fatalf("p%d: %d registros leídos, %d escritos", partition, len(g), len(w))
		}
		// El productor escribe una partición en orden de Send, así que lo
		// leído coincide uno a uno con lo que dijo el productor.
		for i := range w {
			if g[i] != w[i] {
				t.Fatalf("p%d posición %d: leído %s, escrito %s", partition, i, g[i], w[i])
			}
		}
	}
	t.Logf("%d registros leídos en 3 particiones", n)
}
