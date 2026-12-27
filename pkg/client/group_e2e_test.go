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

// Prueba de punta a punta del consumidor en grupo contra una implementación
// real, con el mismo código para el prototipo y para bitacorad:
//
//	BITACORA_ENDPOINTS=127.0.0.1:9091 go test -run TestGroupConsumerE2E ./pkg/client/
//
// Un consumidor lee la mitad del tema y se cierra; otro del mismo grupo lee
// el resto, sin repetir ni saltar nada. Sin BITACORA_ENDPOINTS se salta.
func TestGroupConsumerE2E_CloseAndRestart_EachRecordOnce(t *testing.T) {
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
	topic, group := "grupo-"+hex.EncodeToString(b), "g-"+hex.EncodeToString(b)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if _, err := admin.CreateTopic(ctx, "req-"+topic, topic, 2, 3); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	p, err := NewProducer(ProducerConfig{Seeds: seeds})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	const total = 100
	for i := range total {
		if r := p.Produce(ctx, Message{Topic: topic, Key: []byte(fmt.Sprint(i % 7)), Value: []byte(fmt.Sprint(i))}); r.Err != nil {
			t.Fatalf("mensaje %d: %v", i, r.Err)
		}
	}
	newMember := func(id string) *GroupConsumer {
		g, err := NewGroupConsumer(GroupConsumerConfig{ConsumerConfig: ConsumerConfig{Seeds: seeds, MaxWait: 200 * time.Millisecond},
			Group: group, Topics: []string{topic}, MemberID: id})
		if err != nil {
			t.Fatal(err)
		}
		return g
	}
	seen := map[string]int{}
	read := func(g *GroupConsumer, n int) {
		got := 0
		for got < n {
			recs, err := g.Poll(ctx)
			if ctx.Err() != nil {
				t.Fatalf("%s leyó %d de %d: %v", g.MemberID(), got, n, err)
			}
			for _, r := range recs {
				seen[string(r.Value)]++
			}
			got += len(recs)
		}
	}
	first := newMember("primero")
	read(first, total/2)
	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	second := newMember("segundo")
	defer second.Close()
	read(second, total-len(seen))
	for i := range total {
		if n := seen[fmt.Sprint(i)]; n != 1 {
			t.Errorf("%d leído %d veces", i, n)
		}
	}
}
