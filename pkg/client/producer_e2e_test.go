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

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/record"
)

// Prueba de punta a punta del productor contra una implementación real, con el
// mismo código para el prototipo y para bitacorad:
//
//	BITACORA_ENDPOINTS=127.0.0.1:9091 go test -run TestProducerE2E ./pkg/client/
//
// Sin BITACORA_ENDPOINTS se salta, como contracttest/.
func TestProducerE2E_KeyedMessages_ReadBackFromEachLeaderInOrder(t *testing.T) {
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
	topic := "productor-" + hex.EncodeToString(b)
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
	const total, keys = 120, 12
	ds := make([]*Delivery, total)
	for i := range total {
		ds[i] = p.Send(ctx, Message{Topic: topic, Key: []byte(fmt.Sprintf("k%d", i%keys)), Value: []byte(fmt.Sprintf("%03d", i))})
	}
	results := make([]DeliveryResult, total)
	for i, d := range ds {
		if results[i] = d.Wait(ctx); results[i].Err != nil {
			t.Fatalf("mensaje %d: %v", i, results[i].Err)
		}
		if want := keyPartition([]byte(fmt.Sprintf("k%d", i%keys)), 3); results[i].Partition != want {
			t.Fatalf("mensaje %d en p%d; murmur2 dice p%d", i, results[i].Partition, want)
		}
	}

	// Lee cada partición de su líder (o del mismo endpoint, si no se anuncian
	// nodos) y compara con lo que dijo el productor.
	md, err := admin.Admin.GetMetadata(ctx, &pb.GetMetadataRequest{Topics: []string{topic}})
	if err != nil {
		t.Fatal(err)
	}
	addr := map[string]string{}
	for _, n := range md.GetNodes() {
		addr[n.GetNodeId()] = n.GetAddress()
	}
	for _, pm := range md.GetTopics()[0].GetPartitions() {
		reader := admin
		if a, ok := addr[pm.GetLeaderId()]; ok {
			if reader, err = Dial(a); err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
		}
		var recs []record.Record
		for offset := int64(0); ; {
			got, hw, err := reader.Fetch(ctx, topic, pm.GetPartition(), offset, 1<<20, 0)
			if err != nil {
				t.Fatal(err)
			}
			recs = append(recs, got...)
			if len(got) == 0 || got[len(got)-1].Offset+1 >= hw {
				break
			}
			offset = got[len(got)-1].Offset + 1
		}
		byOffset := map[int64]record.Record{}
		last := map[string]string{}
		for _, r := range recs {
			byOffset[r.Offset] = r
			if prev, ok := last[string(r.Key)]; ok && string(r.Value) < prev {
				t.Fatalf("p%d: %s después de %s para la clave %s", pm.GetPartition(), r.Value, prev, r.Key)
			}
			last[string(r.Key)] = string(r.Value)
		}
		for i, res := range results {
			if res.Partition == pm.GetPartition() && string(byOffset[res.Offset].Value) != fmt.Sprintf("%03d", i) {
				t.Fatalf("p%d offset %d: %q; el productor dijo %03d", res.Partition, res.Offset, byOffset[res.Offset].Value, i)
			}
		}
	}
	t.Logf("%d mensajes en 3 particiones con %d intentos de Produce", total, p.Attempts())
}
