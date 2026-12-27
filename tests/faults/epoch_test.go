package faults

import (
	"context"
	"testing"
	"time"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/record"
)

// produceWithEpoch envía a n un lote con ACKS_LEADER y la época dada, y
// devuelve el código de la respuesta.
func produceWithEpoch(t *testing.T, n *node, topic string, epoch int32, value string) bitacorav1.ErrorCode {
	t.Helper()
	b, err := record.Encode([]record.Record{{TimestampMs: time.Now().UnixMilli(), Value: []byte(value)}}, record.NoProducer)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	partition := int32(0)
	resp, err := bitacorav1.NewLogClient(public(t, n)).Produce(ctx, &bitacorav1.ProduceRequest{Topic: topic,
		Partition: &partition, LeaderEpoch: epoch, Acks: bitacorav1.Acks_ACKS_LEADER, TimeoutMs: 2000, RecordBatch: b})
	if err != nil {
		t.Fatalf("Produce en %s: %v", n.ID, err)
	}
	return resp.GetError()
}

// fetchWithEpoch lee de n desde el offset 0 con la época dada.
func fetchWithEpoch(t *testing.T, n *node, topic string, epoch int32) bitacorav1.ErrorCode {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	partition := int32(0)
	resp, err := bitacorav1.NewLogClient(public(t, n)).Fetch(ctx, &bitacorav1.FetchRequest{Topic: topic,
		Partition: &partition, LeaderEpoch: epoch, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatalf("Fetch en %s: %v", n.ID, err)
	}
	return resp.GetError()
}

// La regla de épocas en cinco procesos bitacorad, antes y después de un
// cambio de líder: la líder nueva cerca a quien trae la época vieja, la
// antigua ya no atiende a nadie, y una época que aún no existe es NOT_LEADER.
// Lo que una petición rechazada traía no aparece en el log.
func TestEpochProcesses_ProduceAndFetch_FollowTheLeaderEpochRule(t *testing.T) {
	c := newClusterWith(t, true)
	ctrl := c.controllerNode(nil)
	waitFor(t, "cinco nodos disponibles", func() bool { return c.allAvailable(ctrl) })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	resp, err := bitacorav1.NewAdminClient(public(t, c.Nodes[0])).CreateTopic(ctx, &bitacorav1.CreateTopicRequest{
		RequestId: "epocas", Topic: "epocas", Partitions: 1, ReplicationFactor: 3})
	if err != nil || resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
		t.Fatalf("CreateTopic: %v, %v", resp, err)
	}
	meta := resp.GetMetadata().GetPartitions()[0]
	old, epoch := c.byID(meta.GetLeaderId()), meta.GetLeaderEpoch()
	if epoch != 1 {
		t.Fatalf("el tema nace en la época %d", epoch)
	}
	waitFor(t, "la líder abre la partición", func() bool {
		return produceWithEpoch(t, old, "epocas", epoch, "a") == bitacorav1.ErrorCode_ERROR_CODE_NONE
	})
	for _, tc := range []struct {
		epoch int32
		want  bitacorav1.ErrorCode
	}{
		{0, bitacorav1.ErrorCode_ERROR_CODE_NONE},
		{-1, bitacorav1.ErrorCode_ERROR_CODE_NONE},
		{epoch + 1, bitacorav1.ErrorCode_ERROR_CODE_NOT_LEADER},
	} {
		if got := produceWithEpoch(t, old, "epocas", tc.epoch, "antes"); got != tc.want {
			t.Errorf("Produce a la líder con la época %d: %v; se esperaba %v", tc.epoch, got, tc.want)
		}
	}
	if got := fetchWithEpoch(t, old, "epocas", epoch+1); got != bitacorav1.ErrorCode_ERROR_CODE_NOT_LEADER {
		t.Errorf("Fetch a la líder con una época posterior: %v", got)
	}

	// Lo escrito hasta aquí con ACKS_LEADER puede no estar copiado todavía. Un
	// lote con ACKS_ALL solo se confirma cuando las tres réplicas tienen todo.
	waitFor(t, "las réplicas copian la época 1", func() bool {
		_, ok := tryProduceAll(ctx, t, old, "epocas", "copiado")
		return ok
	})

	// La líder pasa a otra réplica del ISR, con la época 2.
	var target *node
	for _, id := range meta.GetIsrIds() {
		if id != old.ID {
			target = c.byID(id)
			break
		}
	}
	er, err := controllerv1.NewControllerClient(ctrl.Conn).ElectLeader(ctx,
		&controllerv1.ElectLeaderRequest{Topic: "epocas", Partition: 0, LeaderId: target.ID})
	if err != nil || er.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE || er.GetPartition().GetLeaderEpoch() != epoch+1 {
		t.Fatalf("ElectLeader: %v %v", er, err)
	}
	// Cada nodo atiende según el rol que ya aplicó: se espera a que los dos
	// afectados lo hayan cambiado.
	for _, n := range []*node{old, target} {
		waitFor(t, n.ID+" registra el cambio de rol", func() bool { return logged(t, n, "cambio de rol") })
	}
	for _, tc := range []struct {
		name  string
		n     *node
		epoch int32
		want  bitacorav1.ErrorCode
	}{
		{"la líder nueva, con la época vieja", target, epoch, bitacorav1.ErrorCode_ERROR_CODE_FENCED_LEADER_EPOCH},
		{"la líder nueva, con una época que no existe", target, epoch + 2, bitacorav1.ErrorCode_ERROR_CODE_NOT_LEADER},
		{"la líder antigua, con la época vieja", old, epoch, bitacorav1.ErrorCode_ERROR_CODE_NOT_LEADER},
		{"la líder antigua, con la época nueva", old, epoch + 1, bitacorav1.ErrorCode_ERROR_CODE_NOT_LEADER},
	} {
		if got := produceWithEpoch(t, tc.n, "epocas", tc.epoch, "rechazado"); got != tc.want {
			t.Errorf("Produce a %s: %v; se esperaba %v", tc.name, got, tc.want)
		}
		if got := fetchWithEpoch(t, tc.n, "epocas", tc.epoch); got != tc.want {
			t.Errorf("Fetch a %s: %v; se esperaba %v", tc.name, got, tc.want)
		}
	}
	// Un lote confirmado después de los rechazos: el HW lo cubre, así que la
	// lectura ve todo lo anterior, y nada de ello viene de un rechazo.
	waitFor(t, target.ID+" confirma en la época 2", func() bool {
		_, ok := tryProduceAll(ctx, t, target, "epocas", "después")
		return ok
	})
	got := readAll(t, target, "epocas")
	for off, v := range got {
		if v == "rechazado" {
			t.Fatalf("el offset %d tiene un registro de una petición rechazada", off)
		}
	}
	if len(got) < 4 {
		t.Fatalf("la líder nueva tiene %d registros visibles; se esperaban los tres de la época 1 y uno de la 2", len(got))
	}
}
