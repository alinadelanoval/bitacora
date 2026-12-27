package faults

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"regexp"
	"testing"
	"time"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/record"
)

// En cinco procesos: tras escribir en una partición de tres réplicas,
// `bitacora topics describe` muestra las tres con su LEO y su high watermark
// y el ISR de la líder; Node.Status de la líder cuenta los lotes escritos, un
// reintento descartado y una petición con una época antigua.
func TestStatusProcesses_TopicsDescribeAndNodeCounters(t *testing.T) {
	c := newClusterWith(t, true)
	ctrl := c.controllerNode(nil)
	waitFor(t, "cinco nodos disponibles", func() bool { return c.allAvailable(ctrl) })
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	resp, err := bitacorav1.NewAdminClient(public(t, c.Nodes[0])).CreateTopic(ctx, &bitacorav1.CreateTopicRequest{
		RequestId: "estado", Topic: "estado", Partitions: 1, ReplicationFactor: 3})
	if err != nil || resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
		t.Fatalf("CreateTopic: %v, %v", resp, err)
	}
	leader := c.byID(resp.GetMetadata().GetPartitions()[0].GetLeaderId())
	waitFor(t, "la líder confirma", func() bool { _, ok := tryProduceAll(ctx, t, leader, "estado", "a"); return ok })
	for _, v := range []string{"b", "c"} {
		if _, ok := tryProduceAll(ctx, t, leader, "estado", v); !ok {
			t.Fatalf("Produce de %s", v)
		}
	}
	// Un lote con identidad y su reintento; y una petición con una época que
	// no es la vigente.
	log := bitacorav1.NewLogClient(public(t, leader))
	partition := int32(0)
	b, _ := record.Encode([]record.Record{{TimestampMs: 1, Value: []byte("d")}}, record.Producer{ID: 77, Epoch: 0, BaseSequence: 0})
	for range 2 {
		if _, err := log.Produce(ctx, &bitacorav1.ProduceRequest{Topic: "estado", Partition: &partition,
			Acks: bitacorav1.Acks_ACKS_ALL, TimeoutMs: 2000, RecordBatch: b}); err != nil {
			t.Fatal(err)
		}
	}
	if code := produceWithEpoch(t, leader, "estado", 9, "rechazado"); code != bitacorav1.ErrorCode_ERROR_CODE_NOT_LEADER {
		t.Fatalf("Produce con la época 9: %v", code)
	}

	st, err := controllerv1.NewNodeClient(public(t, leader)).Status(ctx, &controllerv1.NodeStatusRequest{Topics: []string{"estado"}})
	if err != nil {
		t.Fatal(err)
	}
	// La espera inicial puede haber escrito «a» más de una vez mientras la
	// líder abría la réplica: cada lote tiene un registro, así que el LEO es
	// el número de lotes.
	if len(st.GetReplicas()) != 1 || st.GetReplicas()[0].GetRole() != "leader" || st.GetReplicas()[0].GetLogEndOffset() < 4 {
		t.Fatalf("réplicas de la líder %v; se esperaba la líder con al menos 4 registros", st.GetReplicas())
	}
	leo := st.GetReplicas()[0].GetLogEndOffset()
	cnt := st.GetCounters()
	if cnt.GetBatchesWritten() != leo || cnt.GetDuplicatesDropped() != 1 || cnt.GetEpochRejections() != 1 {
		t.Fatalf("contadores de la líder %v; se esperaban %d lotes, 1 duplicado y 1 rechazo por época", cnt, leo)
	}

	cli := buildCLI(t)
	var out []byte
	waitFor(t, "las tres réplicas al día", func() bool {
		var buf bytes.Buffer
		cmd := exec.Command(cli, "topics", "describe", "estado", "--addr", c.Nodes[0].ClientAddr)
		cmd.Stdout, cmd.Stderr = &buf, &buf
		if cmd.Run() != nil {
			return false
		}
		out = buf.Bytes()
		return len(regexp.MustCompile(fmt.Sprintf(`(?m)^estado\s+0\s+n\d\s+(líder|seguidora)\s+1\s+1\s+%d\s+%d\s`, leo, leo)).FindAll(out, -1)) == 3
	})
	if !regexp.MustCompile(fmt.Sprintf(`(?m)^estado\s+0\s+%s\s+líder\s+1\s+1\s+%d\s+%d\s+n\d,n\d,n\d$`, leader.ID, leo, leo)).Match(out) {
		t.Errorf("la líder no aparece con su ISR de tres:\n%s", out)
	}
}
