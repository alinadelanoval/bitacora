package faults

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"sync"
	"testing"
	"time"

	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/tools/history"
)

const groupPartitions = 4

// consumer es un miembro de un grupo que envía sus latidos al nodo entry.
type consumer struct {
	id    string
	entry *node
	topic string
	epoch int32
	owned []int32
}

func (m *consumer) beat(ctx context.Context, t *testing.T, epoch int32) (*bitacorav1.HeartbeatResponse, error) {
	req := &bitacorav1.HeartbeatRequest{GroupId: "g", MemberId: m.id, MemberEpoch: epoch}
	if epoch == 0 {
		req.Topics = []string{m.topic}
	} else {
		for _, p := range m.owned {
			req.OwnedPartitions = append(req.OwnedPartitions, &bitacorav1.TopicPartition{Topic: m.topic, Partition: p})
		}
	}
	resp, err := bitacorav1.NewGroupsClient(public(t, m.entry)).Heartbeat(ctx, req)
	if err == nil && resp.GetError() == bitacorav1.ErrorCode_ERROR_CODE_NONE && epoch >= 0 {
		m.epoch, m.owned = resp.GetMemberEpoch(), nil
		for _, p := range resp.GetAssignment().GetPartitions() {
			m.owned = append(m.owned, p.GetPartition())
		}
	}
	return resp, err
}

func (m *consumer) commit(ctx context.Context, t *testing.T, p int32, next int64) (bitacorav1.ErrorCode, error) {
	resp, err := bitacorav1.NewGroupsClient(public(t, m.entry)).CommitOffsets(ctx, &bitacorav1.CommitOffsetsRequest{
		GroupId: "g", MemberId: m.id, MemberEpoch: m.epoch, Offsets: []*bitacorav1.OffsetCommit{{
			TopicPartition: &bitacorav1.TopicPartition{Topic: m.topic, Partition: p}, NextOffset: next}},
	})
	return resp.GetError(), err
}

// committed devuelve el progreso del grupo en p según entry; 0 si no hay.
func committed(ctx context.Context, t *testing.T, entry *node, topic string, p int32) (int64, error) {
	resp, err := bitacorav1.NewGroupsClient(public(t, entry)).FetchCommittedOffsets(ctx, &bitacorav1.FetchCommittedOffsetsRequest{
		GroupId: "g", TopicPartitions: []*bitacorav1.TopicPartition{{Topic: topic, Partition: p}}})
	if err != nil || len(resp.GetOffsets()) == 0 {
		return 0, err
	}
	return resp.GetOffsets()[0].GetNextOffset(), nil
}

// groupCluster arranca cinco nodos con un tema y devuelve el controlador y otro
// nodo, por el que entran los clientes.
func groupCluster(t *testing.T) (c *cluster, ctrl, entry *node, topic string) {
	t.Helper()
	c = newClusterWith(t, true)
	ctrl = c.controllerNode(nil)
	waitFor(t, "cinco nodos disponibles", func() bool { return c.allAvailable(ctrl) })
	for _, n := range c.Nodes {
		if n != ctrl {
			entry = n
		}
	}
	resp, err := bitacorav1.NewAdminClient(public(t, entry)).CreateTopic(prodCtx(t), &bitacorav1.CreateTopicRequest{
		RequestId: "r", Topic: "pedidos", Partitions: groupPartitions, ReplicationFactor: 3})
	if err != nil || resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
		t.Fatalf("CreateTopic: %v, %v", resp, err)
	}
	return c, ctrl, entry, "pedidos"
}

// settle hace latir a los miembros hasta que se reparten todas las particiones.
func settle(t *testing.T, members ...*consumer) {
	t.Helper()
	waitFor(t, "el grupo converge", func() bool {
		total, stable := 0, true
		for _, m := range members {
			resp, err := m.beat(prodCtx(t), t, m.epoch)
			if err != nil || resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
				t.Fatalf("latido de %s: %v, %v", m.id, resp.GetError(), err)
			}
			total += len(m.owned)
			stable = stable && len(resp.GetPending().GetPartitions()) == 0 && m.epoch == resp.GetGroupEpoch()
		}
		return stable && total == groupPartitions
	})
}

// Un consumidor muere sin avisar: sale al vencer su sesión y otro sigue desde el
// último progreso que confirmó. Lo que intente confirmar después se rechaza.
func TestGroupProcesses_ConsumerSilent_AnotherResumesFromItsCommit(t *testing.T) {
	_, _, entry, topic := groupCluster(t)
	c1 := &consumer{id: "c1", entry: entry, topic: topic}
	c2 := &consumer{id: "c2", entry: entry, topic: topic}
	settle(t, c1)
	settle(t, c1, c2)
	lost := slices.Clone(c2.owned)
	for _, p := range lost {
		if code, err := c2.commit(prodCtx(t), t, p, 100+int64(p)); err != nil || code != bitacorav1.ErrorCode_ERROR_CODE_NONE {
			t.Fatalf("CommitOffsets: %v, %v", code, err)
		}
	}
	silent := time.Now()
	settle(t, c1) // c2 no vuelve a latir
	took := time.Since(silent)
	t.Logf("sus particiones cambian de dueño a los %v", took)
	if took < 9*time.Second {
		t.Errorf("c2 salió a los %v; su sesión dura 10 s", took)
	}
	for _, p := range lost {
		if got, err := committed(prodCtx(t), t, entry, topic, p); err != nil || got != 100+int64(p) {
			t.Errorf("partición %d: progreso %d, %v; se esperaba %d", p, got, err, 100+p)
		}
	}
	if code, err := c2.commit(prodCtx(t), t, lost[0], 500); err != nil || code != bitacorav1.ErrorCode_ERROR_CODE_UNKNOWN_MEMBER {
		t.Errorf("confirmación del expulsado: %v, %v; se esperaba UNKNOWN_MEMBER", code, err)
	}
}

// El controlador se queda parado con las conexiones abiertas: otro lo sustituye
// y el grupo sigue igual, sin reparto nuevo ni progreso perdido.
func TestGroupProcesses_ControllerPaused_GroupContinuesUnchanged(t *testing.T) {
	c, ctrl, entry, topic := groupCluster(t)
	c1 := &consumer{id: "c1", entry: entry, topic: topic}
	c2 := &consumer{id: "c2", entry: entry, topic: topic}
	settle(t, c1)
	settle(t, c1, c2)
	before := map[string][]int32{"c1": slices.Clone(c1.owned), "c2": slices.Clone(c2.owned)}
	epoch := c1.epoch
	for _, m := range []*consumer{c1, c2} {
		if code, err := m.commit(prodCtx(t), t, m.owned[0], 42); err != nil || code != bitacorav1.ErrorCode_ERROR_CODE_NONE {
			t.Fatalf("CommitOffsets: %v, %v", code, err)
		}
	}
	if err := c.Stop(ctrl); err != nil {
		t.Fatal(err)
	}
	defer c.Cont(ctrl)
	paused := time.Now()
	for _, m := range []*consumer{c1, c2} {
		resp, err := m.beat(prodCtx(t), t, m.epoch)
		if err != nil || resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
			t.Fatalf("latido de %s con otro controlador: %v, %v", m.id, resp.GetError(), err)
		}
		if resp.GetGroupEpoch() != epoch || !slices.Equal(m.owned, before[m.id]) {
			t.Errorf("%s: época %d y %v; antes, %d y %v", m.id, resp.GetGroupEpoch(), m.owned, epoch, before[m.id])
		}
		if got, err := committed(prodCtx(t), t, entry, topic, m.owned[0]); err != nil || got != 42 {
			t.Errorf("progreso %d, %v; se esperaba 42", got, err)
		}
	}
	t.Logf("los dos miembros laten con el controlador nuevo a los %v", time.Since(paused))
}

// F18: consumidores que entran, salen y mueren sin parar, con el controlador
// muerto a mitad. En ningún momento dos consumidores vivos usan la misma
// partición, y quien recibe una encuentra todo el progreso confirmado antes.
func TestGroupProcesses_Churn_OneUserPerPartitionAndNoProgressLost(t *testing.T) {
	c, ctrl, entry, topic := groupCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	stop := time.Now().Add(16 * time.Second)

	start := time.Now()
	path := filepath.Join(t.TempDir(), "history.ndjson")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	hist := history.NewWriter(f)
	// note anota un evento de m; took es lo que duró, si fue una petición.
	note := func(op string, m *consumer, p int32, offset *int64, result string, took time.Duration) {
		e := history.Entry{Op: op, TS: time.Now().Format(time.RFC3339Nano), Topic: topic, Partition: p, Group: "g",
			Member: m.id, MemberEpoch: m.epoch, Offset: offset, Result: result, LatencyUs: took.Microseconds(),
			ElapsedUs: time.Since(start).Microseconds()}
		if op == history.OpRead {
			e.Reader = m.id
		}
		if err := hist.Write(e); err != nil {
			t.Error(err)
		}
	}

	var mu sync.Mutex
	users := map[int32]string{}    // quién usa cada partición, según los consumidores
	confirmed := map[int32]int64{} // mayor progreso confirmado
	var moves, commits int
	// use anota las particiones que m usa a partir de ahora.
	use := func(m *consumer, parts []int32) {
		mu.Lock()
		defer mu.Unlock()
		for p, id := range users {
			if id == m.id && !slices.Contains(parts, p) {
				delete(users, p)
				note(history.OpRelease, m, p, nil, "", 0)
			}
		}
		for _, p := range parts {
			if other := users[p]; other != "" && other != m.id {
				t.Errorf("la partición %d la usan %s y %s", p, other, m.id)
			} else if other == "" {
				moves++
				note(history.OpAcquire, m, p, nil, "", 0)
			}
			users[p] = m.id
		}
	}
	var wg sync.WaitGroup
	for i := range 5 {
		wg.Go(func() {
			r := rand.New(rand.NewPCG(uint64(i), 7))
			for life := 0; time.Now().Before(stop) && ctx.Err() == nil; life++ {
				m := &consumer{id: fmt.Sprintf("c%d-%d", i, life), entry: entry, topic: topic}
				for beats := 5 + r.IntN(25); beats > 0 && time.Now().Before(stop); beats-- {
					resp, err := m.beat(ctx, t, m.epoch)
					if err != nil {
						continue // no se sabe si llegó: se repite el mismo latido
					}
					if resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NONE {
						m.epoch, m.owned = 0, nil // lo que tenía ya no es suyo
					}
					use(m, m.owned)
					for _, p := range m.owned {
						mu.Lock()
						want := confirmed[p]
						mu.Unlock()
						got, err := committed(ctx, t, entry, topic, p)
						if err != nil {
							continue
						}
						if got < want {
							t.Errorf("%s lee el progreso %d en la partición %d; ya se había confirmado %d", m.id, got, p, want)
						}
						// El consumidor empieza por el progreso que acaba de recibir.
						note(history.OpRead, m, p, &got, "", 0)
						sent, result, next := time.Now(), history.ResultOK, got+1
						code, err := m.commit(ctx, t, p, next)
						if err != nil {
							result = history.ResultIndeterminate
						} else if code != bitacorav1.ErrorCode_ERROR_CODE_NONE {
							result = history.ResultFail
						}
						note(history.OpCommit, m, p, &next, result, time.Since(sent))
						if result == history.ResultOK {
							mu.Lock()
							confirmed[p] = max(confirmed[p], got+1)
							commits++
							mu.Unlock()
						}
					}
					time.Sleep(20 * time.Millisecond)
				}
				use(m, nil) // deja de usarlas y sale, o muere sin avisar
				if r.IntN(10) > 0 {
					m.beat(ctx, t, -1)
				}
			}
		})
	}
	wg.Go(func() {
		time.Sleep(5 * time.Second)
		c.Kill(ctrl)
	})
	wg.Wait()
	t.Logf("%d cambios de dueño y %d confirmaciones", moves, commits)
	if moves < 10 || commits < 50 {
		t.Errorf("solo %d cambios de dueño y %d confirmaciones: la prueba no ejercitó el grupo", moves, commits)
	}
	out, err := exec.Command("go", "run", "../../tools/checker", "-history", path).CombinedOutput()
	for _, id := range []string{"I-06", "I-07"} {
		if ok, _ := regexp.Match(id+` .* verified `, out); err != nil || !ok {
			t.Errorf("%s no queda comprobada: %v", id, err)
		}
	}
	t.Logf("checker:\n%s", out)
}
