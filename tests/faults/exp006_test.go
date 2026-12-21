package faults

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/auth"
	"github.com/alinadelanoval/bitacora/internal/record"
	"github.com/alinadelanoval/bitacora/pkg/client"
)

// TestEXP006 ejecuta el experimento EXP-006 (F20, operación no autorizada)
// sobre cinco procesos bitacorad con autenticación y escribe en
// $BITACORA_EXP006_OUT una línea NDJSON por ronda (runs.ndjson) y el resumen
// (summary.json). Sin esa variable, no se ejecuta.
//
//	BITACORA_EXP006_OUT=evidence/phase-2-native/EXP-006-f20-operacion-no-autorizada \
//	BITACORA_EXP006_ROUNDS=20 go test -count=1 -run TestEXP006 -timeout 10m ./tests/faults
func TestEXP006(t *testing.T) {
	out := os.Getenv("BITACORA_EXP006_OUT")
	if out == "" {
		t.Skip("experimento: requiere BITACORA_EXP006_OUT")
	}
	if !filepath.IsAbs(out) {
		out = filepath.Join("..", "..", out) // go test se ejecuta en el directorio del paquete
	}
	rounds := 20
	if s := os.Getenv("BITACORA_EXP006_ROUNDS"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil {
			t.Fatal(err)
		}
		rounds = n
	}
	if err := os.MkdirAll(out, 0o755); err != nil {
		t.Fatal(err)
	}
	runs, err := os.Create(filepath.Join(out, "runs.ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	defer runs.Close()
	sum := runEXP006(t, rounds, json.NewEncoder(runs))
	data, _ := json.MarshalIndent(sum, "", "  ")
	if err := os.WriteFile(filepath.Join(out, "summary.json"), append(data, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Logf("resumen: %s", data)
}

// exp006Round es una línea de runs.ndjson.
type exp006Round struct {
	Round        int       `json:"round"`
	Attempts     int       `json:"attempts"`       // llamadas no autorizadas enviadas
	Denied       int       `json:"denied"`         // respondidas con PERMISSION_DENIED en el campo error
	Accepted     int       `json:"accepted"`       // respondidas con cualquier otra cosa
	ChannelErrs  int       `json:"channel_errs"`   // fallos del canal (estado gRPC)
	LegitOK      int       `json:"legit_ok"`       // escrituras del productor autorizado
	LegitFailed  int       `json:"legit_failed"`   // escrituras del productor autorizado que fallaron
	DenyMs       []float64 `json:"deny_ms"`        // latencia de cada rechazo
	SecretInResp int       `json:"secret_in_resp"` // respuestas que contienen un token o su hash
	FinishedAt   time.Time `json:"finished_at"`
}

// exp006Summary es summary.json.
type exp006Summary struct {
	Rounds          int            `json:"rounds"`
	Attempts        int            `json:"attempts"`
	Denied          int            `json:"denied"`
	Accepted        int            `json:"accepted"`
	ChannelErrs     int            `json:"channel_errs"`
	LegitOK         int            `json:"legit_ok"`
	LegitFailed     int            `json:"legit_failed"`
	DenyMsP50       float64        `json:"deny_ms_p50"`
	DenyMsP95       float64        `json:"deny_ms_p95"`
	DenyMsP99       float64        `json:"deny_ms_p99"`
	DenyMsMax       float64        `json:"deny_ms_max"`
	HWExpected      []int64        `json:"hw_expected"` // por partición: datos de partida + escrituras autorizadas
	HWObserved      []int64        `json:"hw_observed"`
	IntruderTopics  []string       `json:"intruder_topics"`   // temas «intruso-*» vistos en algún nodo
	AuditDenied     map[string]int `json:"audit_denied"`      // eventos denied por nodo
	AuditExpected   map[string]int `json:"audit_expected"`    // los que debía haber por nodo
	AuditByReason   map[string]int `json:"audit_by_reason"`   // eventos denied por motivo, en total
	AuditWithSecret int            `json:"audit_with_secret"` // líneas de log de cualquier nodo con un token o su hash
	SecretInResp    int            `json:"secret_in_resp"`
	FinishedAt      time.Time      `json:"finished_at"`
}

func runEXP006(t *testing.T, rounds int, enc *json.Encoder) exp006Summary {
	a := newAuthFiles(t)
	c := newClusterAuth(t, true, a)
	c.controllerNode(nil)
	for _, n := range c.nodes {
		waitFor(t, n.id+" ve a los cinco disponibles", func() bool { return c.allAvailable(n) })
	}
	const topic, partitions, baseline = "pedidos", 3, 10
	dial := func(addr, token string) *client.Client {
		cl, err := client.Dial(addr, client.WithToken(token))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { cl.Close() })
		return cl
	}
	admin := dial(c.nodes[0].clientAddr, a.tokens[auth.RoleAdmin])
	if _, err := admin.CreateTopic(adminCtx(t), "r-pedidos", topic, partitions, 3); err != nil {
		t.Fatal(err)
	}

	// El líder de cada partición, con el token de productor y con el de
	// consumidor (este, para medir el high watermark).
	md, err := admin.Admin.GetMetadata(adminCtx(t), &pb.GetMetadataRequest{Topics: []string{topic}})
	if err != nil {
		t.Fatal(err)
	}
	addrOf := map[string]string{}
	for _, n := range md.GetNodes() {
		addrOf[n.GetNodeId()] = n.GetAddress()
	}
	leaderProd := make([]*client.Client, partitions)
	leaderCons := make([]*client.Client, partitions)
	for _, p := range md.GetTopics()[0].GetPartitions() {
		leaderProd[p.GetPartition()] = dial(addrOf[p.GetLeaderId()], a.tokens[auth.RoleProducer])
		leaderCons[p.GetPartition()] = dial(addrOf[p.GetLeaderId()], a.tokens[auth.RoleConsumer])
	}
	hw := func(p int32) int64 {
		_, h, err := leaderCons[p].Fetch(adminCtx(t), topic, p, 0, 1, 0)
		if err != nil {
			return -1
		}
		return h
	}
	// Crear un tema es asíncrono en los líderes (ADR-011): se espera a que
	// las tres particiones respondan.
	for p := range int32(partitions) {
		waitFor(t, fmt.Sprintf("p%d utilizable", p), func() bool { return hw(p) >= 0 })
	}
	legit := func(p int32, v string) bool {
		_, err := leaderProd[p].Produce(adminCtx(t), topic, p, pb.Acks_ACKS_ALL, 5000,
			[]record.Record{{TimestampMs: time.Now().UnixMilli(), Value: []byte(v)}})
		return err == nil
	}
	expected := make([]int64, partitions)
	for p := range int32(partitions) {
		for i := range baseline {
			if !legit(p, fmt.Sprintf("partida-%d", i)) {
				t.Fatalf("escritura de partida en p%d", p)
			}
		}
		expected[p] = baseline
	}

	// Los atacantes: en cada nodo, el token de consumidor (F20), una llamada
	// sin token y un token que no existe.
	attackers := []struct {
		kind, token string
	}{{"consumer", a.tokens[auth.RoleConsumer]}, {"sin-token", ""}, {"desconocido", randomToken(t)}}
	secrets := []string{a.clusterToken, attackers[2].token}
	for _, tok := range a.tokens {
		secrets = append(secrets, tok)
	}
	containsSecret := func(b []byte) bool {
		for _, s := range secrets {
			if strings.Contains(string(b), s) || strings.Contains(string(b), auth.HashToken(s)) {
				return true
			}
		}
		return false
	}
	type target struct {
		node   *node
		kind   string
		client *client.Client
	}
	var targets []target
	for _, n := range c.nodes {
		for _, at := range attackers {
			targets = append(targets, target{n, at.kind, dial(n.clientAddr, at.token)})
		}
	}

	sum := exp006Summary{Rounds: rounds, IntruderTopics: []string{}, AuditExpected: map[string]int{}, AuditDenied: map[string]int{},
		AuditByReason: map[string]int{}}
	var allMs []float64
	for r := range rounds {
		rec := exp006Round{Round: r}
		for p := range int32(partitions) { // tráfico autorizado a la vez que el ataque
			if legit(p, fmt.Sprintf("ronda-%d", r)) {
				rec.LegitOK++
				expected[p]++
			} else {
				rec.LegitFailed++
			}
		}
		for i, tg := range targets {
			call := func(do func() (proto.Message, error)) {
				rec.Attempts++
				sum.AuditExpected[tg.node.id]++
				start := time.Now()
				resp, err := do()
				ms := float64(time.Since(start).Microseconds()) / 1000
				switch {
				case err != nil:
					rec.ChannelErrs++
				case resp.(interface{ GetError() pb.ErrorCode }).GetError() == pb.ErrorCode_ERROR_CODE_PERMISSION_DENIED:
					rec.Denied++
					rec.DenyMs = append(rec.DenyMs, ms)
				default:
					rec.Accepted++
				}
				if resp != nil {
					if b, _ := proto.Marshal(resp); containsSecret(b) {
						rec.SecretInResp++
					}
				}
				if err != nil && containsSecret([]byte(err.Error())) {
					rec.SecretInResp++
				}
			}
			for p := range int32(partitions) {
				part := p
				batch, _ := record.Encode([]record.Record{{TimestampMs: 1, Value: []byte("intruso")}}, record.NoProducer)
				call(func() (proto.Message, error) {
					return tg.client.Log.Produce(adminCtx(t), &pb.ProduceRequest{Topic: topic, Partition: &part,
						Acks: pb.Acks_ACKS_ALL, TimeoutMs: 5000, RecordBatch: batch})
				})
			}
			call(func() (proto.Message, error) {
				return tg.client.Admin.CreateTopic(adminCtx(t), &pb.CreateTopicRequest{
					RequestId: fmt.Sprintf("x-%d-%d", r, i), Topic: fmt.Sprintf("intruso-%d-%d", r, i),
					Partitions: 1, ReplicationFactor: 3})
			})
		}
		rec.FinishedAt = time.Now().UTC()
		if err := enc.Encode(rec); err != nil {
			t.Fatal(err)
		}
		sum.Attempts += rec.Attempts
		sum.Denied += rec.Denied
		sum.Accepted += rec.Accepted
		sum.ChannelErrs += rec.ChannelErrs
		sum.LegitOK += rec.LegitOK
		sum.LegitFailed += rec.LegitFailed
		sum.SecretInResp += rec.SecretInResp
		allMs = append(allMs, rec.DenyMs...)
	}

	// Estado después del ataque.
	time.Sleep(time.Second) // por si un CreateTopic aceptado tardara en llegar a todos
	sum.HWExpected = expected
	for p := range int32(partitions) {
		sum.HWObserved = append(sum.HWObserved, hw(p))
	}
	for _, n := range c.nodes {
		resp, err := dial(n.clientAddr, a.tokens[auth.RoleAdmin]).Admin.GetMetadata(adminCtx(t), &pb.GetMetadataRequest{})
		if err != nil {
			t.Fatalf("GetMetadata en %s: %v", n.id, err)
		}
		for _, tm := range resp.GetTopics() {
			if strings.HasPrefix(tm.GetTopic(), "intruso") && !slices.Contains(sum.IntruderTopics, tm.GetTopic()) {
				sum.IntruderTopics = append(sum.IntruderTopics, tm.GetTopic())
			}
		}
	}
	for _, n := range c.nodes {
		for _, e := range auditEvents(t, n) {
			if e["event"] == "denied" {
				sum.AuditDenied[n.id]++
				sum.AuditByReason[fmt.Sprint(e["reason"])]++
			}
		}
		data, err := os.ReadFile(filepath.Join(n.dir, "bitacorad.log"))
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(string(data), "\n") {
			if containsSecret([]byte(line)) {
				sum.AuditWithSecret++
			}
		}
	}
	slices.Sort(allMs)
	if len(allMs) > 0 {
		at := func(q float64) float64 { return allMs[min(len(allMs)-1, int(q*float64(len(allMs))))] }
		sum.DenyMsP50, sum.DenyMsP95, sum.DenyMsP99, sum.DenyMsMax = at(0.5), at(0.95), at(0.99), allMs[len(allMs)-1]
	}
	sum.FinishedAt = time.Now().UTC()
	return sum
}
