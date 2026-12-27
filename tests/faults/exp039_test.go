package faults

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/auth"
	"github.com/alinadelanoval/bitacora/internal/record"
	"github.com/alinadelanoval/bitacora/internal/storage"
	"github.com/alinadelanoval/bitacora/pkg/client"
)

// TestEXP039 ejecuta el experimento EXP-039 (F21, réplica de una petición
// autenticada) sobre cinco procesos bitacorad con autenticación: en cada ronda,
// alguien que ha capturado una escritura legítima (con su token y sus bytes) la
// reenvía tal cual exp039Replays veces, con identidad de productor y sin ella.
// Al final reenvía otra vez la primera petición con identidad, que para
// entonces ya está fuera de la ventana de deduplicación.
// Escribe una línea NDJSON por ronda en $BITACORA_EXP039_OUT/runs.ndjson y el
// resumen en summary.json. Sin esa variable, no se ejecuta.
//
//	BITACORA_EXP039_OUT=evidence/phase-2-native/EXP-039-f21-replica-autenticada/runs/1 \
//	BITACORA_EXP039_ROUNDS=20 go test -count=1 -run TestEXP039 -timeout 10m ./tests/faults
func TestEXP039(t *testing.T) {
	out := os.Getenv("BITACORA_EXP039_OUT")
	if out == "" {
		t.Skip("experimento: requiere BITACORA_EXP039_OUT")
	}
	if !filepath.IsAbs(out) {
		out = filepath.Join("..", "..", out) // go test se ejecuta en el directorio del paquete
	}
	rounds := 20
	if s := os.Getenv("BITACORA_EXP039_ROUNDS"); s != "" {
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
	sum := runEXP039(t, rounds, json.NewEncoder(runs))
	data, _ := json.MarshalIndent(sum, "", "  ")
	if err := os.WriteFile(filepath.Join(out, "summary.json"), append(data, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Logf("resumen: %s", data)
}

// exp039Replays es cuántas veces se reenvía cada petición capturada.
const exp039Replays = 5

// exp039Round es una línea de runs.ndjson.
type exp039Round struct {
	Round int `json:"round"`
	// Con identidad de productor.
	IdemOriginalOK bool  `json:"idem_original_ok"`
	IdemOffset     int64 `json:"idem_offset"`
	IdemDuplicate  int   `json:"idem_duplicate"`   // reenvíos respondidos con DUPLICATE_SEQUENCE
	IdemSameOffset int   `json:"idem_same_offset"` // de ellos, con el offset del original
	IdemOther      int   `json:"idem_other"`       // reenvíos con otra respuesta
	// Sin identidad.
	PlainOriginalOK bool      `json:"plain_original_ok"`
	PlainWritten    int       `json:"plain_written"` // reenvíos aceptados como escrituras nuevas
	PlainOther      int       `json:"plain_other"`
	FinishedAt      time.Time `json:"finished_at"`
}

// exp039Summary es summary.json.
type exp039Summary struct {
	Rounds         int `json:"rounds"`
	Replays        int `json:"replays_per_request"`
	IdemDuplicate  int `json:"idem_duplicate"`
	IdemSameOffset int `json:"idem_same_offset"`
	IdemOther      int `json:"idem_other"`
	PlainWritten   int `json:"plain_written"`
	PlainOther     int `json:"plain_other"`
	// Copias de cada valor en la lectura final del log: con identidad debe
	// haber una; sin ella, una por envío aceptado.
	IdemCopies  map[int]int `json:"idem_copies"`  // copias → valores con ese número de copias
	PlainCopies map[int]int `json:"plain_copies"` // ídem
	Records     int         `json:"records"`
	// LateReplay es la respuesta al reenvío tardío de la primera petición
	// con identidad, cuando ya hay más de storage.ProducerWindow lotes más
	// nuevos del mismo productor.
	LateReplay string    `json:"late_replay,omitempty"`
	FinishedAt time.Time `json:"finished_at"`
}

func runEXP039(t *testing.T, rounds int, enc *json.Encoder) exp039Summary {
	a := newAuthFiles(t)
	c := newClusterAuth(t, true, a)
	c.controllerNode(nil)
	for _, n := range c.Nodes {
		waitFor(t, n.ID+" ve a los cinco disponibles", func() bool { return c.allAvailable(n) })
	}
	const topic = "capturas"
	dial := func(addr, token string) *client.Client {
		cl, err := client.Dial(addr, client.WithToken(token))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { cl.Close() })
		return cl
	}
	admin := dial(c.Nodes[0].ClientAddr, a.tokens[auth.RoleAdmin])
	if _, err := admin.CreateTopic(adminCtx(t), "r-capturas", topic, 1, 4); err != nil {
		t.Fatal(err)
	}
	md, err := admin.Admin.GetMetadata(adminCtx(t), &pb.GetMetadataRequest{Topics: []string{topic}})
	if err != nil {
		t.Fatal(err)
	}
	addrOf := map[string]string{}
	for _, n := range md.GetNodes() {
		addrOf[n.GetNodeId()] = n.GetAddress()
	}
	leaderAddr := addrOf[md.GetTopics()[0].GetPartitions()[0].GetLeaderId()]
	// Quien captura el tráfico tiene el token del productor y los bytes de la
	// petición; envía desde su propia conexión.
	producer := dial(leaderAddr, a.tokens[auth.RoleProducer])
	attacker := dial(leaderAddr, a.tokens[auth.RoleProducer])
	reader := dial(leaderAddr, a.tokens[auth.RoleConsumer])
	waitFor(t, "la partición acepta escrituras", func() bool {
		_, err := producer.Produce(adminCtx(t), topic, 0, pb.Acks_ACKS_ALL, 5000,
			[]record.Record{{TimestampMs: time.Now().UnixMilli(), Value: []byte("partida")}})
		return err == nil
	})
	id, err := producer.Admin.InitProducerId(adminCtx(t), &pb.InitProducerIdRequest{RequestId: "exp039"})
	if err != nil || id.GetError() != pb.ErrorCode_ERROR_CODE_NONE {
		t.Fatalf("InitProducerId: %v %v", id.GetError(), err)
	}
	partition := int32(0)
	request := func(value string, p record.Producer) *pb.ProduceRequest {
		b, err := record.Encode([]record.Record{{TimestampMs: time.Now().UnixMilli(), Value: []byte(value)}}, p)
		if err != nil {
			t.Fatal(err)
		}
		return &pb.ProduceRequest{Topic: topic, Partition: &partition, Acks: pb.Acks_ACKS_ALL, TimeoutMs: 5000,
			RecordBatch: b}
	}
	send := func(cl *client.Client, req *pb.ProduceRequest) *pb.ProduceResponse {
		resp, err := cl.Log.Produce(adminCtx(t), req)
		if err != nil {
			t.Fatalf("Produce: %v", err)
		}
		return resp
	}

	sum := exp039Summary{Rounds: rounds, Replays: exp039Replays}
	var first *pb.ProduceRequest
	for r := range rounds {
		rec := exp039Round{Round: r}
		// Con identidad: el original y sus reenvíos idénticos.
		idem := request(fmt.Sprintf("idem-%03d", r), record.Producer{ID: id.GetProducerId(),
			Epoch: int16(id.GetProducerEpoch()), BaseSequence: int32(r)})
		if r == 0 {
			first = idem
		}
		orig := send(producer, idem)
		rec.IdemOriginalOK, rec.IdemOffset = orig.GetError() == pb.ErrorCode_ERROR_CODE_NONE, orig.GetBaseOffset()
		for range exp039Replays {
			resp := send(attacker, idem)
			switch {
			case resp.GetError() == pb.ErrorCode_ERROR_CODE_DUPLICATE_SEQUENCE:
				rec.IdemDuplicate++
				if resp.GetBaseOffset() == rec.IdemOffset {
					rec.IdemSameOffset++
				}
			default:
				rec.IdemOther++
			}
		}
		// Sin identidad: el original y sus reenvíos idénticos.
		plain := request(fmt.Sprintf("plain-%03d", r), record.NoProducer)
		rec.PlainOriginalOK = send(producer, plain).GetError() == pb.ErrorCode_ERROR_CODE_NONE
		for range exp039Replays {
			if send(attacker, plain).GetError() == pb.ErrorCode_ERROR_CODE_NONE {
				rec.PlainWritten++
			} else {
				rec.PlainOther++
			}
		}
		rec.FinishedAt = time.Now().UTC()
		if err := enc.Encode(rec); err != nil {
			t.Fatal(err)
		}
		sum.IdemDuplicate += rec.IdemDuplicate
		sum.IdemSameOffset += rec.IdemSameOffset
		sum.IdemOther += rec.IdemOther
		sum.PlainWritten += rec.PlainWritten
		sum.PlainOther += rec.PlainOther
	}

	// Reenvío tardío: la primera petición con identidad, cuando ya quedó fuera
	// de la ventana de lotes que la líder recuerda de cada productor.
	if rounds > storage.ProducerWindow {
		sum.LateReplay = send(attacker, first).GetError().String()
	}

	// Lectura final: cuántas copias de cada valor quedaron en el log.
	copies := map[string]int{}
	for offset := int64(0); ; {
		recs, hw, err := reader.Fetch(adminCtx(t), topic, 0, offset, 1<<20, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, rr := range recs {
			copies[string(rr.Value)]++
		}
		sum.Records += len(recs)
		if len(recs) == 0 || recs[len(recs)-1].Offset+1 >= hw {
			break
		}
		offset = recs[len(recs)-1].Offset + 1
	}
	sum.IdemCopies, sum.PlainCopies = map[int]int{}, map[int]int{}
	for r := range rounds {
		sum.IdemCopies[copies[fmt.Sprintf("idem-%03d", r)]]++
		sum.PlainCopies[copies[fmt.Sprintf("plain-%03d", r)]]++
	}
	sum.FinishedAt = time.Now().UTC()
	return sum
}
