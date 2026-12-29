package main

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/alinadelanoval/bitacora/pkg/client"
	"github.com/alinadelanoval/bitacora/tools/history"
)

// groupAutoCommit es cada cuánto confirman los consumidores de la carga: corto,
// para que un fallo deje poco por releer y I-06 tenga muchos puntos.
const groupAutoCommit = 500 * time.Millisecond

// recorder anota en el historial lo que hace un miembro de un grupo: cuándo
// empieza y deja de usar cada partición, lo que lee y lo que confirma
// (tools/checker/README.md, «Formato»).
type recorder struct {
	out    *history.Writer
	topic  string
	group  string
	member string
	start  time.Time
	value  func([]byte) string // el valor que se anota de un registro leído

	mu  sync.Mutex
	err error // el primer error de escritura del historial
}

func (r *recorder) write(e history.Entry) {
	e.TS, e.Topic, e.Group, e.Member = now(), r.topic, r.group, r.member
	e.ElapsedUs = time.Since(r.start).Microseconds()
	if err := r.out.Write(e); err != nil {
		r.mu.Lock()
		if r.err == nil {
			r.err = err
		}
		r.mu.Unlock()
	}
}

func (r *recorder) Acquired(tp client.TopicPartition, epoch int32, _ int64) {
	r.write(history.Entry{Op: history.OpAcquire, Partition: tp.Partition, MemberEpoch: epoch})
}

func (r *recorder) Released(tp client.TopicPartition, epoch int32) {
	r.write(history.Entry{Op: history.OpRelease, Partition: tp.Partition, MemberEpoch: epoch})
}

func (r *recorder) Committed(offsets map[client.TopicPartition]int64, epoch int32, err error, lat time.Duration) {
	result := history.ResultOK
	switch {
	case err == nil:
	case client.Code(err) != 0:
		result = history.ResultFail // el coordinador respondió que no
	default:
		result = history.ResultIndeterminate // sin respuesta: pudo guardarse
	}
	for tp, off := range offsets {
		r.write(history.Entry{Op: history.OpCommit, Partition: tp.Partition, MemberEpoch: epoch,
			Offset: history.Int64(off), Result: result, LatencyUs: lat.Microseconds()})
	}
}

func (r *recorder) read(rec client.ConsumerRecord) {
	r.write(history.Entry{Op: history.OpRead, Partition: rec.Partition, Reader: r.member,
		Offset: history.Int64(rec.Offset), Value: r.value(rec.Value)})
}

// stay es cuánto permanece en el grupo el miembro i, de n, en su estancia
// número turn: la primera es más corta cuanto menor es i, para que salgan de
// uno en uno, y las demás duran lo que tarda el turno en volver a él.
func stay(churn time.Duration, i, n, turn int) time.Duration {
	if turn == 0 {
		return time.Duration(i+1) * churn
	}
	return time.Duration(n-1) * churn
}

// consumeWithChurn ejecuta el miembro i del grupo hasta que ctx termina. Con
// ChurnMs, sale al acabar cada estancia y vuelve ChurnMs después.
func consumeWithChurn(ctx context.Context, rt *router, w Workload, i int, crashEvery time.Duration,
	start time.Time, out *history.Writer) (reads, crashes int, err error) {
	member := fmt.Sprintf("lg-%d", i+1)
	if w.ChurnMs == 0 {
		return consume(ctx, rt, w, member, crashEvery, start, out)
	}
	churn := time.Duration(w.ChurnMs) * time.Millisecond
	for turn := 0; ctx.Err() == nil; turn++ {
		in, cancel := context.WithTimeout(ctx, stay(churn, i, w.Consumers, turn))
		n, _, err := consume(in, rt, w, member, 0, start, out)
		cancel()
		if reads += n; err != nil {
			return reads, 0, err
		}
		select {
		case <-ctx.Done():
		case <-time.After(churn):
		}
	}
	return reads, 0, nil
}

// consume ejecuta un miembro del grupo hasta que ctx termina: lee, anota cada
// registro y deja que el consumidor confirme cada groupAutoCommit. Al terminar
// lo cierra, que confirma lo leído y sale del grupo.
//
// Con crashEvery, el miembro cae cada ese tiempo como si su proceso muriera
// (GroupConsumer.Abort: ni confirma ni sale) y entra otro con un identificador
// nuevo, member-r1, member-r2…; lo leído y no confirmado se vuelve a leer.
func consume(ctx context.Context, rt *router, w Workload, member string, crashEvery time.Duration,
	start time.Time, out *history.Writer) (reads, crashes int, err error) {
	id := member
	for {
		rec := &recorder{out: out, topic: w.Topic, group: w.group(), member: id, start: start, value: rt.value}
		g, err := client.NewGroupConsumer(client.GroupConsumerConfig{
			ConsumerConfig: client.ConsumerConfig{Seeds: rt.seeds, MaxWait: 200 * time.Millisecond, DialOptions: rt.opts},
			Group:          w.group(), Topics: []string{w.Topic}, MemberID: id, OffsetReset: client.ResetEarliest,
			AutoCommitInterval: groupAutoCommit, Observer: rec})
		if err != nil {
			return reads, crashes, err
		}
		var crash <-chan time.Time
		if crashEvery > 0 {
			crash = time.After(crashEvery)
		}
		crashed := false
		for ctx.Err() == nil && !crashed {
			select {
			case <-crash:
				crashed = true
				continue
			default:
			}
			recs, _ := g.Poll(ctx) // los errores se resuelven solos: reintentos, cercado y vuelta al grupo
			for _, r := range recs {
				rec.read(r)
			}
			reads += len(recs)
		}
		if crashed {
			g.Abort()
			crashes++
			id = fmt.Sprintf("%s-r%d", member, crashes)
		} else {
			g.Close()
		}
		rec.mu.Lock()
		err = rec.err
		rec.mu.Unlock()
		if err != nil || !crashed {
			return reads, crashes, err
		}
	}
}

// group es el grupo de los consumidores de la carga.
func (w Workload) group() string {
	if w.ConsumerGroup != "" {
		return w.ConsumerGroup
	}
	return fmt.Sprintf("loadgen-%s", w.Topic)
}
