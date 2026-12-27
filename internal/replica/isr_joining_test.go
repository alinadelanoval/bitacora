package replica

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/alinadelanoval/bitacora/internal/metadata"
)

// joiningCluster prepara pedidos-0 en n1 con el ISR n1, n2 y a n3 al día y
// fuera de él, listo para que la líder pida readmitirlo.
func joiningCluster(t *testing.T, ctrl *fakeController) (*Local, *Partition) {
	t.Helper()
	ml := ctrl.ml
	available(t, ml, "n1", "n2", "n3")
	mp := partitionOf(ml, 0)
	ml.apply(t, metadata.ISRChange{Topic: "pedidos", Partition: 0, ISR: []string{"n1", "n2"},
		LeaderEpoch: mp.LeaderEpoch, PartitionEpoch: mp.PartitionEpoch})
	l := NewLocal(LocalConfig{Node: "n1", Dir: t.TempDir(), ISR: ctrl, LagTimeMax: time.Hour, MinInsyncReplicas: 2}, ml)
	t.Cleanup(func() { l.closeAll() })
	l.reconcile(context.Background(), ml.Current())
	p, err := l.Get("pedidos", 0)
	if err != nil {
		t.Fatal(err)
	}
	appendValue(t, p, "a")
	fetched(t, p, "n2", 1)
	fetched(t, p, "n3", 1)
	return l, p
}

func appendValue(t *testing.T, p *Partition, value string) {
	t.Helper()
	if _, err := p.Append(context.Background(), batch(t, value)); err != nil {
		t.Fatal(err)
	}
}

// fetched registra que la réplica pidió desde offset: tiene todo lo anterior.
func fetched(t *testing.T, p *Partition, id string, offset int64) {
	t.Helper()
	p.recordFetch(id, offset, p.Log().LogEndOffset())
	if err := p.advance(); err != nil {
		t.Fatal(err)
	}
}

// El controlador ya aplicó la vuelta de n3, y puede elegirla, pero la imagen
// no ha llegado a la líder: lo que se escribe entonces no se confirma sin n3.
func TestLocalCheckISR_ReplicaJoining_CountsBeforeTheImage(t *testing.T) {
	ctrl := &fakeController{ml: cluster(t)}
	l, p := joiningCluster(t, ctrl)
	wantHW(t, p, 1, "n1 y n2 lo tienen")

	l.checkISR(context.Background(), time.Now(), map[key]isrSent{})
	if isr := partitionOf(ctrl.ml, 0).ISR; !slices.Contains(isr, "n3") {
		t.Fatalf("el controlador no readmitió a n3: %v", isr)
	}
	if slices.Contains(p.ISR(), "n3") {
		t.Fatal("la líder ya adoptó la imagen: la prueba no cubre el intervalo")
	}
	appendValue(t, p, "b")
	fetched(t, p, "n2", 2)
	wantHW(t, p, 1, "n3 puede ser elegida y no tiene el segundo lote")
	fetched(t, p, "n3", 2)
	wantHW(t, p, 2, "lo tienen las tres")
}

// La imagen que saca otra vez a la réplica libera a la líder de esperarla.
func TestPartitionSetISR_NewImage_ResolvesTheRequest(t *testing.T) {
	ctrl := &fakeController{ml: cluster(t)}
	l, p := joiningCluster(t, ctrl)
	l.checkISR(context.Background(), time.Now(), map[key]isrSent{})
	appendValue(t, p, "b")
	fetched(t, p, "n2", 2)
	if err := p.setISR([]string{"n1", "n2"}); err != nil {
		t.Fatal(err)
	}
	wantHW(t, p, 1, "una imagen con el mismo ISR no dice nada de la petición")
	if err := p.setISR([]string{"n1", "n2", "n3"}); err != nil {
		t.Fatal(err)
	}
	if err := p.setISR([]string{"n1", "n2"}); err != nil {
		t.Fatal(err)
	}
	wantHW(t, p, 2, "n3 entró y salió")
}

// Un rechazo del controlador asegura que no se aplicó; otro error, no.
func TestLocalCheckISR_JoiningFails_ForgottenOnlyIfRejected(t *testing.T) {
	for _, c := range []struct {
		name string
		err  error
		want int64
	}{
		{"rechazada", ErrISRRejected, 2},
		{"plazo vencido", context.DeadlineExceeded, 1},
		{"época antigua", errors.New("época de partición antigua"), 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctrl := &fakeController{ml: cluster(t), fail: c.err}
			l, p := joiningCluster(t, ctrl)
			sent := map[key]isrSent{}
			now := time.Now()
			l.checkISR(context.Background(), now, sent)
			appendValue(t, p, "b")
			fetched(t, p, "n2", 2)
			wantHW(t, p, c.want, "tras la respuesta del controlador")
			if c.want == 2 {
				return
			}
			// n3 se queda atrás, pero hay que saber si entró: se repite.
			l.checkISR(context.Background(), now.Add(isrRetry), sent)
			if n := len(ctrl.requests()); n != 2 {
				t.Fatalf("%d peticiones; se esperaba repetir la que quedó sin resolver", n)
			}
			ctrl.fail = ErrISRRejected
			l.checkISR(context.Background(), now.Add(2*isrRetry), sent)
			wantHW(t, p, 2, "el controlador aseguró que n3 no entró")
		})
	}
}
