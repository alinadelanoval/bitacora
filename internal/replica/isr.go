package replica

import (
	"context"
	"errors"
	"slices"
	"time"
)

// DefaultLagTimeMax es replica.lag.time.max.ms por defecto: cuánto puede pasar
// una seguidora del ISR sin estar al día antes de que la líder pida sacarla.
const DefaultLagTimeMax = 10 * time.Second

// AlterISRRequest es lo que la líder pide al controlador para cambiar el ISR
// de una partición. LeaderEpoch y PartitionEpoch son los de la imagen sobre la
// que decidió: si la partición cambió desde entonces, el controlador lo
// rechaza y la líder vuelve a decidir con la imagen nueva.
type AlterISRRequest struct {
	Topic          string
	Partition      int32
	Leader         string
	LeaderEpoch    int32
	PartitionEpoch int32
	ISR            []string
}

// ErrISRRejected indica que el controlador rechazó un cambio de ISR sin
// aplicarlo, por ejemplo porque añade un nodo cercado.
var ErrISRRejected = errors.New("replica: el controlador no aplicó el cambio de ISR")

// ISRAlterer lleva al controlador las peticiones de cambio de ISR. El ISR
// nuevo no se aplica al responder: llega, como cualquier cambio, con la
// imagen de metadatos siguiente. AlterISR devuelve ErrISRRejected solo si es
// seguro que el cambio no se aplicó; con cualquier otro error pudo aplicarse.
type ISRAlterer interface {
	AlterISR(ctx context.Context, req AlterISRRequest) error
}

// desiredISR es el ISR que esta líder pediría ahora, con lag como
// replica.lag.time.max.ms:
//
//   - sale una seguidora del ISR que lleva más de lag sin estar al día. Una
//     que no ha pedido nada en esta época cuenta desde la primera vez que la
//     líder lo comprueba, y una que acaba de volver, desde que volvió;
//   - entra una réplica fuera del ISR que ha pedido en esta época desde un
//     offset que alcanza el high watermark y el comienzo de la época: con
//     eso tiene todo lo confirmado y nada de una historia anterior que esta
//     líder no tenga;
//   - la líder no sale nunca, y tampoco una réplica cuya entrada ya pidió,
//     hasta conocer el resultado.
//
// Devuelve false si coincide con el ISR actual o si la réplica se retiró.
func (p *Partition) desiredISR(now time.Time, lag time.Duration) ([]string, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.desiredLocked(now, lag)
}

// requestISR decide como desiredISR y, además, empieza a contar para confirmar
// con las réplicas que añade. Las dos cosas ocurren a la vez: si el high
// watermark avanzara entre la decisión y la petición, una réplica podría entrar
// en el ISR sin tener lo último confirmado.
func (p *Partition) requestISR(now time.Time, lag time.Duration) ([]string, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	isr, change := p.desiredLocked(now, lag)
	if !change {
		return nil, false
	}
	p.joining = nil
	for _, id := range isr {
		if !slices.Contains(p.isr, id) {
			p.joining = append(p.joining, id)
		}
	}
	return isr, true
}

// rejectISR deja de contar con las réplicas pedidas: el controlador aseguró
// que el cambio no se aplicó.
func (p *Partition) rejectISR() error {
	p.mu.Lock()
	p.joining = nil
	p.mu.Unlock()
	return p.advance()
}

// desiredLocked es desiredISR con p.mu tomado.
func (p *Partition) desiredLocked(now time.Time, lag time.Duration) ([]string, bool) {
	if p.retired {
		return nil, false
	}
	if p.checkedSince.IsZero() {
		p.checkedSince = now
	}
	hw := p.log.HighWatermark()
	var isr []string
	for _, id := range p.cfg.Replicas {
		st, fetched := p.followers[id]
		in := slices.Contains(p.isr, id)
		switch {
		case id == p.cfg.Node || slices.Contains(p.joining, id):
			in = true
		case in:
			in = now.Sub(later(later(st.lastCaughtUp, st.admitted), p.checkedSince)) <= lag
		default:
			in = fetched && st.leo >= max(hw, p.epochStart)
		}
		if in {
			isr = append(isr, id)
		}
	}
	if sameMembers(isr, p.isr) {
		return nil, false
	}
	return isr, true
}

// sameMembers indica si a y b tienen los mismos elementos, sin importar el
// orden.
func sameMembers(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for _, x := range a {
		if !slices.Contains(b, x) {
			return false
		}
	}
	return true
}

const (
	// isrRetry es cuánto espera una líder para repetir la misma petición de
	// cambio de ISR si la imagen no ha cambiado: la respuesta pudo perderse o
	// la imagen tardar en llegar.
	isrRetry = time.Second
	// isrRequestTimeout limita cada petición al controlador.
	isrRequestTimeout = 3 * time.Second
)

// ISR devuelve el ISR que usa esta réplica líder.
func (p *Partition) ISR() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.isr)
}

// wakeISR pide una revisión del ISR sin esperar al siguiente tick.
func (l *Local) wakeISR() {
	select {
	case l.caughtUp <- struct{}{}:
	default:
	}
}

// isrSent recuerda la última petición de cambio de ISR de una partición.
type isrSent struct {
	partitionEpoch int32
	isr            []string
	at             time.Time
}

// watchISR revisa el ISR de las particiones que lidera este nodo cada
// LagTimeMax/2, como Kafka, y en cuanto una réplica fuera del ISR se pone al
// día, hasta que ctx se cancela. Mientras quede una petición sin resolver,
// revisa también cada isrRetry.
func (l *Local) watchISR(ctx context.Context) {
	tick := time.NewTicker(l.cfg.LagTimeMax / 2)
	defer tick.Stop()
	sent := map[key]isrSent{}
	var retry <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		case <-l.caughtUp:
		case <-retry:
		}
		l.checkISR(ctx, time.Now(), sent)
		retry = nil
		if len(sent) > 0 {
			retry = time.After(isrRetry)
		}
	}
}

// checkISR pide al controlador el ISR que decide cada líder de este nodo, si
// difiere del que tiene. Solo decide sobre una partición cuya réplica ya ha
// adoptado la imagen actual, para que la época de partición que envía
// corresponda al ISR del que parte.
func (l *Local) checkISR(ctx context.Context, now time.Time, sent map[key]isrSent) {
	img := l.ml.Current()
	for k, st := range *l.replicas.Load() {
		if st.part == nil {
			delete(sent, k)
			continue
		}
		t, ok := img.Topic(k.topic)
		if !ok || int(k.partition) >= len(t.Partitions) {
			continue
		}
		mp := t.Partitions[k.partition]
		if mp.Leader != l.cfg.Node || mp.LeaderEpoch != st.part.cfg.Epoch || !sameMembers(mp.ISR, st.part.ISR()) {
			continue // la réplica aún no ha adoptado esta imagen
		}
		isr, change := st.part.desiredISR(now, l.cfg.LagTimeMax)
		if !change {
			delete(sent, k)
			continue
		}
		if s, ok := sent[k]; ok && s.partitionEpoch == mp.PartitionEpoch && sameMembers(s.isr, isr) && now.Sub(s.at) < isrRetry {
			continue
		}
		if isr, change = st.part.requestISR(now, l.cfg.LagTimeMax); !change {
			delete(sent, k)
			continue
		}
		sent[k] = isrSent{partitionEpoch: mp.PartitionEpoch, isr: isr, at: now}
		rctx, cancel := context.WithTimeout(ctx, isrRequestTimeout)
		err := l.cfg.ISR.AlterISR(rctx, AlterISRRequest{Topic: k.topic, Partition: k.partition, Leader: l.cfg.Node,
			LeaderEpoch: mp.LeaderEpoch, PartitionEpoch: mp.PartitionEpoch, ISR: isr})
		cancel()
		if errors.Is(err, ErrISRRejected) {
			if err := st.part.rejectISR(); err != nil {
				l.logger.Error("no se pudo avanzar el high watermark", "topic", k.topic, "partition", k.partition, "err", err)
			}
		}
		if err != nil {
			l.logger.Warn("cambio de ISR rechazado", "event", "isr_change_rejected", "topic", k.topic,
				"partition", k.partition, "leader_epoch", mp.LeaderEpoch, "from", mp.ISR, "to", isr,
				"partition_epoch", mp.PartitionEpoch, "err", err)
			continue
		}
		l.logger.Info("cambio de ISR pedido", "event", "isr_change_requested", "topic", k.topic, "partition", k.partition,
			"from", mp.ISR, "to", isr, "leader_epoch", mp.LeaderEpoch, "partition_epoch", mp.PartitionEpoch)
	}
}
