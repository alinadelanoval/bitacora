package replica

// Este archivo añade a Partition lo que la réplica líder hace por sus
// seguidoras: servirles el log para que lo copien y anotar hasta dónde ha
// copiado cada una.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/alinadelanoval/bitacora/internal/storage"
)

// ErrFencedLeaderEpoch: la petición trae una época de líder anterior a la
// vigente; quien la envía tiene metadatos atrasados. Se traduce a
// ERROR_CODE_FENCED_LEADER_EPOCH.
var ErrFencedLeaderEpoch = errors.New("época de líder anterior a la vigente")

// ErrNotReplica: quien pide copiar no es una réplica de la partición. Se
// traduce a ERROR_CODE_INVALID_REQUEST.
var ErrNotReplica = errors.New("el nodo no es réplica de la partición")

// notifyingLog es un storage.Log que avisa cada vez que se escribe un lote de
// productor: las peticiones de copia que esperan datos nuevos despiertan en
// cuanto llega uno.
type notifyingLog struct {
	storage.Log
	mu       sync.Mutex
	appended chan struct{} // se cierra en la próxima escritura
}

func newNotifyingLog(l storage.Log) *notifyingLog {
	return &notifyingLog{Log: l, appended: make(chan struct{})}
}

// AppendAsLeader escribe el lote y, si se escribió, avisa.
func (n *notifyingLog) AppendAsLeader(ctx context.Context, batch []byte, leaderEpoch int32) (int64, error) {
	base, err := n.Log.AppendAsLeader(ctx, batch, leaderEpoch)
	if err == nil {
		n.mu.Lock()
		close(n.appended)
		n.appended = make(chan struct{})
		n.mu.Unlock()
	}
	return base, err
}

// appendedSignal devuelve un canal que se cierra con la próxima escritura.
func (n *notifyingLog) appendedSignal() <-chan struct{} {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.appended
}

// followerState es lo que la líder sabe de la copia de una seguidora.
type followerState struct {
	leo          int64     // fetch_offset de su última petición: su LEO
	lastCaughtUp time.Time // última vez que se sabe que tenía todo lo de la líder
	lastFetch    time.Time // cuándo llegó su última petición
	lastFetchLEO int64     // LEO de la líder en ese momento
	admitted     time.Time // cuándo volvió al ISR en esta época; su retraso cuenta desde ahí
}

// FollowerState es lo que la líder sabe de una seguidora: su LEO (el offset
// desde el que pidió por última vez) y la última vez que se sabe que había
// copiado todo lo que la líder tenía.
type FollowerState struct {
	LEO          int64
	LastCaughtUp time.Time
}

// FetchRequest es una petición de copia de una seguidora.
type FetchRequest struct {
	Follower    string        // identificador del nodo que copia
	LeaderEpoch int32         // época de líder que conoce la seguidora
	Offset      int64         // desde dónde copia: su LEO
	MaxBytes    int           // tamaño máximo de la respuesta
	MaxWait     time.Duration // cuánto esperar si no hay nada nuevo
}

// ReplicaFetch atiende la petición de copia de una seguidora: anota el LEO de la seguidora,
// recalcula con él el high watermark y, si ya lo tiene todo, espera hasta
// MaxWait a que la líder escriba algo más.
// Devuelve lotes completos tal como están en el log, desde el que contiene
// Offset y hasta el LEO, sin pasar de MaxBytes salvo por un primer lote
// mayor.
//
// Una época menor que la vigente devuelve ErrFencedLeaderEpoch; una mayor,
// ErrNotLeader, porque este nodo aún no sabe que ha dejado de ser la líder.
// Un Offset mayor que el LEO de la líder devuelve
// storage.ErrOffsetOutOfRange, y un nodo que no es réplica, ErrNotReplica.
// Ningún rechazo anota nada de la seguidora.
func (p *Partition) ReplicaFetch(ctx context.Context, req FetchRequest) (storage.FetchResult, error) {
	switch {
	case req.LeaderEpoch < p.cfg.Epoch:
		return storage.FetchResult{}, fmt.Errorf("%w: %d < %d", ErrFencedLeaderEpoch, req.LeaderEpoch, p.cfg.Epoch)
	case req.LeaderEpoch > p.cfg.Epoch:
		return storage.FetchResult{}, fmt.Errorf("%w: la petición trae la época %d y esta réplica lidera la %d", ErrNotLeader, req.LeaderEpoch, p.cfg.Epoch)
	case req.Follower == p.cfg.Node || !slices.Contains(p.cfg.Replicas, req.Follower):
		return storage.FetchResult{}, fmt.Errorf("%w: %q", ErrNotReplica, req.Follower)
	}
	// El canal se pide antes de leer el LEO: una escritura entre las dos
	// cosas lo cierra y la espera termina en el acto. Sin un log que avise
	// (Partition creada fuera de Local), se espera el plazo entero.
	var appended <-chan struct{}
	if nl, ok := p.log.(*notifyingLog); ok {
		appended = nl.appendedSignal()
	}
	leo := p.log.LogEndOffset()
	if req.Offset > leo {
		// La seguidora tiene registros que esta líder no tiene: su LEO no dice
		// nada de lo que ha copiado de ella y no puede contar para confirmar.
		return storage.FetchResult{}, fmt.Errorf("%w: %s pide desde %d y el log acaba en %d",
			storage.ErrOffsetOutOfRange, req.Follower, req.Offset, leo)
	}
	p.recordFetch(req.Follower, req.Offset, leo)
	if err := p.advance(); err != nil {
		return storage.FetchResult{}, err
	}

	if req.Offset == leo && req.MaxWait > 0 {
		t := time.NewTimer(req.MaxWait)
		defer t.Stop()
		select {
		case <-appended:
		case <-t.C:
		case <-ctx.Done():
			return storage.FetchResult{}, ctx.Err()
		}
	}
	return p.log.Read(ctx, req.Offset, req.MaxBytes, storage.ReadUncommitted)
}

// recordFetch anota una petición de la seguidora. Se la considera al día
// hasta ahora si pide desde el LEO actual de la líder; y hasta su petición
// anterior si pide desde el LEO que la líder tenía entonces. Lo segundo evita
// que una seguidora que copia sin pausa parezca rezagada solo porque la líder
// recibe escrituras pequeñas continuamente.
func (p *Partition) recordFetch(follower string, offset, leo int64) {
	now := p.clock()
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.followers == nil {
		p.followers = map[string]followerState{}
	}
	st := p.followers[follower]
	switch {
	case offset >= leo:
		st.lastCaughtUp = later(st.lastCaughtUp, now)
	case offset >= st.lastFetchLEO:
		st.lastCaughtUp = later(st.lastCaughtUp, st.lastFetch)
	}
	st.leo = offset
	st.lastFetchLEO = max(leo, st.lastFetchLEO)
	st.lastFetch = now
	p.followers[follower] = st
	if p.cfg.CaughtUp != nil && !slices.Contains(p.isr, follower) && offset >= max(p.log.HighWatermark(), p.epochStart) {
		p.cfg.CaughtUp()
	}
}

// Follower devuelve lo que la líder sabe de la seguidora, y false si todavía
// no ha pedido nada a esta réplica. Cada época de líder es una Partition
// nueva, así que empieza sin saber nada de las seguidoras.
func (p *Partition) Follower(id string) (FollowerState, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	st, ok := p.followers[id]
	return FollowerState{LEO: st.leo, LastCaughtUp: st.lastCaughtUp}, ok
}

func later(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}
