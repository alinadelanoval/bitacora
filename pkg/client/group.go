package client

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
)

// OffsetReset decide dónde empieza a leer un consumidor en grupo una
// partición sin progreso confirmado, o cuyo offset ya no existe
// (auto.offset.reset).
type OffsetReset int

const (
	// ResetEarliest empieza por el principio del log.
	ResetEarliest OffsetReset = iota
	// ResetLatest empieza por el final: solo lo que se confirme después.
	ResetLatest
)

// GroupConsumerConfig configura un GroupConsumer. Los campos a cero toman el
// valor por defecto que dice cada uno.
type GroupConsumerConfig struct {
	ConsumerConfig
	// Group es el grupo; obligatorio.
	Group string
	// Topics son los temas a los que se suscribe; al menos uno.
	Topics []string
	// MemberID identifica al miembro en todos sus latidos (contrato,
	// «Grupos de consumidores»); por defecto, uno al azar.
	MemberID string
	// OffsetReset decide dónde empieza una partición sin progreso confirmado;
	// por defecto, ResetEarliest.
	OffsetReset OffsetReset
	// ManualCommit desactiva la confirmación automática: el progreso solo se
	// confirma con Commit o CommitOffsets, y al dejar una partición.
	ManualCommit bool
	// AutoCommitInterval es cada cuánto Poll confirma las posiciones, con la
	// confirmación automática; por defecto, 5 s.
	AutoCommitInterval time.Duration
	// RequestTimeout acota cada llamada al coordinador y cada ListOffsets; por
	// defecto, 5 s.
	RequestTimeout time.Duration
	// Observer, si no es nil, recibe cuándo el consumidor empieza y deja de
	// usar cada partición y cada confirmación, en el orden en que ocurren. Lo
	// usan las herramientas que registran un historial para el Checker.
	Observer GroupObserver
}

// GroupObserver recibe los cambios de un GroupConsumer. Sus métodos se llaman
// sin esperar: deben volver pronto y no llamar al consumidor.
type GroupObserver interface {
	// Acquired: el consumidor empieza a leer tp, desde offset.
	Acquired(tp TopicPartition, memberEpoch int32, offset int64)
	// Released: deja de leer tp, al dejarla en un reparto o al ser cercado.
	Released(tp TopicPartition, memberEpoch int32)
	// Committed: una confirmación terminó; err dice si se aceptó.
	Committed(offsets map[TopicPartition]int64, memberEpoch int32, err error, latency time.Duration)
}

func (c *GroupConsumerConfig) defaults() {
	if c.MemberID == "" {
		b := make([]byte, 8)
		rand.Read(b)
		c.MemberID = "m-" + hex.EncodeToString(b)
	}
	if c.AutoCommitInterval <= 0 {
		c.AutoCommitInterval = 5 * time.Second
	}
	if c.RequestTimeout <= 0 {
		c.RequestTimeout = 5 * time.Second
	}
}

// ErrFenced: el coordinador ya no reconoce la época del miembro
// (ILLEGAL_GENERATION o UNKNOWN_MEMBER). El consumidor ha dejado todas sus
// particiones y vuelve a entrar con época 0; el progreso no confirmado se
// leerá otra vez.
var ErrFenced = errors.New("el grupo ya no reconoce a este miembro")

// defaultHeartbeat es el intervalo de latido hasta la primera respuesta.
const defaultHeartbeat = 3 * time.Second

// pendingHeartbeat es el intervalo de latido mientras el miembro espera
// particiones que otro aún no ha dejado: así las toma en cuanto quedan libres,
// sin esperar un intervalo entero. Un latido que no cambia el grupo no escribe
// en los metadatos.
const pendingHeartbeat = 200 * time.Millisecond

// GroupConsumer es un consumidor que participa en un grupo (contrato, «Grupos
// de consumidores»). Una goroutine late con el intervalo que da el
// coordinador y guarda la asignación que recibe; Poll la aplica antes de
// leer, en la goroutine de quien consume:
//
//   - confirma el progreso de las particiones que debe dejar y deja de
//     leerlas; el latido siguiente ya no las incluye;
//   - empieza las nuevas en su offset confirmado o, si no hay, según
//     OffsetReset;
//   - con la confirmación automática, confirma cada AutoCommitInterval las
//     posiciones de lo que devolvió hasta el Poll anterior.
//
// Así, lo que se confirma es lo que la aplicación ya ha recibido antes de
// volver a llamar a Poll: si cae entre un Poll y el siguiente, lo no
// confirmado se lee otra vez (al menos una vez). Si el coordinador rechaza la
// época del miembro, deja todas sus particiones en el acto, sin confirmar, y
// vuelve a entrar con época 0 y el mismo MemberID.
//
// Una sola goroutine debe llamar a Poll; Commit puede llamarse desde otra.
type GroupConsumer struct {
	cfg  GroupConsumerConfig
	c    *Consumer
	meta *metadataCache

	pollMu sync.Mutex // Poll, Commit y Close no se cruzan al confirmar

	mu        sync.Mutex
	epoch     int32                   // época de miembro vigente; 0 para entrar
	interval  time.Duration           // intervalo de latido que dio el coordinador
	target    map[TopicPartition]bool // particiones que puede usar, según el último latido
	owned     map[TopicPartition]bool // las que tiene el consumidor
	committed map[TopicPartition]int64
	fenced    bool  // el último latido o commit lo cercó; Poll lo informa una vez
	fences    int   // veces que lo ha cercado: una reconciliación de antes no se aplica
	hbErr     error // último error de latido, para las pruebas
	beats     int   // latidos respondidos, para las pruebas

	lastCommit time.Time
	wake       chan struct{}
	stop       chan struct{}
	done       chan struct{}
	closeOnce  sync.Once
}

// NewGroupConsumer crea el consumidor y empieza a latir: entra en el grupo
// en segundo plano.
func NewGroupConsumer(cfg GroupConsumerConfig) (*GroupConsumer, error) {
	switch {
	case cfg.Group == "":
		return nil, errors.New("client: el consumidor en grupo necesita un grupo")
	case len(cfg.Topics) == 0:
		return nil, errors.New("client: el consumidor en grupo necesita al menos un tema")
	}
	cfg.defaults()
	c, err := NewConsumer(cfg.ConsumerConfig)
	if err != nil {
		return nil, err
	}
	g := &GroupConsumer{cfg: cfg, c: c, meta: c.meta, interval: defaultHeartbeat,
		target: map[TopicPartition]bool{}, owned: map[TopicPartition]bool{}, committed: map[TopicPartition]int64{},
		lastCommit: time.Now(), wake: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{})}
	go g.heartbeats()
	return g, nil
}

// MemberID es el identificador del miembro.
func (g *GroupConsumer) MemberID() string { return g.cfg.MemberID }

// Assignment devuelve las particiones que el consumidor lee ahora, en orden.
func (g *GroupConsumer) Assignment() []TopicPartition {
	g.mu.Lock()
	defer g.mu.Unlock()
	return sortedPartitions(g.owned)
}

// Position devuelve el offset del siguiente registro que Poll devolverá de
// una partición que lee, y false si no la lee.
func (g *GroupConsumer) Position(tp TopicPartition) (int64, bool) { return g.c.Position(tp) }

// Poll aplica la asignación del grupo, confirma si toca y devuelve los
// registros disponibles, como Consumer.Poll. Una partición cuyo offset ya no
// existe vuelve a empezar según OffsetReset. Si el grupo cercó al miembro
// desde el Poll anterior, el error incluye ErrFenced.
func (g *GroupConsumer) Poll(ctx context.Context) ([]ConsumerRecord, error) {
	g.pollMu.Lock()
	errs := []error{g.reconcile(ctx)}
	if !g.cfg.ManualCommit && time.Since(g.lastCommit) >= g.cfg.AutoCommitInterval {
		errs = append(errs, g.commitPositions(ctx, g.Assignment()))
		g.lastCommit = time.Now()
	}
	g.pollMu.Unlock()
	recs, err := g.c.Poll(ctx)
	return g.ownedOnly(recs), errors.Join(append(errs, g.resetOutOfRange(ctx, err))...)
}

// ownedOnly descarta los registros de particiones que el consumidor ya no
// tiene: una lectura en vuelo puede llegar después de que un cercado las
// suelte, y entregarla sería leer una partición de otro miembro.
func (g *GroupConsumer) ownedOnly(recs []ConsumerRecord) []ConsumerRecord {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := recs[:0]
	for _, r := range recs {
		if g.owned[TopicPartition{r.Topic, r.Partition}] {
			out = append(out, r)
		}
	}
	return out
}

// Commit confirma la posición actual de cada partición que lee: lo que Poll
// ya devolvió.
func (g *GroupConsumer) Commit(ctx context.Context) error {
	g.pollMu.Lock()
	defer g.pollMu.Unlock()
	return g.commitPositions(ctx, g.Assignment())
}

// CommitOffsets confirma, para cada partición, el siguiente offset que el
// grupo debe leer. Solo vale para particiones que el consumidor lee.
func (g *GroupConsumer) CommitOffsets(ctx context.Context, offsets map[TopicPartition]int64) error {
	g.pollMu.Lock()
	defer g.pollMu.Unlock()
	return g.commit(ctx, offsets)
}

// Close confirma las posiciones (con la confirmación automática), sale del
// grupo y cierra las conexiones. Si no puede confirmar, sale igualmente y
// devuelve el error.
func (g *GroupConsumer) Close() error {
	var err error
	g.closeOnce.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), g.cfg.RequestTimeout)
		defer cancel()
		g.pollMu.Lock()
		if !g.cfg.ManualCommit {
			err = g.commitPositions(ctx, g.Assignment())
		}
		g.pollMu.Unlock()
		close(g.stop)
		<-g.done
		g.mu.Lock()
		epoch := g.epoch
		if g.cfg.Observer != nil {
			for _, tp := range sortedPartitions(g.owned) {
				g.cfg.Observer.Released(tp, epoch)
			}
		}
		g.owned = map[TopicPartition]bool{}
		g.mu.Unlock()
		if epoch > 0 {
			_, lerr := g.heartbeat(ctx, -1, heartbeatRequest{})
			err = errors.Join(err, lerr)
		}
		err = errors.Join(err, g.c.Close())
	})
	return err
}

// Abort detiene el consumidor como si su proceso muriera: deja de latir y
// cierra las conexiones sin confirmar ni salir del grupo. El coordinador lo
// saca al vencer su sesión y reparte sus particiones, que otro miembro retoma
// desde lo último confirmado. Sirve para pruebas y experimentos; después de
// Abort, Close no hace nada.
func (g *GroupConsumer) Abort() {
	g.closeOnce.Do(func() {
		close(g.stop)
		<-g.done
		g.mu.Lock()
		if g.cfg.Observer != nil {
			for _, tp := range sortedPartitions(g.owned) {
				g.cfg.Observer.Released(tp, g.epoch)
			}
		}
		g.owned = map[TopicPartition]bool{}
		g.mu.Unlock()
		g.c.Close()
	})
}

// heartbeats late hasta Close: al empezar, con época 0 para entrar; después,
// cada intervalo o en cuanto Poll cambia las particiones que tiene.
func (g *GroupConsumer) heartbeats() {
	defer close(g.done)
	backoff := g.cfg.RetryBackoff
	for {
		g.mu.Lock()
		epoch, owned := g.epoch, sortedPartitions(g.owned)
		g.mu.Unlock()
		var topics []string
		if epoch == 0 { // al entrar; nunca tiene particiones: fenceLocked las dejó
			topics = g.cfg.Topics
		}
		ctx, cancel := context.WithTimeout(context.Background(), g.cfg.RequestTimeout)
		resp, err := g.heartbeat(ctx, epoch, topicPartitions(owned, topics))
		cancel()
		wait := g.handleBeat(resp, err)
		if err != nil {
			wait = min(backoff, wait)
			backoff = min(2*backoff, time.Second)
		} else {
			backoff = g.cfg.RetryBackoff
		}
		select {
		case <-time.After(wait):
		case <-g.wake:
		case <-g.stop:
			return
		}
	}
}

// heartbeatRequest es lo que envía un latido.
type heartbeatRequest struct {
	owned  []*pb.TopicPartition
	topics []string
}

func topicPartitions(owned []TopicPartition, topics []string) heartbeatRequest {
	out := heartbeatRequest{topics: topics}
	for _, tp := range owned {
		out.owned = append(out.owned, &pb.TopicPartition{Topic: tp.Topic, Partition: tp.Partition})
	}
	return out
}

// heartbeat envía un latido al primer nodo que responda; cualquiera lo lleva
// al coordinador.
func (g *GroupConsumer) heartbeat(ctx context.Context, epoch int32, req heartbeatRequest) (*pb.HeartbeatResponse, error) {
	var resp *pb.HeartbeatResponse
	err := g.callAny(ctx, func(ctx context.Context, conn pb.GroupsClient) (err error) {
		resp, err = conn.Heartbeat(ctx, &pb.HeartbeatRequest{GroupId: g.cfg.Group, MemberId: g.cfg.MemberID,
			MemberEpoch: epoch, Topics: req.topics, OwnedPartitions: req.owned})
		return err
	})
	if err != nil {
		return nil, err
	}
	return resp, check("Heartbeat", resp.GetError())
}

// handleBeat guarda lo que dice un latido y devuelve cuánto esperar al
// siguiente.
func (g *GroupConsumer) handleBeat(resp *pb.HeartbeatResponse, err error) time.Duration {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.hbErr = err
	switch code := Code(err); {
	case err == nil:
	case code == pb.ErrorCode_ERROR_CODE_ILLEGAL_GENERATION, code == pb.ErrorCode_ERROR_CODE_UNKNOWN_MEMBER:
		g.fenceLocked()
		return 0
	default: // un fallo del canal o del coordinador: se repite pronto
		return g.interval
	}
	g.beats++
	g.epoch = resp.GetMemberEpoch()
	if ms := resp.GetHeartbeatIntervalMs(); ms > 0 {
		g.interval = time.Duration(ms) * time.Millisecond
	}
	g.target = map[TopicPartition]bool{}
	for _, p := range resp.GetAssignment().GetPartitions() {
		g.target[TopicPartition{p.GetTopic(), p.GetPartition()}] = true
	}
	if len(resp.GetPending().GetPartitions()) > 0 {
		return min(g.interval, pendingHeartbeat)
	}
	return g.interval
}

// fenceLocked deja todas las particiones sin confirmar y prepara la entrada
// con época 0. Se llama con g.mu tomado.
func (g *GroupConsumer) fenceLocked() {
	if g.cfg.Observer != nil {
		for _, tp := range sortedPartitions(g.owned) {
			g.cfg.Observer.Released(tp, g.epoch)
		}
	}
	g.c.Assign()
	g.owned, g.target = map[TopicPartition]bool{}, map[TopicPartition]bool{}
	g.epoch, g.fenced = 0, true
	g.fences++
}

// reconcile lleva el consumidor a la última asignación: confirma y deja lo
// que ya no le toca, y empieza lo nuevo en su posición.
func (g *GroupConsumer) reconcile(ctx context.Context) error {
	g.mu.Lock()
	target, owned, fenced, fences := maps.Clone(g.target), maps.Clone(g.owned), g.fenced, g.fences
	g.fenced = false
	g.mu.Unlock()
	var errs []error
	if fenced {
		errs = append(errs, ErrFenced)
	}
	var revoked, added []TopicPartition
	for tp := range owned {
		if !target[tp] {
			revoked = append(revoked, tp)
		}
	}
	for tp := range target {
		if !owned[tp] {
			added = append(added, tp)
		}
	}
	if len(revoked) == 0 && len(added) == 0 {
		return errors.Join(errs...)
	}
	if len(revoked) > 0 {
		// El contrato pide confirmar antes de dejar; si no se puede, se deja
		// igual: lo no confirmado se leerá otra vez.
		errs = append(errs, g.commitPositions(ctx, revoked))
	}
	starts, err := g.startPositions(ctx, added)
	errs = append(errs, err)

	g.mu.Lock()
	defer g.mu.Unlock()
	if g.fences != fences {
		// Lo cercaron mientras tanto: ya lo dejó todo, y esta asignación es
		// de antes.
		return errors.Join(errs...)
	}
	next := map[TopicPartition]bool{}
	for tp := range owned {
		if target[tp] {
			next[tp] = true
		}
	}
	for tp := range starts {
		next[tp] = true
	}
	if obs := g.cfg.Observer; obs != nil {
		for _, tp := range revoked {
			obs.Released(tp, g.epoch)
		}
	}
	g.owned = next
	g.c.Assign(sortedPartitions(next)...)
	for _, tp := range sortedPartitions(starts) {
		g.c.Seek(tp, starts[tp])
		if g.cfg.Observer != nil {
			g.cfg.Observer.Acquired(tp, g.epoch, starts[tp])
		}
	}
	select {
	case g.wake <- struct{}{}: // el coordinador debe saber cuanto antes lo que tiene
	default:
	}
	return errors.Join(errs...)
}

// startPositions da la posición inicial de cada partición nueva: su offset
// confirmado o, sin él, el de OffsetReset. Una partición cuya posición no se
// puede saber todavía no se devuelve: se intenta en el Poll siguiente.
func (g *GroupConsumer) startPositions(ctx context.Context, tps []TopicPartition) (map[TopicPartition]int64, error) {
	out := map[TopicPartition]int64{}
	if len(tps) == 0 {
		return out, nil
	}
	rctx, cancel := context.WithTimeout(ctx, g.cfg.RequestTimeout)
	defer cancel()
	var resp *pb.FetchCommittedOffsetsResponse
	err := g.callAny(rctx, func(ctx context.Context, conn pb.GroupsClient) (err error) {
		req := &pb.FetchCommittedOffsetsRequest{GroupId: g.cfg.Group}
		for _, tp := range tps {
			req.TopicPartitions = append(req.TopicPartitions, &pb.TopicPartition{Topic: tp.Topic, Partition: tp.Partition})
		}
		resp, err = conn.FetchCommittedOffsets(ctx, req)
		return err
	})
	if err == nil {
		err = check("FetchCommittedOffsets", resp.GetError())
	}
	if err != nil {
		return out, err
	}
	for _, o := range resp.GetOffsets() {
		tp := TopicPartition{o.GetTopicPartition().GetTopic(), o.GetTopicPartition().GetPartition()}
		out[tp] = o.GetNextOffset()
	}
	g.mu.Lock()
	for tp, off := range out {
		g.committed[tp] = off
	}
	g.mu.Unlock()
	var errs []error
	for _, tp := range tps {
		if _, ok := out[tp]; ok {
			continue
		}
		off, err := g.resetOffset(rctx, tp)
		if err != nil {
			errs = append(errs, &PartitionError{tp, err})
			continue
		}
		out[tp] = off
	}
	return out, errors.Join(errs...)
}

// resetOffset pregunta a la líder de tp el offset de OffsetReset.
func (g *GroupConsumer) resetOffset(ctx context.Context, tp TopicPartition) (int64, error) {
	position := pb.OffsetPosition_OFFSET_POSITION_EARLIEST
	if g.cfg.OffsetReset == ResetLatest {
		position = pb.OffsetPosition_OFFSET_POSITION_LATEST
	}
	addr, _, err := g.meta.leader(ctx, tp.Topic, tp.Partition)
	if err != nil {
		return 0, err
	}
	conn, err := g.meta.conns.get(addr)
	if err != nil {
		return 0, err
	}
	resp, err := pb.NewLogClient(conn).ListOffsets(ctx, &pb.ListOffsetsRequest{
		TopicPartition: &pb.TopicPartition{Topic: tp.Topic, Partition: tp.Partition}, Position: position})
	if err != nil {
		return 0, err
	}
	if err := check("ListOffsets", resp.GetError()); err != nil {
		g.meta.invalidate(tp.Topic)
		return 0, err
	}
	return resp.GetOffset(), nil
}

// resetOutOfRange vuelve a empezar, según OffsetReset, las particiones que
// Poll detuvo por OFFSET_OUT_OF_RANGE, y devuelve el resto de errores.
func (g *GroupConsumer) resetOutOfRange(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	var rest []error
	for _, e := range flatten(err) {
		var pe *PartitionError
		if errors.As(e, &pe) && Code(pe.Err) == pb.ErrorCode_ERROR_CODE_OFFSET_OUT_OF_RANGE {
			rctx, cancel := context.WithTimeout(ctx, g.cfg.RequestTimeout)
			off, rerr := g.resetOffset(rctx, pe.TopicPartition)
			cancel()
			if rerr == nil && g.c.Seek(pe.TopicPartition, off) == nil {
				continue
			}
		}
		rest = append(rest, e)
	}
	return errors.Join(rest...)
}

func flatten(err error) []error {
	if j, ok := err.(interface{ Unwrap() []error }); ok {
		return j.Unwrap()
	}
	return []error{err}
}

// commitPositions confirma la posición de cada partición de tps que haya
// avanzado desde la última confirmación.
func (g *GroupConsumer) commitPositions(ctx context.Context, tps []TopicPartition) error {
	offsets := map[TopicPartition]int64{}
	g.mu.Lock()
	for _, tp := range tps {
		if pos, ok := g.c.Position(tp); ok {
			if last, done := g.committed[tp]; !done || pos > last {
				offsets[tp] = pos
			}
		}
	}
	g.mu.Unlock()
	return g.commit(ctx, offsets)
}

// commit confirma offsets con la época vigente. Si el coordinador ya no la
// reconoce, el miembro deja todo y vuelve a entrar.
func (g *GroupConsumer) commit(ctx context.Context, offsets map[TopicPartition]int64) error {
	if len(offsets) == 0 {
		return nil
	}
	g.mu.Lock()
	epoch := g.epoch
	g.mu.Unlock()
	if epoch <= 0 {
		return fmt.Errorf("CommitOffsets: %w", ErrFenced)
	}
	req := &pb.CommitOffsetsRequest{GroupId: g.cfg.Group, MemberId: g.cfg.MemberID, MemberEpoch: epoch}
	for _, tp := range sortedPartitions(offsets) {
		req.Offsets = append(req.Offsets, &pb.OffsetCommit{
			TopicPartition: &pb.TopicPartition{Topic: tp.Topic, Partition: tp.Partition}, NextOffset: offsets[tp]})
	}
	rctx, cancel := context.WithTimeout(ctx, g.cfg.RequestTimeout)
	defer cancel()
	var resp *pb.CommitOffsetsResponse
	start := time.Now()
	err := g.callAny(rctx, func(ctx context.Context, conn pb.GroupsClient) (err error) {
		resp, err = conn.CommitOffsets(ctx, req)
		return err
	})
	if err == nil {
		err = check("CommitOffsets", resp.GetError())
	}
	if g.cfg.Observer != nil {
		g.cfg.Observer.Committed(offsets, epoch, err, time.Since(start))
	}
	switch code := Code(err); {
	case err == nil:
		g.mu.Lock()
		for tp, off := range offsets {
			g.committed[tp] = max(g.committed[tp], off)
		}
		g.mu.Unlock()
		return nil
	case code == pb.ErrorCode_ERROR_CODE_ILLEGAL_GENERATION, code == pb.ErrorCode_ERROR_CODE_UNKNOWN_MEMBER:
		g.mu.Lock()
		g.fenceLocked()
		g.mu.Unlock()
		select {
		case g.wake <- struct{}{}:
		default:
		}
		return fmt.Errorf("%w: %w", ErrFenced, err)
	}
	return err
}

// callAny hace una llamada al servicio Groups en el primer nodo que responda:
// el último que respondió, los nodos conocidos y, después, las semillas. Un
// nodo que responde con un código, del contrato o no, termina la búsqueda.
// Mientras quedan otros, cada nodo tiene como mucho la mitad del plazo que
// queda (nodeContext): uno que retiene la llamada no deja al miembro sin
// latir.
func (g *GroupConsumer) callAny(ctx context.Context, call func(context.Context, pb.GroupsClient) error) error {
	var lastErr error
	targets := g.meta.anyTargets()
	for i, addr := range targets {
		conn, err := g.meta.conns.get(addr)
		if err != nil {
			lastErr = err
			continue
		}
		nctx, cancel := nodeContext(ctx, i == len(targets)-1)
		err = call(nctx, pb.NewGroupsClient(conn))
		cancel()
		if err != nil {
			lastErr = err
			if ctx.Err() != nil {
				break
			}
			continue
		}
		g.meta.answeredBy(addr)
		return nil
	}
	if lastErr == nil {
		lastErr = errors.New("sin semillas")
	}
	return lastErr
}

func sortedPartitions[V any](m map[TopicPartition]V) []TopicPartition {
	out := slices.Collect(maps.Keys(m))
	slices.SortFunc(out, func(a, b TopicPartition) int {
		if a.Topic != b.Topic {
			if a.Topic < b.Topic {
				return -1
			}
			return 1
		}
		return int(a.Partition - b.Partition)
	})
	return out
}
