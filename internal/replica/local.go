package replica

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/alinadelanoval/bitacora/internal/metadata"
	"github.com/alinadelanoval/bitacora/internal/storage"
)

// Role es el rol de una réplica local en su partición.
type Role int

// Roles de una réplica.
const (
	Follower Role = iota + 1
	Leader
)

// String devuelve el nombre del rol tal como aparece en el registro.
func (r Role) String() string {
	switch r {
	case Leader:
		return "líder"
	case Follower:
		return "follower"
	}
	return "rol(" + strconv.Itoa(int(r)) + ")"
}

// key identifica una partición.
type key struct {
	topic     string
	partition int32
}

// replicaState es lo que este nodo sabe de una de sus réplicas: su log, su
// rol y el epoch de líder con el que lo adoptó. No cambia nunca: un cambio de
// rol o de epoch publica un replicaState nuevo sobre el mismo log.
type replicaState struct {
	log    *notifyingLog // el mismo en todas las épocas; avisa al escribir
	role   Role
	leader string     // líder de la partición según la imagen
	epoch  int32      // epoch de líder de la imagen que dio este rol
	part   *Partition // solo si es líder
	fetch  *fetcher   // solo si es seguidora y hay con quién copiar
}

// LocalConfig configura Local.
type LocalConfig struct {
	// Node es el identificador de este nodo en la imagen.
	Node string
	// Dir es la carpeta bajo la que se guarda el log de cada réplica, en
	// Dir/<tema>-<partición>.
	Dir string
	// Storage es la configuración de cada log; Dir se sustituye por la carpeta
	// de la réplica.
	Storage storage.Options
	// Logger recibe una línea INFO por cada réplica abierta y cada cambio de
	// rol. Si es nil, slog.Default.
	Logger *slog.Logger
	// Peers da la conexión con la líder de cada partición seguidora. Si es
	// nil, las seguidoras no copian (solo en pruebas).
	Peers *Peers
	// MinInsyncReplicas es cuántas réplicas debe tener el ISR de una partición
	// para aceptar escrituras que esperan a todas. Un valor menor que 1
	// equivale a 1.
	MinInsyncReplicas int
	// ISR lleva al controlador los cambios de ISR que deciden las líderes de
	// este nodo. Si es nil, las líderes no cambian el ISR por su cuenta.
	ISR ISRAlterer
	// LagTimeMax es replica.lag.time.max.ms; si no es positivo,
	// DefaultLagTimeMax.
	LagTimeMax time.Duration
}

// Local es el Manager de un nodo: abre las réplicas que la imagen de
// metadatos le asigna y les da el rol y el epoch de líder que la imagen dice.
//
// La imagen es el estado deseado y las réplicas abiertas el estado real; Run
// los compara cada vez que hay una imagen nueva y lleva el real al deseado.
// Solo Run cambia las réplicas, así que no necesita candados para ello; Get,
// que llama cualquier petición, lee una tabla inmutable publicada con un
// atomic.Pointer, sin esperar a Run.
type Local struct {
	cfg    LocalConfig
	ml     metadata.MetadataLog
	logger *slog.Logger

	replicas atomic.Pointer[map[key]*replicaState] // tabla publicada; nunca se modifica
	applied  atomic.Uint64                         // índice de la última imagen procesada
	done     chan struct{}                         // se cierra cuando Run termina
	runCtx   context.Context                       // de Run: lo heredan las copias
	caughtUp chan struct{}                         // aviso de una réplica que puede volver al ISR
}

// NewLocal crea el gestor de réplicas de cfg.Node sobre las imágenes de ml.
// No abre nada hasta que se llama a Run.
func NewLocal(cfg LocalConfig, ml metadata.MetadataLog) *Local {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	if cfg.LagTimeMax <= 0 {
		cfg.LagTimeMax = DefaultLagTimeMax
	}
	l := &Local{cfg: cfg, ml: ml, logger: logger.With("node", cfg.Node), done: make(chan struct{}),
		caughtUp: make(chan struct{}, 1)}
	empty := map[key]*replicaState{}
	l.replicas.Store(&empty)
	return l
}

// Get devuelve la réplica líder local de la partición. Devuelve
// ErrUnknownTopicOrPartition si este nodo no tiene réplica de ella (o todavía
// no la ha abierto) y ErrNotLeader si la tiene pero es follower.
func (l *Local) Get(topic string, partition int32) (*Partition, error) {
	st, ok := (*l.replicas.Load())[key{topic, partition}]
	switch {
	case !ok:
		return nil, fmt.Errorf("%w: %s-%d", ErrUnknownTopicOrPartition, topic, partition)
	case st.role != Leader:
		return nil, fmt.Errorf("%w: %s-%d, líder %s", ErrNotLeader, topic, partition, st.leader)
	}
	return st.part, nil
}

// Role devuelve el rol y el epoch de líder de la réplica local de la
// partición, y false si este nodo no la tiene abierta.
func (l *Local) Role(topic string, partition int32) (Role, int32, bool) {
	st, ok := (*l.replicas.Load())[key{topic, partition}]
	if !ok {
		return 0, 0, false
	}
	return st.role, st.epoch, true
}

// Applied devuelve el índice de la última imagen que Run ha llevado a las
// réplicas.
func (l *Local) Applied() uint64 { return l.applied.Load() }

// Run lleva las réplicas a la imagen actual y, después, a cada imagen nueva,
// hasta que ctx se cancela; entonces cierra todos los logs y devuelve los
// errores de cierre. Se llama una sola vez.
//
// Las imágenes no se procesan una a una: si llegan varias mientras abre un
// log, Run procesa solo la última, que contiene todo lo de las anteriores.
// Por eso compara rol y epoch, no solo el rol: entre dos imágenes procesadas
// la partición pudo cambiar de líder y volver.
func (l *Local) Run(ctx context.Context) error {
	defer close(l.done)
	l.runCtx = ctx
	if l.cfg.ISR != nil {
		isrDone := make(chan struct{})
		defer func() { <-isrDone }()
		go func() {
			defer close(isrDone)
			l.watchISR(ctx)
		}()
	}
	watch := l.ml.Watch(ctx) // antes de leer la imagen: un cambio posterior deja aviso
	l.reconcile(ctx, l.ml.Current())
	for range watch { // se cierra al cancelar ctx
		l.reconcile(ctx, l.ml.Current())
	}
	return l.closeAll()
}

// Done devuelve un canal que se cierra cuando Run ha terminado y cerrado los
// logs.
func (l *Local) Done() <-chan struct{} { return l.done }

// reconcile compara la tabla publicada con img, abre las réplicas que faltan,
// cambia las que tienen otro rol o un epoch más nuevo, y publica la tabla
// resultante. Un log que no se puede abrir se registra y se reintenta con la
// siguiente imagen.
func (l *Local) reconcile(ctx context.Context, img *metadata.Image) {
	cur := *l.replicas.Load()
	var next map[key]*replicaState // copia perezosa: solo si algo cambia
	set := func(k key, st *replicaState) {
		if next == nil {
			next = make(map[key]*replicaState, len(cur)+1)
			maps.Copy(next, cur)
		}
		next[k] = st
	}

	complete := true
topics:
	for _, t := range img.Topics() {
		for i, p := range t.Partitions {
			if ctx.Err() != nil {
				// Se está deteniendo: se publica lo ya abierto para que Run
				// lo cierre, sin dar la imagen por procesada.
				complete = false
				break topics
			}
			if !slices.Contains(p.Replicas, l.cfg.Node) {
				continue
			}
			k := key{t.Name, int32(i)}
			want := Follower
			if p.Leader == l.cfg.Node {
				want = Leader
			}
			old, ok := cur[k]
			switch {
			case !ok:
				log, err := l.open(k)
				if err != nil {
					l.logger.Error("no se pudo abrir la réplica", "topic", k.topic, "partition", k.partition, "err", err)
					continue
				}
				st := l.newState(log, want, p)
				st.fetch = l.newFetcher(k, st)
				set(k, st)
				l.logger.Info("réplica abierta", "event", "replica_opened", "topic", k.topic, "partition", k.partition,
					"role", want.String(), "leader", p.Leader, "leader_epoch", p.LeaderEpoch, "index", img.Index())
			case p.LeaderEpoch < old.epoch:
				// Una imagen nunca retrocede; si llegara una más vieja, se
				// ignora en lugar de devolver la réplica a un epoch pasado.
				continue
			case want != old.role || p.LeaderEpoch != old.epoch:
				// La copia o la época de líder anteriores terminan antes de que
				// nadie más escriba en el log: cada partición tiene un único
				// escritor.
				old.fetch.stop()
				old.part.retire()
				st := l.newState(old.log, want, p)
				st.fetch = l.newFetcher(k, st)
				set(k, st)
				l.logger.Info("cambio de rol", "event", "role_changed", "topic", k.topic, "partition", k.partition,
					"from", old.role.String(), "role", want.String(), "leader", p.Leader,
					"from_epoch", old.epoch, "leader_epoch", p.LeaderEpoch, "index", img.Index())
			case old.part != nil:
				// Misma época: solo puede haber cambiado el ISR.
				prev := old.part.isrSnapshot()
				if err := old.part.setISR(p.ISR); err != nil {
					l.logger.Error("no se pudo adoptar el ISR", "topic", k.topic, "partition", k.partition, "err", err)
				} else if !slices.Equal(prev, p.ISR) {
					l.logger.Info("ISR adoptado", "event", "isr_adopted", "topic", k.topic, "partition", k.partition,
						"leader_epoch", p.LeaderEpoch, "from", prev, "isr", p.ISR, "index", img.Index())
				}
			}
		}
	}
	if next != nil {
		l.replicas.Store(&next)
		// Las copias nuevas empiezan cuando la tabla ya dice que la réplica es
		// seguidora: desde ese momento ninguna escritura nueva de productores
		// llega a su log a través de Get.
		for k, st := range next {
			if st.fetch != nil && st != cur[k] {
				st.fetch.start(l.runCtx)
			}
		}
	}
	if complete {
		l.applied.Store(img.Index())
	}
}

// newState crea el estado de una réplica con su rol. Una réplica líder
// escribe con la época de la imagen; una follower no escribe lotes de productores.
func (l *Local) newState(log *notifyingLog, role Role, p metadata.Partition) *replicaState {
	st := &replicaState{log: log, role: role, leader: p.Leader, epoch: p.LeaderEpoch}
	if role == Leader {
		st.part = NewReplicatedLeader(log, LeaderConfig{Node: l.cfg.Node, Epoch: p.LeaderEpoch,
			Replicas: p.Replicas, ISR: p.ISR, MinISR: l.cfg.MinInsyncReplicas, CaughtUp: l.wakeISR})
	}
	return st
}

// newFetcher prepara, sin arrancarla, la copia de una réplica seguidora desde
// su líder. Devuelve nil si la réplica es líder, si no hay de quién copiar o si
// no se conoce la dirección interna de la líder.
func (l *Local) newFetcher(k key, st *replicaState) *fetcher {
	if st.role != Follower || l.cfg.Peers == nil || st.leader == "" {
		return nil // con la partición sin líder no hay de quién copiar
	}
	client, err := l.cfg.Peers.Client(st.leader)
	if err != nil {
		l.logger.Error("la réplica no copia", "topic", k.topic, "partition", k.partition,
			"leader", st.leader, "leader_epoch", st.epoch, "err", err)
		return nil
	}
	return &fetcher{k: k, node: l.cfg.Node, leader: st.leader, epoch: st.epoch,
		log: st.log, client: client, logger: l.logger}
}

// open abre el log de la réplica k en su carpeta, envuelto para que las
// copias que esperan despierten cada vez que un productor escribe.
func (l *Local) open(k key) (*notifyingLog, error) {
	opts := l.cfg.Storage
	opts.Dir = filepath.Join(l.cfg.Dir, k.topic+"-"+strconv.Itoa(int(k.partition)))
	log, err := storage.Open(opts)
	if err != nil {
		return nil, err
	}
	return newNotifyingLog(log), nil
}

// closeAll cierra los logs de todas las réplicas y deja la tabla vacía.
func (l *Local) closeAll() error {
	cur := *l.replicas.Load()
	empty := map[key]*replicaState{}
	l.replicas.Store(&empty)
	for _, st := range cur {
		st.fetch.stop() // antes de cerrar el log en el que escribe
		st.part.retire()
	}
	var errs []error
	for k, st := range cur {
		if err := st.log.Close(); err != nil {
			errs = append(errs, fmt.Errorf("cerrar %s-%d: %w", k.topic, k.partition, err))
		}
	}
	return errors.Join(errs...)
}

// ReplicaStatus es el estado de una réplica local en un instante.
type ReplicaStatus struct {
	Topic       string
	Partition   int32
	Role        Role
	Leader      string // líder de la partición según la imagen
	LeaderEpoch int32  // época de líder de la imagen que dio el rol
	// Las posiciones y la última época de líder que hay en el log local.
	LogStartOffset, LogEndOffset, HighWatermark int64
	LatestEpoch                                 int32
	// ISR es, en la líder, el conjunto con el que confirma; vacío en una
	// seguidora, que no lo decide.
	ISR   []string
	Stats storage.Stats
}

// Status devuelve el estado de las réplicas locales, ordenadas por tema y
// partición. Con topics, solo las de esos temas.
func (l *Local) Status(topics ...string) []ReplicaStatus {
	var out []ReplicaStatus
	for k, st := range *l.replicas.Load() {
		if len(topics) > 0 && !slices.Contains(topics, k.topic) {
			continue
		}
		s := ReplicaStatus{Topic: k.topic, Partition: k.partition, Role: st.role, Leader: st.leader,
			LeaderEpoch: st.epoch, LogStartOffset: st.log.LogStartOffset(), LogEndOffset: st.log.LogEndOffset(),
			HighWatermark: st.log.HighWatermark(), LatestEpoch: st.log.LatestEpoch(), Stats: st.log.Stats()}
		if st.part != nil {
			s.ISR = st.part.isrSnapshot()
		}
		out = append(out, s)
	}
	slices.SortFunc(out, func(a, b ReplicaStatus) int {
		if a.Topic != b.Topic {
			return strings.Compare(a.Topic, b.Topic)
		}
		return int(a.Partition - b.Partition)
	})
	return out
}
