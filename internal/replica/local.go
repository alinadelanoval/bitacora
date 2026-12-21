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
	"sync/atomic"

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
	log    storage.Log
	role   Role
	leader string // líder de la partición según la imagen
	epoch  int32  // epoch de líder de la imagen que dio este rol
	part   *Partition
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
}

// NewLocal crea el gestor de réplicas de cfg.Node sobre las imágenes de ml.
// No abre nada hasta que se llama a Run.
func NewLocal(cfg LocalConfig, ml metadata.MetadataLog) *Local {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	l := &Local{cfg: cfg, ml: ml, logger: logger.With("node", cfg.Node), done: make(chan struct{})}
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
				st := newState(log, want, p.Leader, p.LeaderEpoch)
				set(k, st)
				l.logger.Info("réplica abierta", "topic", k.topic, "partition", k.partition,
					"role", want.String(), "leader", p.Leader, "leader_epoch", p.LeaderEpoch, "index", img.Index())
			case p.LeaderEpoch < old.epoch:
				// Una imagen nunca retrocede; si llegara una más vieja, se
				// ignora en lugar de devolver la réplica a un epoch pasado.
				continue
			case want != old.role || p.LeaderEpoch != old.epoch:
				st := newState(old.log, want, p.Leader, p.LeaderEpoch)
				set(k, st)
				l.logger.Info("cambio de rol", "topic", k.topic, "partition", k.partition,
					"from", old.role.String(), "role", want.String(), "leader", p.Leader,
					"from_epoch", old.epoch, "leader_epoch", p.LeaderEpoch, "index", img.Index())
			}
		}
	}
	if next != nil {
		l.replicas.Store(&next)
	}
	if complete {
		l.applied.Store(img.Index())
	}
}

// newState crea el estado de una réplica con su rol. Una réplica líder
// escribe con epoch; una follower no escribe lotes de productores.
func newState(log storage.Log, role Role, leader string, epoch int32) *replicaState {
	st := &replicaState{log: log, role: role, leader: leader, epoch: epoch}
	if role == Leader {
		st.part = NewLeader(log, epoch)
	}
	return st
}

// open abre el log de la réplica k en su carpeta.
func (l *Local) open(k key) (storage.Log, error) {
	opts := l.cfg.Storage
	opts.Dir = filepath.Join(l.cfg.Dir, k.topic+"-"+strconv.Itoa(int(k.partition)))
	return storage.Open(opts)
}

// closeAll cierra los logs de todas las réplicas y deja la tabla vacía.
func (l *Local) closeAll() error {
	cur := *l.replicas.Load()
	empty := map[key]*replicaState{}
	l.replicas.Store(&empty)
	var errs []error
	for k, st := range cur {
		if err := st.log.Close(); err != nil {
			errs = append(errs, fmt.Errorf("cerrar %s-%d: %w", k.topic, k.partition, err))
		}
	}
	return errors.Join(errs...)
}
