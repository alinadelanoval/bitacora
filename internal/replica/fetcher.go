package replica

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/grpc"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/storage"
)

const (
	// fetchMaxBytes es el tamaño máximo que pide una seguidora en cada vuelta.
	fetchMaxBytes = 1 << 20
	// FetchMaxWait es cuánto retiene la líder una petición de una seguidora
	// que ya lo tiene todo, esperando a que llegue algo nuevo.
	FetchMaxWait = 500 * time.Millisecond
	// fetchBackoff es cuánto espera una seguidora tras un error antes de
	// volver a pedir, para no reintentar en bucle contra una líder que no
	// puede atenderla.
	fetchBackoff = time.Second
	// alignTimeout limita cada pregunta a la líder sobre dónde termina una
	// época: la responde con lo que tiene en memoria, sin esperar a nada.
	alignTimeout = 3 * time.Second
)

// Peers da un cliente del servicio Replication por nodo, con una sola conexión
// con cada uno: gRPC lleva todos los streams de copia hacia un mismo nodo sobre
// ella. Es seguro con varias goroutines.
type Peers struct {
	addrs map[string]string // dirección interna de cada nodo
	opts  []grpc.DialOption
	mu    sync.Mutex
	conns map[string]*grpc.ClientConn // por identificador de nodo
}

// NewPeers crea el conjunto de conexiones con los nodos de addrs, que da la
// dirección interna de cada identificador; opts se añaden a cada conexión (por
// ejemplo, las credenciales de nodo). La conexión se establece la primera vez
// que se usa.
func NewPeers(addrs map[string]string, opts ...grpc.DialOption) *Peers {
	return &Peers{addrs: addrs, opts: opts, conns: map[string]*grpc.ClientConn{}}
}

// Client devuelve el cliente de Replication del nodo node.
func (p *Peers) Client(node string) (pb.ReplicationClient, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if c, ok := p.conns[node]; ok {
		return pb.NewReplicationClient(c), nil
	}
	addr, ok := p.addrs[node]
	if !ok {
		return nil, fmt.Errorf("sin dirección interna de %s", node)
	}
	// passthrough entrega la dirección sin resolverla y sin elegir entre
	// varias; sin reintentos ni configuración de servicio, gRPC no repite una
	// petición por su cuenta: los reintentos de la copia son los de fetcher.
	c, err := grpc.NewClient("passthrough:///"+addr, append([]grpc.DialOption{
		grpc.WithDisableRetry(), grpc.WithDisableServiceConfig()}, p.opts...)...)
	if err != nil {
		return nil, fmt.Errorf("conectar con %s (%s): %w", node, addr, err)
	}
	p.conns[node] = c
	return pb.NewReplicationClient(c), nil
}

// Close cierra todas las conexiones.
func (p *Peers) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	var errs []error
	for node, c := range p.conns {
		if err := c.Close(); err != nil {
			errs = append(errs, fmt.Errorf("cerrar %s: %w", node, err))
		}
	}
	p.conns = map[string]*grpc.ClientConn{}
	return errors.Join(errs...)
}

// fetcher copia en el log de una réplica seguidora lo que escribe su líder.
// Es el único escritor de ese log mientras la réplica es seguidora: primero
// borra lo que la líder no tiene y después pide desde su LEO, añade los lotes
// tal como llegan y fija su high watermark al menor entre el de la líder y su
// LEO.
type fetcher struct {
	k      key
	node   string // este nodo, para que la líder sepa quién copia
	leader string
	epoch  int32
	log    storage.Log
	client pb.ReplicationClient
	logger *slog.Logger

	aligned bool // el log ya es un prefijo del de la líder; solo lo usa run

	cancel context.CancelFunc
	done   chan struct{}
}

// start lanza la copia; termina al cancelar ctx o al llamar a stop. Con un
// ctx nil (Local sin Run, en pruebas) no hace nada.
func (f *fetcher) start(ctx context.Context) {
	if ctx == nil {
		return
	}
	ctx, f.cancel = context.WithCancel(ctx)
	f.done = make(chan struct{})
	go f.run(ctx)
}

// stop detiene la copia y espera a que termine: después, nadie más escribe
// en el log por cuenta de esta seguidora. Con f nil o sin arrancar no hace
// nada.
func (f *fetcher) stop() {
	if f == nil || f.done == nil {
		return
	}
	f.cancel()
	<-f.done
}

// run repite sesiones de copia hasta que se cancela ctx. Tras un error espera
// fetchBackoff; un error que se repite igual solo se registra la primera vez.
func (f *fetcher) run(ctx context.Context) {
	defer close(f.done)
	var last string
	for {
		err := f.session(ctx)
		if ctx.Err() != nil {
			return
		}
		if msg := err.Error(); msg != last {
			f.logger.Warn("copia interrumpida", "topic", f.k.topic, "partition", f.k.partition,
				"leader", f.leader, "leader_epoch", f.epoch, "err", err)
			last = msg
		}
		t := time.NewTimer(fetchBackoff)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
	}
}

// session abre un stream con la líder y pide datos en bucle hasta un error. La
// primera petición sale con el log ya alineado con el de la líder: el offset
// desde el que copia una seguidora cuenta para confirmar, así que no puede
// incluir registros que la líder no tiene.
func (f *fetcher) session(ctx context.Context) error {
	if !f.aligned {
		if err := f.align(ctx); err != nil {
			return fmt.Errorf("alinear el log con la líder: %w", err)
		}
		f.aligned = true
	}
	stream, err := f.client.ReplicaFetch(ctx)
	if err != nil {
		return err
	}
	defer stream.CloseSend()
	for {
		req := &pb.ReplicaFetchRequest{
			Topic: f.k.topic, Partition: f.k.partition, FollowerId: f.node,
			LeaderEpoch: f.epoch, FetchOffset: f.log.LogEndOffset(), MaxBytes: fetchMaxBytes,
		}
		if err := stream.Send(req); err != nil {
			return err
		}
		resp, err := stream.Recv()
		if err != nil {
			return err
		}
		if resp.GetError() != pb.ErrorCode_ERROR_CODE_NONE {
			return fmt.Errorf("la líder respondió %s desde el offset %d", resp.GetError(), req.GetFetchOffset())
		}
		if err := f.apply(ctx, resp); err != nil {
			return err
		}
	}
}

// align borra del final del log lo que la líder no tiene: lo que esta réplica
// escribió cuando era líder, o copió de otra, y no llegó a confirmarse. Al
// terminar, el log es un prefijo del de la líder.
//
// El corte no es el high watermark, que puede estar atrasado y borraría
// registros confirmados, sino el punto donde los dos logs se separan. Dentro
// de una época solo escribe una líder, de modo que dos logs con la misma época
// coinciden hasta donde termine antes en uno de los dos.
func (f *fetcher) align(ctx context.Context) error {
	for epoch := f.log.LatestEpoch(); epoch >= 0; epoch = f.log.LatestEpoch() {
		common, end, err := f.askEpochEnd(ctx, epoch)
		if err != nil {
			return err
		}
		if common < 0 {
			break // la líder no tiene ningún lote con época
		}
		// Lo que hay aquí de épocas posteriores a common no está en la líder.
		own, ownEnd := f.log.EndOffsetForEpoch(common)
		if err := f.truncate(ctx, min(end, ownEnd)); err != nil {
			return err
		}
		if own == common {
			return nil
		}
		// Esta réplica no tiene la época common: el final que dio la líder no
		// dice dónde se separan los logs. Se pregunta por la anterior.
	}
	// Sin épocas que comparar, solo es seguro conservar lo confirmado. En un
	// log vacío no borra nada.
	return f.truncate(ctx, f.log.HighWatermark())
}

// askEpochEnd pregunta a la líder por la época epoch. Devuelve la mayor época
// de la líder que no pasa de epoch y el offset donde termina, o -1 y -1 si la
// líder no tiene lotes con época.
func (f *fetcher) askEpochEnd(ctx context.Context, epoch int32) (int32, int64, error) {
	ctx, cancel := context.WithTimeout(ctx, alignTimeout)
	defer cancel()
	resp, err := f.client.OffsetForLeaderEpoch(ctx, &pb.OffsetForLeaderEpochRequest{
		Topic: f.k.topic, Partition: f.k.partition, LeaderEpoch: epoch, CurrentLeaderEpoch: f.epoch,
	})
	if err != nil {
		return 0, 0, err
	}
	if resp.GetError() != pb.ErrorCode_ERROR_CODE_NONE {
		return 0, 0, fmt.Errorf("la líder respondió %s a la época %d", resp.GetError(), epoch)
	}
	common, end := resp.GetLeaderEpoch(), resp.GetEndOffset()
	if common > epoch || (common >= 0 && end < 0) {
		return 0, 0, fmt.Errorf("respuesta no válida a la época %d: época %d hasta %d", epoch, common, end)
	}
	return common, end, nil
}

// truncate borra los registros desde offset, si los hay. El log se niega a
// borrar por debajo de su high watermark: si la líder no tiene algo que aquí
// consta como confirmado, la réplica deja de copiar en lugar de perderlo.
func (f *fetcher) truncate(ctx context.Context, offset int64) error {
	leo := f.log.LogEndOffset()
	if offset >= leo {
		return nil
	}
	hw := f.log.HighWatermark()
	if err := f.log.TruncateTo(ctx, offset); err != nil {
		return fmt.Errorf("truncar de %d a %d: %w", leo, offset, err)
	}
	f.logger.Info("log truncado", "event", "log_truncated", "topic", f.k.topic, "partition", f.k.partition,
		"leader", f.leader, "leader_epoch", f.epoch, "from", leo, "to", f.log.LogEndOffset(), "high_watermark", hw)
	return nil
}

// apply añade los lotes de la respuesta y fija el high watermark.
func (f *fetcher) apply(ctx context.Context, resp *pb.ReplicaFetchResponse) error {
	if b := resp.GetRecordBatches(); len(b) > 0 {
		if err := f.log.AppendAsFollower(ctx, b); err != nil {
			return fmt.Errorf("añadir lo copiado: %w", err)
		}
	}
	// La respuesta puede traer menos de lo que la líder ya confirmó (se corta
	// en fetchMaxBytes): la seguidora no puede dar por confirmado lo que no
	// tiene.
	hw := min(resp.GetHighWatermark(), f.log.LogEndOffset())
	if err := f.log.SetHighWatermark(hw); err != nil {
		return fmt.Errorf("fijar el high watermark en %d: %w", hw, err)
	}
	return nil
}
