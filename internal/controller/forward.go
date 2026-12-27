package controller

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/raft"
	"github.com/alinadelanoval/bitacora/internal/replica"
)

// forwardBackoff es la espera entre dos intentos de llegar al controlador
// cuando no se conoce o acaba de cambiar.
const forwardBackoff = 50 * time.Millisecond

// Forwarder lleva al controlador activo las peticiones de administración que
// un cliente envía a cualquier nodo. Si este nodo es el controlador, las
// atiende sin pasar por la red; si no, llama al servicio interno Controller
// del nodo que Raft da como líder y sigue sus redirecciones
// ERROR_CODE_NOT_CONTROLLER hasta que vence el plazo de la petición.
//
// Solo repite una petición cuando repetirla es seguro: tras
// ERROR_CODE_NOT_CONTROLLER, que no escribe nada, o, si la petición lleva
// request_id, tras cualquier fallo, porque el controlador reconoce el
// reintento. Es seguro desde varias goroutines.
type Forwarder struct {
	self   string
	local  *GRPCServer
	peers  map[string]string // nodo → dirección del servicio interno
	status func() raft.Status
	// dialOpts se añaden a cada conexión con otro nodo.
	dialOpts []grpc.DialOption

	mu    sync.Mutex
	conns map[string]*grpc.ClientConn
}

// NewForwarder devuelve el reenviador del nodo self, que atiende con local
// cuando es el controlador. peers da la dirección del servicio interno
// Controller de los demás nodos, y status el estado de Raft de este nodo.
//
// opts se añaden a cada conexión con otro nodo; bitacorad pasa ahí el token
// de clúster.
func NewForwarder(self string, local *GRPCServer, peers map[string]string, status func() raft.Status,
	opts ...grpc.DialOption) *Forwarder {
	return &Forwarder{self: self, local: local, peers: peers, status: status, dialOpts: opts,
		conns: make(map[string]*grpc.ClientConn)}
}

// Close cierra las conexiones con los demás nodos.
func (f *Forwarder) Close() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for id, c := range f.conns {
		c.Close()
		delete(f.conns, id)
	}
}

// CreateTopic lleva req al controlador activo y devuelve su respuesta y el
// índice del log hasta el que estaba aplicada la imagen con la que respondió.
// Devuelve un error si vence ctx sin una respuesta que se pueda dar al
// cliente.
func (f *Forwarder) CreateTopic(ctx context.Context, req *bitacorav1.CreateTopicRequest) (*bitacorav1.CreateTopicResponse, uint64, error) {
	retriable := req.GetRequestId() != ""
	target := ""
	var last error
	for {
		if target == "" {
			target = string(f.status().Leader)
		}
		var resp *controllerv1.CreateTopicResponse
		var err error
		if target != "" {
			resp, err = f.call(ctx, target, &controllerv1.CreateTopicRequest{Request: req})
		} else {
			err = errors.New("no se conoce el controlador")
		}
		switch {
		case err == nil && resp.GetResponse().GetError() == bitacorav1.ErrorCode_ERROR_CODE_NOT_CONTROLLER:
			target = resp.GetControllerId() // vacío: se vuelve a preguntar a Raft
			last = fmt.Errorf("%s no es el controlador", target)
		case err == nil && resp.GetResponse().GetError() == bitacorav1.ErrorCode_ERROR_CODE_REQUEST_TIMED_OUT && retriable:
			target, last = "", errors.New("resultado desconocido")
		case err == nil:
			return resp.GetResponse(), resp.GetAppliedIndex(), nil
		case !retriable && target != "":
			// Sin request_id no se sabe si el controlador llegó a crearlo.
			return nil, 0, err
		default:
			target, last = "", err
		}
		select {
		case <-ctx.Done():
			return nil, 0, fmt.Errorf("controller: sin respuesta del controlador: %w (último intento: %v)", ctx.Err(), last)
		case <-time.After(forwardBackoff):
		}
	}
}

// InitProducerID lleva al controlador activo una petición de identidad de
// productor.
func (f *Forwarder) InitProducerID(ctx context.Context, req *bitacorav1.InitProducerIdRequest) (*bitacorav1.InitProducerIdResponse, error) {
	return Route(ctx, f, func(ctx context.Context, c grpc.ClientConnInterface) (*bitacorav1.InitProducerIdResponse, error) {
		r, err := controllerv1.NewControllerClient(c).InitProducerId(ctx, &controllerv1.InitProducerIdRequest{Request: req})
		return r.GetResponse(), err
	})
}

// AlterISR lleva al controlador activo el cambio de ISR que pide una líder
// de este nodo (implementa replica.ISRAlterer). Repetirlo es seguro: si ya se
// aplicó, la época de partición ha subido y el controlador lo rechaza.
func (f *Forwarder) AlterISR(ctx context.Context, req replica.AlterISRRequest) error {
	resp, err := Route(ctx, f, func(ctx context.Context, c grpc.ClientConnInterface) (*controllerv1.AlterPartitionResponse, error) {
		return controllerv1.NewControllerClient(c).AlterPartition(ctx, &controllerv1.AlterPartitionRequest{
			Topic: req.Topic, Partition: req.Partition, LeaderId: req.Leader, LeaderEpoch: req.LeaderEpoch,
			PartitionEpoch: req.PartitionEpoch, IsrIds: req.ISR})
	})
	if err != nil {
		return err
	}
	switch code := resp.GetError(); code {
	case bitacorav1.ErrorCode_ERROR_CODE_NONE:
		return nil
	case bitacorav1.ErrorCode_ERROR_CODE_INVALID_REQUEST:
		return fmt.Errorf("%w: %v", replica.ErrISRRejected, code)
	default:
		return fmt.Errorf("controller: AlterPartition: %v", code)
	}
}

var _ replica.ISRAlterer = (*Forwarder)(nil)

// call envía req al servicio Controller del nodo target, o lo atiende aquí si
// target es este nodo.
func (f *Forwarder) call(ctx context.Context, target string, req *controllerv1.CreateTopicRequest) (*controllerv1.CreateTopicResponse, error) {
	if target == f.self {
		return f.local.CreateTopic(ctx, req)
	}
	conn, err := f.conn(target)
	if err != nil {
		return nil, err
	}
	return controllerv1.NewControllerClient(conn).CreateTopic(ctx, req)
}

// conn devuelve la conexión con target, creándola la primera vez. Se crea
// sin reintentos automáticos ni configuración de servicio: los reintentos
// los decide CreateTopic.
func (f *Forwarder) conn(target string) (*grpc.ClientConn, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if c, ok := f.conns[target]; ok {
		return c, nil
	}
	addr, ok := f.peers[target]
	if !ok {
		return nil, fmt.Errorf("controller: dirección de %s desconocida", target)
	}
	c, err := grpc.NewClient("passthrough:///"+addr, append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDisableRetry(),
		grpc.WithDisableServiceConfig(),
	}, f.dialOpts...)...)
	if err != nil {
		return nil, err
	}
	f.conns[target] = c
	return c, nil
}
