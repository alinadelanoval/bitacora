package server

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/controller"
	"github.com/alinadelanoval/bitacora/internal/metadata"
)

// TopicCreator lleva una petición de CreateTopic al controlador activo y
// devuelve su respuesta y el índice del log hasta el que estaba aplicada la
// imagen con la que respondió.
type TopicCreator interface {
	CreateTopic(ctx context.Context, req *pb.CreateTopicRequest) (*pb.CreateTopicResponse, uint64, error)
}

// Admin es el servicio público bitacora.v1.Admin. GetMetadata responde con
// la imagen de metadatos de este nodo; CreateTopic y ResetGroupOffsets se
// llevan al controlador, y también InitProducerId si se activa con
// ServeProducerIDs; si no, responde UNIMPLEMENTED.
type Admin struct {
	pb.UnimplementedAdminServer
	ml      metadata.MetadataLog
	creator TopicCreator
	groups  *Groups

	producers ProducerIDs // nil: InitProducerId no se atiende
}

// ProducerIDs lleva una petición de InitProducerId al controlador activo.
type ProducerIDs interface {
	InitProducerID(ctx context.Context, req *pb.InitProducerIdRequest) (*pb.InitProducerIdResponse, error)
}

// NewAdmin devuelve el servicio Admin que lee de ml, crea temas con creator y
// cambia la posición de los grupos con groups.
func NewAdmin(ml metadata.MetadataLog, creator TopicCreator, groups *Groups) *Admin {
	return &Admin{ml: ml, creator: creator, groups: groups}
}

// ServeProducerIDs hace que InitProducerId se atienda con p. Debe activarse solo
// si las líderes descartan los lotes repetidos: un productor con identidad da
// por hecho que reintentar no duplica. Se llama antes de Register.
func (a *Admin) ServeProducerIDs(p ProducerIDs) { a.producers = p }

// Register registra el servicio en srv.
func (a *Admin) Register(srv *grpc.Server) { pb.RegisterAdminServer(srv, a) }

// GetMetadata devuelve los temas pedidos, o todos si la lista está vacía,
// tal como los ve este nodo: su imagen puede ir algo por detrás del
// controlador. Incluye los nodos disponibles con su dirección, para que el
// cliente pueda llegar al líder de cada partición. Si algún tema no existe,
// responde UNKNOWN_TOPIC_OR_PARTITION sin temas ni nodos.
func (a *Admin) GetMetadata(_ context.Context, req *pb.GetMetadataRequest) (*pb.GetMetadataResponse, error) {
	img := a.ml.Current()
	resp := &pb.GetMetadataResponse{Nodes: availableNodes(img)}
	if len(req.GetTopics()) == 0 {
		for _, t := range img.Topics() {
			resp.Topics = append(resp.Topics, controller.TopicMetadata(t))
		}
		return resp, nil
	}
	for _, name := range req.GetTopics() {
		t, ok := img.Topic(name)
		if !ok {
			return &pb.GetMetadataResponse{Error: pb.ErrorCode_ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION}, nil
		}
		resp.Topics = append(resp.Topics, controller.TopicMetadata(t))
	}
	return resp, nil
}

// availableNodes devuelve los nodos registrados y sin cercar que tienen
// dirección para clientes, ordenados por identificador. Un nodo cercado no se
// anuncia: no debe recibir peticiones nuevas.
func availableNodes(img *metadata.Image) []*pb.NodeMetadata {
	var out []*pb.NodeMetadata
	for _, b := range img.Brokers() {
		if b.Fenced || b.Addr == "" {
			continue
		}
		out = append(out, &pb.NodeMetadata{NodeId: b.Node, Address: b.Addr})
	}
	return out
}

// CreateTopic crea un tema a través del controlador activo. Antes de
// responder espera a que la imagen de este nodo incluya la respuesta del
// controlador, de modo que un GetMetadata posterior en este mismo nodo ve el
// tema; si el plazo vence antes, responde igualmente.
func (a *Admin) CreateTopic(ctx context.Context, req *pb.CreateTopicRequest) (*pb.CreateTopicResponse, error) {
	// Watch antes de leer la imagen, para no perder el aviso de la que llegue
	// entre la lectura y la espera.
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	changed := a.ml.Watch(wctx)
	resp, applied, err := a.creator.CreateTopic(ctx, req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	for a.ml.Current().Index() < applied {
		select {
		case <-changed:
		case <-ctx.Done():
			return resp, nil
		}
	}
	return resp, nil
}

// ResetGroupOffsets fija la posición de un grupo a través del controlador
// activo.
func (a *Admin) ResetGroupOffsets(ctx context.Context, req *pb.ResetGroupOffsetsRequest) (*pb.ResetGroupOffsetsResponse, error) {
	return a.groups.ResetGroupOffsets(ctx, req)
}

// InitProducerId da una identidad a un productor a través del controlador
// activo. La época es siempre 0: cada petición recibe un identificador nuevo.
func (a *Admin) InitProducerId(ctx context.Context, req *pb.InitProducerIdRequest) (*pb.InitProducerIdResponse, error) {
	if a.producers == nil {
		return a.UnimplementedAdminServer.InitProducerId(ctx, req)
	}
	return a.producers.InitProducerID(ctx, req)
}
