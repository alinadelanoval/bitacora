package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"time"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/auth"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// RequestIDHeader es la clave de metadatos gRPC con el identificador de una
// llamada. Si el cliente la envía, se usa la suya; si no, el servidor crea
// una. En los dos casos vuelve en la cabecera de la respuesta, para poder
// relacionar lo que vio el cliente con los logs del nodo.
const RequestIDHeader = "x-request-id"

type loggerKey struct{}

// loggerFrom devuelve el logger de la llamada, con sus atributos; fuera de una
// llamada, el de por defecto.
func loggerFrom(ctx context.Context) *slog.Logger {
	if l, ok := ctx.Value(loggerKey{}).(*slog.Logger); ok {
		return l
	}
	return slog.Default()
}

// Logging devuelve un interceptor unario que da a cada llamada un logger con
// request_id, node y method, el principal si la llamada está autenticada (el
// interceptor de internal/auth va antes) y, si la petición los lleva, topic y
// partition.
// Los servicios lo toman del contexto, de modo que todo lo que anoten durante
// la llamada lleva esos atributos. Al terminar anota una línea con la
// duración y el resultado: en Debug si fue bien o se rechazó por sobrecarga,
// en Info con un error de dominio o una cancelación, en Warn con cualquier
// otro estado de gRPC.
func Logging(logger *slog.Logger, node string) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		id := requestID(ctx)
		grpc.SetHeader(ctx, metadata.Pairs(RequestIDHeader, id))
		attrs := []any{"request_id", id, "node", node, "method", info.FullMethod}
		if p, ok := auth.FromContext(ctx); ok {
			attrs = append(attrs, "principal", p.Name)
		}
		if m, ok := req.(proto.Message); ok {
			attrs = append(attrs, partitionAttrs(m.ProtoReflect())...)
		}
		l := logger.With(attrs...)

		start := time.Now()
		resp, err := handler(context.WithValue(ctx, loggerKey{}, l), req)
		level, result := slog.LevelDebug, []any{"duration", time.Since(start)}
		if err != nil {
			level = slog.LevelWarn
			switch status.Code(err) {
			case codes.Canceled:
				level = slog.LevelInfo
			case codes.ResourceExhausted:
				// Una sobrecarga rechaza miles por segundo: anotar cada una
				// añadiría trabajo justo entonces. El servicio anota el
				// principio y el fin de cada sobrecarga.
				level = slog.LevelDebug
			}
			result = append(result, "status", status.Code(err).String(), "error", err)
		} else if r, ok := resp.(interface{ GetError() pb.ErrorCode }); ok && r.GetError() != pb.ErrorCode_ERROR_CODE_NONE {
			level = slog.LevelInfo
			result = append(result, "error_code", r.GetError().String())
		}
		l.Log(ctx, level, "rpc", result...)
		return resp, err
	}
}

// requestID es el identificador que trae la llamada o uno nuevo al azar.
func requestID(ctx context.Context) string {
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if v := md.Get(RequestIDHeader); len(v) > 0 && v[0] != "" {
			return v[0]
		}
	}
	b := make([]byte, 8)
	rand.Read(b)
	return hex.EncodeToString(b)
}

// partitionAttrs saca el tema y la partición de una petición: de sus campos
// topic y partition, o de topic_partition. Una partición ausente no se anota,
// para no confundirla con la partición 0.
func partitionAttrs(m protoreflect.Message) []any {
	fields := m.Descriptor().Fields()
	if tp := fields.ByName("topic_partition"); tp != nil && tp.Message() != nil && m.Has(tp) {
		m, fields = m.Get(tp).Message(), tp.Message().Fields()
	}
	var attrs []any
	if f := fields.ByName("topic"); f != nil && f.Kind() == protoreflect.StringKind {
		attrs = append(attrs, "topic", m.Get(f).String())
	}
	if f := fields.ByName("partition"); f != nil && f.Kind() == protoreflect.Int32Kind && (m.Has(f) || !f.HasPresence()) {
		attrs = append(attrs, "partition", int32(m.Get(f).Int()))
	}
	return attrs
}
