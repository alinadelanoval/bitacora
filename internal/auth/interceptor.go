package auth

import (
	"context"
	"log/slog"
	"strings"
	"sync/atomic"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// MetadataKey es el metadato gRPC que lleva el token, como «Bearer <token>».
const MetadataKey = "authorization"

const bearer = "Bearer "

type principalKey struct{}

// FromContext devuelve el principal autenticado de la llamada.
func FromContext(ctx context.Context) (Principal, bool) {
	p, ok := ctx.Value(principalKey{}).(Principal)
	return p, ok
}

// Motivos de rechazo, tal como aparecen en la auditoría.
const (
	reasonMissing   = "sin credenciales"
	reasonMalformed = "credenciales mal formadas"
	reasonUnknown   = "token desconocido"
	reasonRole      = "rol insuficiente"
)

// Authorizer autentica y autoriza cada llamada antes del servicio, y anota
// en la auditoría los rechazos y las acciones administrativas.
type Authorizer struct {
	tokens *Tokens
	audit  *slog.Logger
	denied atomic.Int64
}

// NewAuthorizer crea el autorizador. audit recibe los eventos de auditoría,
// que nunca incluyen el token ni su hash.
func NewAuthorizer(tokens *Tokens, audit *slog.Logger) *Authorizer {
	return &Authorizer{tokens: tokens, audit: audit}
}

// Denied es el número de llamadas rechazadas desde que se creó.
func (a *Authorizer) Denied() int64 { return a.denied.Load() }

// Unary es el interceptor de las llamadas unarias. Una llamada rechazada no
// llega al servicio. Si su respuesta tiene el campo error del contrato (todas
// las de la API pública y algunas internas), se le responde ese mensaje con
// ERROR_CODE_PERMISSION_DENIED; si no (Raft), el estado gRPC PermissionDenied.
func (a *Authorizer) Unary() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		p, reason := a.check(ctx, info.FullMethod)
		if reason != "" {
			a.deny(ctx, info.FullMethod, p, reason)
			if resp := deniedResponse(info.FullMethod); resp != nil {
				return resp, nil
			}
			return nil, status.Error(codes.PermissionDenied, "permiso denegado")
		}
		resp, err := handler(context.WithValue(ctx, principalKey{}, p), req)
		if audited[info.FullMethod] {
			a.allowed(ctx, info.FullMethod, p, resp, err)
		}
		return resp, err
	}
}

// Stream es el interceptor de las llamadas de stream (ReplicaFetch). Un
// rechazo termina el stream con el estado PermissionDenied.
func (a *Authorizer) Stream() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		ctx := ss.Context()
		p, reason := a.check(ctx, info.FullMethod)
		if reason != "" {
			a.deny(ctx, info.FullMethod, p, reason)
			return status.Error(codes.PermissionDenied, "permiso denegado")
		}
		return handler(srv, &principalStream{ServerStream: ss, ctx: context.WithValue(ctx, principalKey{}, p)})
	}
}

type principalStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *principalStream) Context() context.Context { return s.ctx }

// check devuelve el principal de la llamada y, si se rechaza, el motivo.
func (a *Authorizer) check(ctx context.Context, method string) (Principal, string) {
	md, _ := metadata.FromIncomingContext(ctx)
	values := md.Get(MetadataKey)
	switch {
	case len(values) == 0:
		return Principal{}, reasonMissing
	case len(values) > 1 || !strings.HasPrefix(values[0], bearer) || len(values[0]) == len(bearer):
		return Principal{}, reasonMalformed
	}
	p, ok := a.tokens.Authenticate(strings.TrimPrefix(values[0], bearer))
	if !ok {
		return Principal{}, reasonUnknown
	}
	if !Allowed(p.Role, method) {
		return p, reasonRole
	}
	return p, ""
}

func (a *Authorizer) deny(ctx context.Context, method string, p Principal, reason string) {
	a.denied.Add(1)
	a.audit.Warn("auditoría", append(callAttrs(ctx, method, p), "event", "denied", "reason", reason)...)
}

func (a *Authorizer) allowed(ctx context.Context, method string, p Principal, resp any, err error) {
	result := "ok"
	if err != nil {
		result = status.Code(err).String()
	} else if r, ok := resp.(interface{ GetError() pb.ErrorCode }); ok && r.GetError() != pb.ErrorCode_ERROR_CODE_NONE {
		result = r.GetError().String()
	}
	a.audit.Info("auditoría", append(callAttrs(ctx, method, p), "event", "allowed", "result", result)...)
}

// callAttrs son los datos de una llamada que se anotan en la auditoría: quién,
// desde dónde y qué. Nunca el token ni su hash.
func callAttrs(ctx context.Context, method string, p Principal) []any {
	attrs := []any{"method", method, "principal", p.Name, "role", string(p.Role)}
	if pr, ok := peer.FromContext(ctx); ok && pr.Addr != nil {
		attrs = append(attrs, "peer", pr.Addr.String())
	}
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if v := md.Get("x-request-id"); len(v) > 0 {
			attrs = append(attrs, "request_id", v[0])
		}
	}
	return attrs
}

var errorCodeEnum = pb.ErrorCode(0).Descriptor().FullName()

// deniedResponse devuelve, para una RPC cuya respuesta tiene el campo error
// del contrato, esa respuesta con ERROR_CODE_PERMISSION_DENIED. Para una RPC
// sin ese campo (las internas), nil.
func deniedResponse(method string) proto.Message {
	service, name, ok := strings.Cut(strings.TrimPrefix(method, "/"), "/")
	if !ok {
		return nil
	}
	d, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(service))
	if err != nil {
		return nil
	}
	sd, ok := d.(protoreflect.ServiceDescriptor)
	if !ok {
		return nil
	}
	md := sd.Methods().ByName(protoreflect.Name(name))
	if md == nil {
		return nil
	}
	field := md.Output().Fields().ByName("error")
	if field == nil || field.Kind() != protoreflect.EnumKind || field.Enum().FullName() != errorCodeEnum {
		return nil
	}
	mt, err := protoregistry.GlobalTypes.FindMessageByName(md.Output().FullName())
	if err != nil {
		return nil
	}
	resp := mt.New()
	resp.Set(field, protoreflect.ValueOfEnum(pb.ErrorCode_ERROR_CODE_PERMISSION_DENIED.Number()))
	return resp.Interface()
}
