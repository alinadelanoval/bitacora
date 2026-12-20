package auth

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

// bearerToken envía un token en cada llamada de una conexión.
type bearerToken string

func (t bearerToken) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{MetadataKey: bearer + string(t)}, nil
}

// RequireTransportSecurity es false: el modelo de confianza deja TLS fuera
// del alcance (docs/confianza.md), y el token viaja en claro por la red local.
func (bearerToken) RequireTransportSecurity() bool { return false }

var _ credentials.PerRPCCredentials = bearerToken("")

// WithToken es la opción de conexión gRPC que añade el token a cada llamada.
// Con un token vacío no añade nada.
func WithToken(token string) grpc.DialOption {
	if token == "" {
		return grpc.EmptyDialOption{}
	}
	return grpc.WithPerRPCCredentials(bearerToken(token))
}
