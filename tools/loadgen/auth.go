package main

import (
	"context"
	"os"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

// roleTokens autentica cada llamada con el token del rol que puede hacerla: un
// principal tiene un solo rol, y la carga crea el tema, escribe y lee.
type roleTokens struct{ producer, consumer, admin string }

// tokensFromEnv lee los tokens de las mismas variables que contracttest/. Una
// variable vacía deja sus llamadas sin autenticar.
func tokensFromEnv() grpc.DialOption {
	t := roleTokens{producer: os.Getenv("BITACORA_TOKEN_PRODUCER"), consumer: os.Getenv("BITACORA_TOKEN_CONSUMER"),
		admin: os.Getenv("BITACORA_TOKEN_ADMIN")}
	if t == (roleTokens{}) {
		return grpc.EmptyDialOption{}
	}
	return grpc.WithPerRPCCredentials(t)
}

// forMethod elige el token para un método completo, como
// /bitacora.v1.Log/Produce.
func (t roleTokens) forMethod(method string) string {
	switch method[strings.LastIndex(method, "/")+1:] {
	case "Produce", "InitProducerId":
		return t.producer
	case "CreateTopic":
		return t.admin
	}
	return t.consumer
}

// GetRequestMetadata implementa credentials.PerRPCCredentials.
func (t roleTokens) GetRequestMetadata(ctx context.Context, _ ...string) (map[string]string, error) {
	info, _ := credentials.RequestInfoFromContext(ctx)
	token := t.forMethod(info.Method)
	if token == "" {
		return nil, nil
	}
	return map[string]string{"authorization": "Bearer " + token}, nil
}

// RequireTransportSecurity: el clúster local no usa TLS (docs/confianza.md).
func (roleTokens) RequireTransportSecurity() bool { return false }
