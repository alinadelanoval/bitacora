package controller

import (
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
)

const (
	// routeTimeout es lo que Route busca al controlador como máximo.
	routeTimeout = 10 * time.Second
	// attemptTimeout es lo que Route espera a un nodo antes de volver a
	// preguntar a Raft quién es el controlador. Sin él, un controlador aislado
	// retendría la petición aunque ya hubiera otro.
	attemptTimeout = 2 * time.Second
)

// Route hace la llamada call en la dirección interna del controlador activo y
// devuelve su respuesta. La repite, en el controlador que haya en ese momento,
// si el nodo responde ERROR_CODE_NOT_CONTROLLER, no contesta a tiempo o no está
// disponible: call debe ser una operación que se pueda repetir. Si en
// routeTimeout, o en el plazo de ctx, no hay respuesta, devuelve un estado gRPC
// UNAVAILABLE, o el de ctx.
func Route[R interface{ GetError() bitacorav1.ErrorCode }](ctx context.Context, f *Forwarder,
	call func(context.Context, grpc.ClientConnInterface) (R, error)) (R, error) {
	var none R
	limit, cancel := context.WithTimeout(ctx, routeTimeout)
	defer cancel()
	for {
		resp, err := attempt(limit, f, call)
		switch {
		case err == nil && resp.GetError() != bitacorav1.ErrorCode_ERROR_CODE_NOT_CONTROLLER:
			return resp, nil
		case err == nil:
			err = errors.New("el nodo no es el controlador")
		case !transient(err):
			return none, err
		}
		select {
		case <-limit.Done():
			if ctx.Err() != nil {
				return none, status.FromContextError(ctx.Err()).Err()
			}
			return none, status.Error(codes.Unavailable, fmt.Sprintf("sin respuesta del controlador en %v: %v", routeTimeout, err))
		case <-time.After(forwardBackoff):
		}
	}
}

// attempt hace un intento en el nodo que Raft da como líder.
func attempt[R any](ctx context.Context, f *Forwarder, call func(context.Context, grpc.ClientConnInterface) (R, error)) (R, error) {
	var none R
	target := string(f.status().Leader)
	if target == "" {
		return none, status.Error(codes.Unavailable, "no se conoce el controlador")
	}
	conn, err := f.conn(target)
	if err != nil {
		return none, err
	}
	ctx, cancel := context.WithTimeout(ctx, attemptTimeout)
	defer cancel()
	return call(ctx, conn)
}

// transient indica si err puede desaparecer al repetir la llamada.
func transient(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled:
		return true
	}
	return false
}
