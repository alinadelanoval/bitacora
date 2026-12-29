package client

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
)

// unavailableAdmin rechaza GetMetadata con UNAVAILABLE y cuenta las llamadas.
type unavailableAdmin struct {
	pb.UnimplementedAdminServer
	calls atomic.Int32
}

func (a *unavailableAdmin) GetMetadata(context.Context, *pb.GetMetadataRequest) (*pb.GetMetadataResponse, error) {
	a.calls.Add(1)
	return nil, status.Error(codes.Unavailable, "sin servicio")
}

// retryAll pide a gRPC que repita hasta cuatro veces lo que falle con UNAVAILABLE.
const retryAll = `{"methodConfig":[{"name":[{}],"retryPolicy":{"maxAttempts":4,"initialBackoff":"0.01s",
	"maxBackoff":"0.01s","backoffMultiplier":1,"retryableStatusCodes":["UNAVAILABLE"]}}]}`

func TestConnections_ServiceConfigAsksForRetries_SendOnce(t *testing.T) {
	policy := grpc.WithDefaultServiceConfig(retryAll)
	for name, dial := range map[string]func(addr string) (grpc.ClientConnInterface, func() error, error){
		"Dial": func(addr string) (grpc.ClientConnInterface, func() error, error) {
			c, err := Dial(addr, policy)
			if err != nil {
				return nil, nil, err
			}
			return c.conn, c.Close, nil
		},
		"productor y consumidor": func(addr string) (grpc.ClientConnInterface, func() error, error) {
			cs := newConns([]grpc.DialOption{policy})
			conn, err := cs.get(addr)
			return conn, cs.close, err
		},
	} {
		t.Run(name, func(t *testing.T) {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			admin := &unavailableAdmin{}
			srv := grpc.NewServer()
			pb.RegisterAdminServer(srv, admin)
			go srv.Serve(lis)
			defer srv.Stop()
			conn, closeConn, err := dial(lis.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			defer closeConn()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if _, err := pb.NewAdminClient(conn).GetMetadata(ctx, &pb.GetMetadataRequest{}); status.Code(err) != codes.Unavailable {
				t.Fatalf("GetMetadata = %v; quiero UNAVAILABLE", err)
			}
			if n := admin.calls.Load(); n != 1 {
				t.Errorf("el nodo recibió %d peticiones; quiero 1", n)
			}
		})
	}
}
