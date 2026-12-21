package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	bitacorav1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/pkg/client"
)

// runElect ejecuta partitions elect con los flags de args: pide al
// controlador de --addr que dé a la partición el líder de --leader.
func runElect(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("bitacora partitions elect", flag.ContinueOnError)
	fs.SetOutput(stderr)
	partition := fs.Int("partition", 0, "número de la partición")
	leader := fs.String("leader", "", "nodo que pasa a ser el líder; debe estar en el ISR")
	addr := fs.String("addr", "", "dirección host:puerto interna (--raft-addr) del controlador")
	timeout := fs.Duration("timeout", 5*time.Second, "plazo de la orden")
	token := tokenFlag(fs)
	var topic string
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		topic, args = args[0], args[1:]
	}
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if topic == "" || *leader == "" || *addr == "" {
		fmt.Fprintln(stderr, "faltan el tema, --leader o --addr\n"+usage)
		return 2
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	conn, err := grpc.NewClient("passthrough:///"+*addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDisableRetry(),
		grpc.WithDisableServiceConfig(),
		client.WithToken(*token),
	)
	if err != nil {
		fmt.Fprintf(stderr, "bitacora: %v\n", err)
		return 1
	}
	defer conn.Close()
	resp, err := controllerv1.NewControllerClient(conn).ElectLeader(ctx, &controllerv1.ElectLeaderRequest{
		Topic: topic, Partition: int32(*partition), LeaderId: *leader,
	})
	if err != nil {
		fmt.Fprintf(stderr, "bitacora: %s no respondió: %v\n", *addr, err)
		return 1
	}
	switch resp.GetError() {
	case bitacorav1.ErrorCode_ERROR_CODE_NONE:
		p := resp.GetPartition()
		fmt.Fprintf(stdout, "%s-%d: líder %s, epoch de líder %d, ISR %v\n",
			topic, p.GetPartition(), p.GetLeaderId(), p.GetLeaderEpoch(), p.GetIsrIds())
		return 0
	case bitacorav1.ErrorCode_ERROR_CODE_NOT_CONTROLLER:
		fmt.Fprintf(stderr, "bitacora: %s no es el controlador; el controlador es %q (dirección interna en cluster status)\n",
			*addr, resp.GetControllerId())
	default:
		fmt.Fprintf(stderr, "bitacora: %s-%d: %s\n", topic, *partition, resp.GetError())
	}
	return 1
}
