package main

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
	"time"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/pkg/client"
)

// defaultReplicationFactor es el factor de replicación de topics create si no
// se indica otro. Con cinco nodos, cuatro copias dejan dos vivas tras dos
// caídas cualesquiera, de modo que la partición sigue admitiendo escrituras
// que exigen dos réplicas sincronizadas.
const defaultReplicationFactor = 4

// runTopics ejecuta topics create, list o describe con los flags de args.
func runTopics(cmd string, args []string, stdout, stderr io.Writer) int {
	var topic string
	if cmd != "list" {
		if len(args) == 0 || strings.HasPrefix(args[0], "-") {
			fmt.Fprintln(stderr, "falta el nombre del tema\n"+usage)
			return 2
		}
		topic, args = args[0], args[1:]
	}
	fs := flag.NewFlagSet("bitacora topics "+cmd, flag.ContinueOnError)
	fs.SetOutput(stderr)
	addr := fs.String("addr", "", "dirección host:puerto para clientes (--addr de bitacorad) de cualquier nodo")
	timeout := fs.Duration("timeout", 10*time.Second, "plazo de la orden")
	partitions := fs.Int("partitions", 1, "número de particiones")
	rf := fs.Int("replication-factor", defaultReplicationFactor, "copias de cada partición")
	requestID := fs.String("request-id", "", "identificador de la petición; repetirlo hace segura la reejecución")
	token := tokenFlag(fs)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *addr == "" {
		fmt.Fprintln(stderr, "falta --addr\n"+usage)
		return 2
	}
	c, err := client.Dial(*addr, client.WithToken(*token))
	if err != nil {
		fmt.Fprintf(stderr, "bitacora: %v\n", err)
		return 2
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	switch cmd {
	case "create":
		id := *requestID
		if id == "" {
			id = rand.Text()
		}
		md, err := c.CreateTopic(ctx, id, topic, int32(*partitions), int32(*rf))
		if err != nil {
			fmt.Fprintf(stderr, "bitacora: %s: %v\n", topic, err)
			if client.Code(err) == pb.ErrorCode_ERROR_CODE_NONE {
				// Fallo del canal: el tema puede haberse creado o no.
				fmt.Fprintf(stderr, "no se sabe si se creó; repite la orden con --request-id %s\n", id)
			}
			return 1
		}
		fmt.Fprintf(stdout, "tema %s creado (request_id %s)\n\n", topic, id)
		printTopics(stdout, []*pb.TopicMetadata{md})
	case "list", "describe":
		var names []string
		if topic != "" {
			names = []string{topic}
		}
		resp, err := c.Admin.GetMetadata(ctx, &pb.GetMetadataRequest{Topics: names})
		if err == nil && resp.GetError() != pb.ErrorCode_ERROR_CODE_NONE {
			err = errors.New(resp.GetError().String())
		}
		if err != nil {
			fmt.Fprintf(stderr, "bitacora: %v\n", err)
			return 1
		}
		if cmd == "list" {
			printTopicList(stdout, resp.GetTopics())
		} else {
			printTopics(stdout, resp.GetTopics())
		}
	}
	return 0
}

// printTopicList escribe una fila por tema con su número de particiones y su
// factor de replicación.
func printTopicList(w io.Writer, topics []*pb.TopicMetadata) {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "TEMA\tPARTICIONES\tRÉPLICAS")
	for _, t := range topics {
		rf := 0
		if ps := t.GetPartitions(); len(ps) > 0 {
			rf = len(ps[0].GetReplicaIds())
		}
		fmt.Fprintf(tw, "%s\t%d\t%d\n", t.GetTopic(), len(t.GetPartitions()), rf)
	}
	tw.Flush()
}

// printTopics escribe una fila por partición con su líder, su época, sus
// réplicas y su ISR.
func printTopics(w io.Writer, topics []*pb.TopicMetadata) {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "TEMA\tPARTICIÓN\tLÍDER\tÉPOCA\tRÉPLICAS\tISR")
	for _, t := range topics {
		for _, p := range t.GetPartitions() {
			fmt.Fprintf(tw, "%s\t%d\t%s\t%d\t%s\t%s\n", t.GetTopic(), p.GetPartition(), p.GetLeaderId(),
				p.GetLeaderEpoch(), strings.Join(p.GetReplicaIds(), ","), strings.Join(p.GetIsrIds(), ","))
		}
	}
	tw.Flush()
}
