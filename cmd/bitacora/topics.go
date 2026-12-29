package main

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
	"sync"
	"text/tabwriter"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/pkg/client"
)

// defaultReplicationFactor es el factor de replicación de topics create si no
// se indica otro. Con cinco nodos, cuatro copias dejan dos vivas tras dos
// caídas cualesquiera, de modo que la partición sigue admitiendo escrituras
// que exigen dos réplicas sincronizadas.
const defaultReplicationFactor = 4

// nodeStatusTimeout es lo que se espera la respuesta de cada nodo en topics
// describe.
const nodeStatusTimeout = 2 * time.Second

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
			fmt.Fprintln(stdout)
			printReplicas(stdout, replicaRows(ctx, resp, *token))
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

// replicaRow es una fila de la tabla de réplicas de topics describe: el
// estado que da el nodo de cada réplica, o por qué no se sabe.
type replicaRow struct {
	topic     string
	partition int32
	node      string
	status    *controllerv1.ReplicaStatus // nil si no se pudo saber
	missing   string                      // por qué falta status
}

// replicaRows pide a cada nodo que tiene una réplica de los temas su estado
// (Node.Status), por la dirección que anuncia GetMetadata. Pregunta a todos a
// la vez, y cada uno tiene su plazo: uno que no contesta no oculta a los demás.
func replicaRows(ctx context.Context, md *pb.GetMetadataResponse, token string) []replicaRow {
	addrs := map[string]string{}
	for _, n := range md.GetNodes() {
		addrs[n.GetNodeId()] = n.GetAddress()
	}
	var topics []string
	for _, t := range md.GetTopics() {
		topics = append(topics, t.GetTopic())
	}
	type key struct {
		topic     string
		partition int32
		node      string
	}
	type answer struct {
		replicas []*controllerv1.ReplicaStatus
		err      error
	}
	answers := map[string]*answer{} // nodo → lo que contesta
	var wg sync.WaitGroup
	for _, t := range md.GetTopics() {
		for _, p := range t.GetPartitions() {
			for _, id := range p.GetReplicaIds() {
				if answers[id] != nil {
					continue
				}
				a := &answer{}
				answers[id] = a
				addr, ok := addrs[id]
				if !ok {
					a.err = errors.New("sin dirección: el nodo no está disponible")
					continue
				}
				wg.Go(func() {
					nctx, cancel := context.WithTimeout(ctx, nodeStatusTimeout)
					defer cancel()
					resp, err := nodeStatus(nctx, addr, token, topics)
					a.replicas, a.err = resp.GetReplicas(), err
				})
			}
		}
	}
	wg.Wait()
	found := map[key]*controllerv1.ReplicaStatus{}
	for id, a := range answers {
		for _, r := range a.replicas {
			found[key{r.GetTopic(), r.GetPartition(), id}] = r
		}
	}
	var rows []replicaRow
	for _, t := range md.GetTopics() {
		for _, p := range t.GetPartitions() {
			for _, id := range p.GetReplicaIds() {
				row := replicaRow{topic: t.GetTopic(), partition: p.GetPartition(), node: id}
				if st, ok := found[key{row.topic, row.partition, id}]; ok {
					row.status = st
				} else if err := answers[id].err; err != nil {
					row.missing = err.Error()
				} else {
					row.missing = "el nodo aún no ha abierto la réplica"
				}
				rows = append(rows, row)
			}
		}
	}
	return rows
}

// nodeStatus llama a Node.Status en addr.
func nodeStatus(ctx context.Context, addr, token string, topics []string) (*controllerv1.NodeStatusResponse, error) {
	conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDisableRetry(), grpc.WithDisableServiceConfig(), client.WithToken(token))
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return controllerv1.NewNodeClient(conn).Status(ctx, &controllerv1.NodeStatusRequest{Topics: topics})
}

// printReplicas escribe una fila por réplica con su rol, la época de líder con
// la que lo adoptó, la última época de su log, su LEO y su high watermark, y,
// en la líder, el ISR con el que confirma.
func printReplicas(w io.Writer, rows []replicaRow) {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "TEMA\tPARTICIÓN\tNODO\tROL\tÉPOCA\tÉPOCA DEL LOG\tLEO\tHW\tISR")
	var notes []string
	for _, r := range rows {
		s := r.status
		if s == nil {
			fmt.Fprintf(tw, "%s\t%d\t%s\t?\t?\t?\t?\t?\t?\n", r.topic, r.partition, r.node)
			notes = append(notes, fmt.Sprintf("%s-%d en %s: %s", r.topic, r.partition, r.node, r.missing))
			continue
		}
		role, isr := "seguidora", "-"
		if s.GetRole() == "leader" {
			role, isr = "líder", strings.Join(s.GetIsrIds(), ",")
		}
		fmt.Fprintf(tw, "%s\t%d\t%s\t%s\t%d\t%d\t%d\t%d\t%s\n", r.topic, r.partition, r.node, role,
			s.GetLeaderEpoch(), s.GetLatestEpoch(), s.GetLogEndOffset(), s.GetHighWatermark(), isr)
	}
	tw.Flush()
	for _, n := range notes {
		fmt.Fprintf(w, "sin estado de %s\n", n)
	}
}
