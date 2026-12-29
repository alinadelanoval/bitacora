package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/pkg/client"
)

// partitionRow es una fila de la tabla de particiones de group describe.
type partitionRow struct {
	topic     string
	partition int32
	member    string // "" si no la tiene nadie
	committed int64  // -1 si no hay nada confirmado
	hw        int64  // -1 si no se pudo saber
}

// groupView es lo que muestra group describe.
type groupView struct {
	desc *controllerv1.DescribeGroupResponse
	rows []partitionRow
	// unknown son los errores al buscar el high watermark de alguna partición.
	unknown []string
}

// runGroupDescribe ejecuta group describe con los flags de args.
func runGroupDescribe(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || strings.HasPrefix(args[0], "-") {
		fmt.Fprintln(stderr, "falta el nombre del grupo\n"+usage)
		return 2
	}
	group, args := args[0], args[1:]
	fs := flag.NewFlagSet("bitacora group describe", flag.ContinueOnError)
	fs.SetOutput(stderr)
	addr := fs.String("addr", "", "dirección host:puerto interna (--raft-addr) del nodo al que preguntar")
	timeout := fs.Duration("timeout", 10*time.Second, "plazo de la orden")
	token := tokenFlag(fs)
	if !parseFlags(fs, args, stderr) {
		return 2
	}
	if *addr == "" {
		fmt.Fprintln(stderr, "falta --addr\n"+usage)
		return 2
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	view, err := describeGroup(ctx, *addr, *token, group)
	if err != nil {
		fmt.Fprintf(stderr, "bitacora: %v\n", err)
		return 1
	}
	printGroup(stdout, view)
	return 0
}

// describeGroup pide el grupo al nodo de addr, en su puerto interno, y el
// high watermark de cada partición a su líder, por la API pública, para
// calcular el retraso.
func describeGroup(ctx context.Context, addr, token, group string) (*groupView, error) {
	conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDisableRetry(), grpc.WithDisableServiceConfig(), client.WithToken(token))
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	ctl := controllerv1.NewControllerClient(conn)
	desc, err := ctl.DescribeGroup(ctx, &controllerv1.DescribeGroupRequest{GroupId: group})
	if err != nil {
		return nil, fmt.Errorf("%s no respondió al pedir el grupo %s: %w", addr, group, err)
	}
	if code := desc.GetError(); code != pb.ErrorCode_ERROR_CODE_NONE {
		return nil, fmt.Errorf("%s rechazó la consulta del grupo %s: %v", addr, group, code)
	}
	view := &groupView{desc: desc}
	topics := groupTopics(desc)
	if len(topics) == 0 {
		return view, nil
	}
	status, err := ctl.ClusterStatus(ctx, &controllerv1.ClusterStatusRequest{})
	if err != nil {
		return nil, fmt.Errorf("%s no respondió al pedir los nodos: %w", addr, err)
	}
	meta, err := publicMetadata(ctx, status, token, topics)
	if err != nil {
		return nil, err
	}
	view.rows, view.unknown = partitionRows(ctx, desc, meta, token)
	return view, nil
}

// groupTopics son los temas a los que se suscriben los miembros y los que
// tienen progreso confirmado, ordenados.
func groupTopics(desc *controllerv1.DescribeGroupResponse) []string {
	var out []string
	for _, m := range desc.GetMembers() {
		out = append(out, m.GetTopics()...)
	}
	for _, o := range desc.GetOffsets() {
		out = append(out, o.GetTopicPartition().GetTopic())
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// publicMetadata pide los metadatos de los temas a algún nodo disponible, por
// su dirección para clientes. Cada nodo tiene su plazo: uno detenido, que aún
// figura como disponible, no agota el de la orden.
func publicMetadata(ctx context.Context, status *controllerv1.ClusterStatusResponse, token string,
	topics []string) (*pb.GetMetadataResponse, error) {
	var lastErr error
	for _, b := range status.GetBrokers() {
		if b.GetFenced() || b.GetClientAddr() == "" {
			continue
		}
		c, err := client.Dial(b.GetClientAddr(), client.WithToken(token))
		if err != nil {
			lastErr = err
			continue
		}
		nctx, cancel := context.WithTimeout(ctx, nodeStatusTimeout)
		resp, err := c.Admin.GetMetadata(nctx, &pb.GetMetadataRequest{Topics: topics})
		cancel()
		c.Close()
		if err == nil && resp.GetError() != pb.ErrorCode_ERROR_CODE_NONE {
			err = errors.New(resp.GetError().String())
		}
		if err == nil {
			return resp, nil
		}
		lastErr = err
	}
	if lastErr == nil {
		lastErr = errors.New("ningún nodo disponible con dirección para clientes")
	}
	return nil, fmt.Errorf("metadatos de %s: %w", strings.Join(topics, ", "), lastErr)
}

// partitionRows da una fila por partición de los temas del grupo, con quién
// la tiene, lo confirmado y el high watermark que da su líder.
func partitionRows(ctx context.Context, desc *controllerv1.DescribeGroupResponse, meta *pb.GetMetadataResponse,
	token string) ([]partitionRow, []string) {
	type key struct {
		topic     string
		partition int32
	}
	owner := map[key]string{}
	for _, m := range desc.GetMembers() {
		for _, p := range m.GetCurrent() {
			owner[key{p.GetTopic(), p.GetPartition()}] = m.GetMemberId()
		}
	}
	committed := map[key]int64{}
	for _, o := range desc.GetOffsets() {
		committed[key{o.GetTopicPartition().GetTopic(), o.GetTopicPartition().GetPartition()}] = o.GetNextOffset()
	}
	addrs := map[string]string{}
	for _, n := range meta.GetNodes() {
		addrs[n.GetNodeId()] = n.GetAddress()
	}
	conns := map[string]*client.Client{}
	defer func() {
		for _, c := range conns {
			c.Close()
		}
	}()
	silent := map[string]error{} // líderes que no han contestado: no se les vuelve a preguntar
	var rows []partitionRow
	var unknown []string
	for _, t := range meta.GetTopics() {
		for _, p := range t.GetPartitions() {
			k := key{t.GetTopic(), p.GetPartition()}
			row := partitionRow{topic: k.topic, partition: k.partition, member: owner[k], committed: -1, hw: -1}
			if off, ok := committed[k]; ok {
				row.committed = off
			}
			addr := addrs[p.GetLeaderId()]
			hw, err := int64(0), silent[addr]
			if err == nil {
				nctx, cancel := context.WithTimeout(ctx, nodeStatusTimeout)
				hw, err = highWatermark(nctx, conns, addr, token, k.topic, k.partition)
				if nctx.Err() != nil {
					silent[addr] = err
				}
				cancel()
			}
			if err != nil {
				unknown = append(unknown, fmt.Sprintf("%s-%d: %v", k.topic, k.partition, err))
			} else {
				row.hw = hw
			}
			rows = append(rows, row)
		}
	}
	slices.SortFunc(rows, func(a, b partitionRow) int {
		if c := strings.Compare(a.topic, b.topic); c != 0 {
			return c
		}
		return int(a.partition - b.partition)
	})
	return rows, unknown
}

// highWatermark pregunta a la líder de la partición, en addr, su high
// watermark (ListOffsets LATEST).
func highWatermark(ctx context.Context, conns map[string]*client.Client, addr, token, topic string, partition int32) (int64, error) {
	if addr == "" {
		return 0, errors.New("sin líder disponible")
	}
	c, ok := conns[addr]
	if !ok {
		var err error
		if c, err = client.Dial(addr, client.WithToken(token)); err != nil {
			return 0, err
		}
		conns[addr] = c
	}
	return c.ListOffsets(ctx, topic, partition, pb.OffsetPosition_OFFSET_POSITION_LATEST, 0)
}

// printGroup escribe la época del grupo, una fila por miembro y una por
// partición, con lo confirmado y el retraso: el high watermark menos lo
// confirmado, o todo lo visible si no hay nada confirmado.
func printGroup(w io.Writer, v *groupView) {
	d := v.desc
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if len(d.GetMembers()) == 0 {
		fmt.Fprintln(tw, "sin miembros")
	} else {
		fmt.Fprintln(tw, "MIEMBRO\tÉPOCA\tTEMAS\tPARTICIONES\tDEJANDO")
		for _, m := range d.GetMembers() {
			fmt.Fprintf(tw, "%s\t%d\t%s\t%s\t%s\n", m.GetMemberId(), m.GetMemberEpoch(), strings.Join(m.GetTopics(), ","),
				partitionList(m.GetCurrent()), partitionList(m.GetRevoking()))
		}
	}
	tw.Flush()
	if len(v.rows) > 0 {
		fmt.Fprintln(w)
		tw = tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
		fmt.Fprintln(tw, "TEMA\tPARTICIÓN\tMIEMBRO\tCONFIRMADO\tHW\tRETRASO")
		for _, r := range v.rows {
			member, committed, hw, lag := orDash(r.member), "-", "?", "?"
			if r.committed >= 0 {
				committed = fmt.Sprint(r.committed)
			}
			if r.hw >= 0 {
				hw = fmt.Sprint(r.hw)
				lag = fmt.Sprint(r.hw - max(r.committed, 0))
			}
			fmt.Fprintf(tw, "%s\t%d\t%s\t%s\t%s\t%s\n", r.topic, r.partition, member, committed, hw, lag)
		}
		tw.Flush()
	}
	for _, u := range v.unknown {
		fmt.Fprintf(w, "sin high watermark de %s\n", u)
	}
	fmt.Fprintf(w, "\népoca del grupo: %d · respondió: %s (imagen hasta el índice %d)\n",
		d.GetGroupEpoch(), d.GetNodeId(), d.GetAppliedIndex())
}

func partitionList(ps []*pb.TopicPartition) string {
	if len(ps) == 0 {
		return "-"
	}
	out := make([]string, len(ps))
	for i, p := range ps {
		out[i] = fmt.Sprintf("%s-%d", p.GetTopic(), p.GetPartition())
	}
	return strings.Join(out, ",")
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}
