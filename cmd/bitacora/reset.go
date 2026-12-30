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

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/pkg/client"
)

// target calcula la posición nueva de una partición a partir de la actual, que
// es -1 si el grupo no ha confirmado nada, y del rango que se puede leer.
type target func(ctx context.Context, c *client.Client, r resetRow) (int64, error)

// resetRow es una partición con su posición de antes y de después, y el rango
// que se puede leer: del primer registro al high watermark.
type resetRow struct {
	topic         string
	partition     int32
	before, after int64
	first, hw     int64
}

// resetTarget lee la única opción de destino que se ha dado.
func resetTarget(fs *flag.FlagSet) (target, error) {
	var out target
	var err error
	given := 0
	fs.Visit(func(f *flag.Flag) {
		get := func() any { return f.Value.(flag.Getter).Get() }
		switch f.Name {
		case "to-earliest":
			out = func(_ context.Context, _ *client.Client, r resetRow) (int64, error) { return r.first, nil }
		case "to-latest":
			out = func(_ context.Context, _ *client.Client, r resetRow) (int64, error) { return r.hw, nil }
		case "to-offset":
			off := get().(int64)
			out = func(context.Context, *client.Client, resetRow) (int64, error) { return off, nil }
		case "shift-by":
			n := get().(int64)
			out = func(_ context.Context, _ *client.Client, r resetRow) (int64, error) {
				if r.before < 0 {
					return 0, errors.New("el grupo no ha confirmado nada: --shift-by no tiene desde dónde contar")
				}
				return r.before + n, nil
			}
		case "to-datetime":
			var since time.Time
			if since, err = time.Parse(time.RFC3339, f.Value.String()); err != nil {
				err = fmt.Errorf("--to-datetime %q: se esperaba una fecha como 2026-12-29T10:00:00Z", f.Value)
			}
			out = func(ctx context.Context, c *client.Client, r resetRow) (int64, error) {
				off, err := c.ListOffsets(ctx, r.topic, r.partition, pb.OffsetPosition_OFFSET_POSITION_TIMESTAMP, since.UnixMilli())
				if err == nil && off < 0 { // ningún registro desde esa fecha: solo lo que llegue después
					off = r.hw
				}
				return off, err
			}
		default:
			return
		}
		if b, ok := get().(bool); !ok || b {
			given++
		}
	})
	if err != nil {
		return nil, err
	}
	if given != 1 {
		return nil, errors.New("hace falta una sola de --to-earliest, --to-latest, --to-offset, --to-datetime y --shift-by")
	}
	return out, nil
}

// unknownReset avisa de que el cambio pudo hacerse o no.
const unknownReset = "no se sabe si se fijó: compruébalo con group describe %s\n"

// runGroupReset ejecuta group reset con los flags de args: calcula la posición
// nueva de cada partición, muestra la tabla y, con --execute, la fija.
func runGroupReset(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || strings.HasPrefix(args[0], "-") {
		fmt.Fprintln(stderr, "falta el nombre del grupo\n"+usage)
		return 2
	}
	group, args := args[0], args[1:]
	fs := flag.NewFlagSet("bitacora group reset", flag.ContinueOnError)
	fs.SetOutput(stderr)
	topic := fs.String("topic", "", "tema cuya posición cambia")
	partition := int32Flag(fs, "partition", -1, 0, "una sola partición; por defecto, todas")
	fs.Bool("to-earliest", false, "al primer registro que conserva la partición")
	fs.Bool("to-latest", false, "al high watermark: solo lo que llegue después")
	fs.Int64("to-offset", 0, "a ese offset")
	fs.String("to-datetime", "", "al primer registro desde esa fecha, en RFC 3339")
	fs.Int64("shift-by", 0, "tantos registros después de la posición actual, o antes si es negativo")
	dryRun := fs.Bool("dry-run", false, "mostrar la posición de antes y de después sin cambiarla")
	execute := fs.Bool("execute", false, "cambiar la posición")
	addr := fs.String("addr", "", "dirección host:puerto interna (--raft-addr) del nodo al que preguntar")
	timeout := fs.Duration("timeout", 10*time.Second, "plazo de la orden")
	token := tokenFlag(fs)
	if !parseFlags(fs, args, stderr) {
		return 2
	}
	if *topic == "" || *addr == "" {
		fmt.Fprintln(stderr, "falta --topic o --addr\n"+usage)
		return 2
	}
	// Sin valor por defecto: olvidar la opción no cambia la posición ni hace
	// creer que se ha cambiado.
	if *dryRun == *execute {
		fmt.Fprintln(stderr, "bitacora: hace falta --dry-run, para ver el cambio, o --execute, para hacerlo")
		return 2
	}
	tgt, err := resetTarget(fs)
	if err != nil {
		fmt.Fprintf(stderr, "bitacora: %v\n", err)
		return 2
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	plan, err := planReset(ctx, *addr, *token, group, *topic, *partition, tgt)
	if err != nil {
		fmt.Fprintf(stderr, "bitacora: %v\n", err)
		return 1
	}
	printReset(stdout, plan.rows)
	if *dryRun {
		fmt.Fprintf(stdout, "\n--dry-run: la posición de %s no ha cambiado\n", group)
		if plan.members > 0 {
			fmt.Fprintf(stdout, "%s tiene consumidores activos (%d): el cambio se rechazaría\n", group, plan.members)
		}
		return 0
	}
	code, err := applyReset(ctx, plan, *token, group)
	switch {
	case err != nil:
		fmt.Fprintf(stderr, "bitacora: %s: %v\n"+unknownReset, group, err, group)
	case code == pb.ErrorCode_ERROR_CODE_REQUEST_TIMED_OUT:
		fmt.Fprintf(stderr, "bitacora: %s: %s\n"+unknownReset, group, code, group)
	case code == pb.ErrorCode_ERROR_CODE_NONE:
		fmt.Fprintf(stdout, "\nposición de %s fijada; el log no cambia\n", group)
		return 0
	case code == pb.ErrorCode_ERROR_CODE_GROUP_NOT_EMPTY:
		fmt.Fprintf(stderr, "bitacora: %s tiene consumidores activos (%s): detenlos antes\n", group, code)
	default:
		fmt.Fprintf(stderr, "bitacora: %s: %s\n", group, code)
	}
	return 1
}

// resetPlan es el cambio calculado, sin aplicar.
type resetPlan struct {
	rows    []resetRow
	members int    // consumidores activos del grupo
	addr    string // dirección para clientes a la que se envía el cambio
}

// planReset pide al nodo de addr, en su puerto interno, la posición confirmada
// del grupo, y a la líder de cada partición, el rango que se puede leer; con
// eso calcula la posición nueva. Una posición fuera del rango es un error: no
// se cambia por la más cercana.
func planReset(ctx context.Context, addr, token, group, topic string, only int32, tgt target) (*resetPlan, error) {
	conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDisableRetry(), grpc.WithDisableServiceConfig(), client.WithToken(token))
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	ctl := controllerv1.NewControllerClient(conn)
	desc, err := ctl.DescribeGroup(ctx, &controllerv1.DescribeGroupRequest{GroupId: group})
	if err == nil && desc.GetError() != pb.ErrorCode_ERROR_CODE_NONE {
		err = errors.New(desc.GetError().String())
	}
	if err != nil {
		return nil, fmt.Errorf("posición del grupo %s en %s: %w", group, addr, err)
	}
	status, err := ctl.ClusterStatus(ctx, &controllerv1.ClusterStatusRequest{})
	if err != nil {
		return nil, fmt.Errorf("%s no respondió al pedir los nodos: %w", addr, err)
	}
	meta, err := publicMetadata(ctx, status, token, []string{topic})
	if err != nil {
		return nil, err
	}
	before := map[int32]int64{}
	for _, o := range desc.GetOffsets() {
		if o.GetTopicPartition().GetTopic() == topic {
			before[o.GetTopicPartition().GetPartition()] = o.GetNextOffset()
		}
	}
	addrs := map[string]string{}
	for _, n := range meta.GetNodes() {
		addrs[n.GetNodeId()] = n.GetAddress()
	}
	plan := &resetPlan{members: len(desc.GetMembers())}
	for _, t := range meta.GetTopics() {
		for _, p := range t.GetPartitions() {
			if only >= 0 && p.GetPartition() != only {
				continue
			}
			r := resetRow{topic: topic, partition: p.GetPartition(), before: -1}
			if off, ok := before[r.partition]; ok {
				r.before = off
			}
			leader := addrs[p.GetLeaderId()]
			if err := r.compute(ctx, leader, token, tgt); err != nil {
				return nil, fmt.Errorf("%s-%d: %w", topic, r.partition, err)
			}
			plan.rows, plan.addr = append(plan.rows, r), leader
		}
	}
	if len(plan.rows) == 0 {
		return nil, fmt.Errorf("%s no tiene la partición %d", topic, only)
	}
	return plan, nil
}

// compute pregunta a la líder, en addr, por el rango de la partición y rellena
// la posición nueva.
func (r *resetRow) compute(ctx context.Context, addr, token string, tgt target) error {
	if addr == "" {
		return errors.New("sin líder disponible")
	}
	c, err := client.Dial(addr, client.WithToken(token))
	if err != nil {
		return err
	}
	defer c.Close()
	if r.first, err = c.ListOffsets(ctx, r.topic, r.partition, pb.OffsetPosition_OFFSET_POSITION_EARLIEST, 0); err != nil {
		return err
	}
	if r.hw, err = c.ListOffsets(ctx, r.topic, r.partition, pb.OffsetPosition_OFFSET_POSITION_LATEST, 0); err != nil {
		return err
	}
	if r.after, err = tgt(ctx, c, *r); err != nil {
		return err
	}
	if r.after < r.first || r.after > r.hw {
		return fmt.Errorf("el offset %d está fuera de lo que se puede leer, de %d a %d", r.after, r.first, r.hw)
	}
	return nil
}

// applyReset envía el cambio en una sola petición: o cambian todas las
// particiones, o ninguna. El error indica que no hubo respuesta.
func applyReset(ctx context.Context, plan *resetPlan, token, group string) (pb.ErrorCode, error) {
	c, err := client.Dial(plan.addr, client.WithToken(token))
	if err != nil {
		return 0, err
	}
	defer c.Close()
	req := &pb.ResetGroupOffsetsRequest{RequestId: rand.Text(), GroupId: group}
	for _, r := range plan.rows {
		req.Offsets = append(req.Offsets, &pb.OffsetCommit{
			TopicPartition: &pb.TopicPartition{Topic: r.topic, Partition: r.partition}, NextOffset: r.after})
	}
	resp, err := c.Admin.ResetGroupOffsets(ctx, req)
	return resp.GetError(), err
}

// printReset escribe una fila por partición con su posición de antes y de
// después y cuántos registros quedan por leer desde la nueva.
func printReset(w io.Writer, rows []resetRow) {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "TEMA\tPARTICIÓN\tANTES\tDESPUÉS\tPRIMERO\tHW\tPOR LEER")
	for _, r := range rows {
		before := "-"
		if r.before >= 0 {
			before = fmt.Sprint(r.before)
		}
		fmt.Fprintf(tw, "%s\t%d\t%s\t%d\t%d\t%d\t%d\n", r.topic, r.partition, before, r.after, r.first, r.hw, r.hw-r.after)
	}
	tw.Flush()
}
