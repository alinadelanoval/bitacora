package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"google.golang.org/grpc"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/pkg/client"
)

// slowWrite es lo que produce espera una confirmación antes de avisar de que
// sigue esperando: con un cambio de líder en marcha, tarda unos segundos.
const slowWrite = time.Second

// seedsFlag añade a fs el flag --addr de produce y consume, que admite varias
// direcciones: así la orden funciona aunque el primer nodo esté caído.
func seedsFlag(fs *flag.FlagSet) *string {
	return fs.String("addr", "", "direcciones host:puerto para clientes de uno o varios nodos, separadas por comas")
}

func dialOptions(token string) []grpc.DialOption {
	return []grpc.DialOption{client.WithToken(token)}
}

// topicArg separa el nombre del tema, que va primero, del resto de args.
func topicArg(args []string, stderr io.Writer) (string, []string, bool) {
	if len(args) == 0 || strings.HasPrefix(args[0], "-") {
		fmt.Fprintln(stderr, "falta el nombre del tema\n"+usage)
		return "", nil, false
	}
	return args[0], args[1:], true
}

// runProduce ejecuta produce: publica cada línea de in y espera a que esté
// confirmada antes de leer la siguiente.
func runProduce(ctx context.Context, args []string, in io.Reader, stdout, stderr io.Writer) int {
	topic, args, ok := topicArg(args, stderr)
	if !ok {
		return 2
	}
	fs := flag.NewFlagSet("bitacora produce", flag.ContinueOnError)
	fs.SetOutput(stderr)
	key := fs.String("key", "", "clave de todos los mensajes; los de una misma clave van a la misma partición")
	separator := fs.String("key-separator", "", "si aparece en la línea, lo de delante es la clave y lo de detrás el mensaje")
	acksName := fs.String("acks", "all", "qué confirmación se espera: all, leader o none")
	addr, token := seedsFlag(fs), tokenFlag(fs)
	if !parseFlags(fs, args, stderr) {
		return 2
	}
	acks, ok := map[string]pb.Acks{"all": pb.Acks_ACKS_ALL, "leader": pb.Acks_ACKS_LEADER, "none": pb.Acks_ACKS_NONE}[*acksName]
	if !ok {
		fmt.Fprintf(stderr, "--acks %q: se esperaba all, leader o none\n", *acksName)
		return 2
	}
	if *addr == "" {
		fmt.Fprintln(stderr, "falta --addr\n"+usage)
		return 2
	}
	// Quien escribe a mano envía pocos lotes y cada uno puede coincidir con un
	// cambio de líder. El presupuesto de reintentos se recupera entero con cada
	// lote, y las esperas son más largas: sus diez reintentos cubren los
	// segundos que tarda en haber otra líder.
	p, err := client.NewProducer(client.ProducerConfig{Seeds: strings.Split(*addr, ","), Acks: acks,
		Idempotent: acks == pb.Acks_ACKS_ALL, RetryBudget: 10, RetryBackoff: 500 * time.Millisecond, MaxRetryBackoff: 2 * time.Second,
		DialOptions: dialOptions(*token)})
	if err != nil {
		fmt.Fprintf(stderr, "bitacora: %v\n", err)
		return 1
	}
	defer p.Close()

	code := 0
	lines := readLines(in)
	for {
		var line string
		select {
		case <-ctx.Done():
			return code
		case l, ok := <-lines:
			if !ok {
				return code
			}
			line = l.text
			if l.err != nil {
				fmt.Fprintf(stderr, "bitacora: leer la entrada: %v\n", l.err)
				return 1
			}
		}
		if line == "" {
			continue
		}
		msg := splitKey(line, *key, *separator)
		msg.Topic = topic
		start := time.Now()
		d := p.Send(ctx, msg)
		slow := time.NewTimer(slowWrite)
		select {
		case <-d.Done():
		case <-ctx.Done():
		case <-slow.C:
			fmt.Fprintln(stderr, "esperando la confirmación…")
		}
		slow.Stop()
		r := d.Wait(ctx)
		if r.Err != nil {
			fmt.Fprintf(stderr, "sin confirmar: %v\n", r.Err)
			code = 1
			continue
		}
		if acks == pb.Acks_ACKS_NONE {
			fmt.Fprintf(stdout, "enviado a %s-%d, sin esperar confirmación\n", r.Topic, r.Partition)
			continue
		}
		fmt.Fprintf(stdout, "confirmado en %s-%d, offset %d (%d ms)\n", r.Topic, r.Partition, r.Offset,
			time.Since(start).Milliseconds())
	}
}

// splitKey separa la clave de una línea. Sin separador en la línea, la clave
// es key, o ninguna si está vacía.
func splitKey(line, key, separator string) client.Message {
	if separator != "" {
		if k, v, ok := strings.Cut(line, separator); ok {
			return client.Message{Key: []byte(strings.TrimSpace(k)), Value: []byte(strings.TrimSpace(v))}
		}
	}
	m := client.Message{Value: []byte(line)}
	if key != "" {
		m.Key = []byte(key)
	}
	return m
}

type inputLine struct {
	text string
	err  error
}

// readLines lee in en otra goroutine, para que Ctrl+C interrumpa la espera de
// una línea.
func readLines(in io.Reader) <-chan inputLine {
	out := make(chan inputLine)
	go func() {
		defer close(out)
		s := bufio.NewScanner(in)
		s.Buffer(nil, 1<<20)
		for s.Scan() {
			out <- inputLine{text: s.Text()}
		}
		if err := s.Err(); err != nil {
			out <- inputLine{err: err}
		}
	}()
	return out
}

// runConsume ejecuta consume: entra en el grupo y escribe cada mensaje que
// recibe hasta que se cancela ctx o llega a --max.
func runConsume(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	topic, args, ok := topicArg(args, stderr)
	if !ok {
		return 2
	}
	fs := flag.NewFlagSet("bitacora consume", flag.ContinueOnError)
	fs.SetOutput(stderr)
	group := fs.String("group", "", "grupo de consumidores; sus miembros se reparten las particiones")
	latest := fs.Bool("latest", false, "un grupo nuevo empieza por lo que llegue después, no por el principio")
	limit := int32Flag(fs, "max", 0, 1, "termina tras recibir N mensajes; por defecto, no termina")
	addr, token := seedsFlag(fs), tokenFlag(fs)
	if !parseFlags(fs, args, stderr) {
		return 2
	}
	if *group == "" || *addr == "" {
		fmt.Fprintln(stderr, "faltan --group o --addr\n"+usage)
		return 2
	}
	reset := client.ResetEarliest
	if *latest {
		reset = client.ResetLatest
	}
	g, err := client.NewGroupConsumer(client.GroupConsumerConfig{
		ConsumerConfig: client.ConsumerConfig{Seeds: strings.Split(*addr, ","), DialOptions: dialOptions(*token)},
		Group:          *group, Topics: []string{topic}, AutoCommitInterval: time.Second,
		OffsetReset: reset,
		Observer:    &assignmentPrinter{w: stderr},
	})
	if err != nil {
		fmt.Fprintf(stderr, "bitacora: %v\n", err)
		return 1
	}
	var received int32
	lastErr := ""
	for ctx.Err() == nil && (*limit == 0 || received < *limit) {
		recs, err := g.Poll(ctx)
		for _, r := range recs {
			key := ""
			if len(r.Key) > 0 {
				key = string(r.Key) + ": "
			}
			fmt.Fprintf(stdout, "%s-%d, offset %d | %s%s\n", r.Topic, r.Partition, r.Offset, key, r.Value)
			received++
		}
		// Un error que se repite en cada vuelta se escribe una vez.
		if err == nil {
			lastErr = ""
		} else if s := err.Error(); s != lastErr && ctx.Err() == nil {
			fmt.Fprintf(stderr, "aviso: %s\n", s)
			lastErr = s
		}
	}
	if err := g.Close(); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintf(stderr, "bitacora: al salir del grupo: %v\n", err)
		return 1
	}
	return 0
}

// assignmentPrinter escribe qué particiones empieza y deja de leer el
// consumidor.
type assignmentPrinter struct {
	mu sync.Mutex
	w  io.Writer
}

func (a *assignmentPrinter) printf(format string, args ...any) {
	a.mu.Lock()
	defer a.mu.Unlock()
	fmt.Fprintf(a.w, format, args...)
}

func (a *assignmentPrinter) Acquired(tp client.TopicPartition, _ int32, offset int64) {
	a.printf("+ leo %s desde el offset %d\n", tp, offset)
}

func (a *assignmentPrinter) Released(tp client.TopicPartition, _ int32) {
	a.printf("- dejo %s\n", tp)
}

func (a *assignmentPrinter) Committed(map[client.TopicPartition]int64, int32, error, time.Duration) {}

// untilInterrupted devuelve un contexto que termina con Ctrl+C o SIGTERM.
func untilInterrupted() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}
