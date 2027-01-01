// Command bitacora es la herramienta de operación del clúster.
//
// Uso:
//
//	bitacora cluster status --addr 127.0.0.1:7101
//	bitacora topics create pedidos --partitions 6 --replication-factor 4 --addr 127.0.0.1:9101
//	bitacora topics list --addr 127.0.0.1:9101
//	bitacora topics describe pedidos --addr 127.0.0.1:9101
//	bitacora partitions elect pedidos --partition 2 --leader n4 --addr 127.0.0.1:7101
//	bitacora group describe facturacion --addr 127.0.0.1:7101
//	bitacora group reset facturacion --topic pedidos --to-earliest --dry-run --addr 127.0.0.1:7101
//
// cluster status pregunta al nodo de --addr, en su puerto interno, por los
// nodos registrados, el controlador y el término de Raft. Responde con su
// propia copia de los metadatos, que puede ir algo atrasada: la última línea
// dice qué nodo contestó y hasta qué índice del log llega su copia.
//
// topics habla con el servicio público Admin en la dirección para clientes
// (--addr de bitacorad) de cualquier nodo. create genera un request_id, o usa
// el de --request-id: si la respuesta no llega, repetir la orden con el
// mismo --request-id no crea un segundo tema. list y describe muestran los
// metadatos tal como los ve el nodo que responde.
//
// produce publica cada línea de la entrada y muestra dónde quedó confirmada.
// consume entra en un grupo y muestra lo que recibe hasta Ctrl+C. Los dos
// admiten varias direcciones en --addr y siguen funcionando si cae un nodo.
//
// partitions elect pide al controlador, en su puerto interno, que la
// partición pase a tener por líder el nodo de --leader, que debe estar en su
// ISR. El epoch de líder sube en uno y cada nodo cambia el rol de su réplica
// al aplicarlo. Si --addr no es el controlador, la orden dice cuál es.
//
// group describe pregunta al nodo de --addr, en su puerto interno, por los
// miembros del grupo, las particiones de cada uno y su progreso confirmado,
// tal como los ve ese nodo. Después pide el high watermark de cada partición a
// su líder, por la dirección para clientes, y muestra el retraso: el high
// watermark menos lo confirmado.
//
// group reset cambia desde dónde volverá a leer un grupo sin consumidores
// activos. Muestra la posición de cada partición antes y después: con --dry-run,
// sin cambiarla; con --execute, la cambia. Hay que elegir una de las dos.
//
// Si el clúster exige autenticación, cada orden envía el token de --token o,
// si no se da, el de la variable de entorno BITACORA_TOKEN: un token con el
// rol admin (docs/confianza.md). Pasarlo por la variable evita que quede en
// el historial del intérprete de órdenes.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"text/tabwriter"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	"github.com/alinadelanoval/bitacora/pkg/client"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

const usage = `uso:
  bitacora cluster status --addr host:puerto [--token T]
  bitacora topics create TEMA [--partitions N] [--replication-factor N] [--request-id ID] --addr host:puerto [--token T]
  bitacora topics list --addr host:puerto [--token T]
  bitacora topics describe TEMA --addr host:puerto [--token T]
  bitacora produce TEMA [--key CLAVE | --key-separator S] [--acks all|leader|none] --addr host:puerto[,…] [--token T]
  bitacora consume TEMA --group GRUPO [--max N] [--latest] --addr host:puerto[,…] [--token T]
  bitacora partitions elect TEMA --partition N --leader NODO --addr host:puerto [--token T]
  bitacora group describe GRUPO --addr host:puerto [--token T]
  bitacora group reset GRUPO --topic TEMA [--partition N]
      --to-earliest | --to-latest | --to-offset N | --to-datetime FECHA | --shift-by N
      --dry-run | --execute --addr host:puerto [--token T]

--token, o la variable BITACORA_TOKEN, es el token si el clúster exige autenticación.`

// tokenFlag añade a fs el flag --token, con BITACORA_TOKEN como valor por
// defecto.
func tokenFlag(fs *flag.FlagSet) *string {
	return fs.String("token", os.Getenv("BITACORA_TOKEN"), "token del principal; por defecto, la variable BITACORA_TOKEN")
}

// run ejecuta la orden de args y devuelve el código de salida: 0 si fue bien,
// 1 si el nodo no respondió o rechazó la orden y 2 si la orden no es válida.
func run(args []string, stdout, stderr io.Writer) int {
	if len(args) >= 2 && args[0] == "cluster" && args[1] == "status" {
		return runClusterStatus(args[2:], stdout, stderr)
	}
	if len(args) >= 2 && args[0] == "topics" {
		switch args[1] {
		case "create", "list", "describe":
			return runTopics(args[1], args[2:], stdout, stderr)
		}
	}
	if len(args) >= 1 && (args[0] == "produce" || args[0] == "consume") {
		ctx, stop := untilInterrupted()
		defer stop()
		if args[0] == "produce" {
			return runProduce(ctx, args[1:], os.Stdin, stdout, stderr)
		}
		return runConsume(ctx, args[1:], stdout, stderr)
	}
	if len(args) >= 2 && args[0] == "partitions" && args[1] == "elect" {
		return runElect(args[2:], stdout, stderr)
	}
	if len(args) >= 2 && args[0] == "group" && args[1] == "describe" {
		return runGroupDescribe(args[2:], stdout, stderr)
	}
	if len(args) >= 2 && args[0] == "group" && args[1] == "reset" {
		return runGroupReset(args[2:], stdout, stderr)
	}
	fmt.Fprintln(stderr, usage)
	return 2
}

// runClusterStatus ejecuta cluster status con los flags de args.
func runClusterStatus(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("bitacora cluster status", flag.ContinueOnError)
	fs.SetOutput(stderr)
	addr := fs.String("addr", "", "dirección host:puerto interna (--raft-addr) del nodo al que preguntar")
	timeout := fs.Duration("timeout", 3*time.Second, "plazo de la consulta")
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
	resp, err := clusterStatus(ctx, *addr, *token)
	if err != nil {
		fmt.Fprintf(stderr, "bitacora: %s no respondió: %v\n", *addr, err)
		return 1
	}
	printStatus(stdout, resp)
	return 0
}

// clusterStatus llama a Controller.ClusterStatus en addr, con token si no
// está vacío.
func clusterStatus(ctx context.Context, addr, token string) (*controllerv1.ClusterStatusResponse, error) {
	conn, err := grpc.NewClient("passthrough:///"+addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDisableRetry(),
		grpc.WithDisableServiceConfig(),
		client.WithToken(token),
	)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	resp, err := controllerv1.NewControllerClient(conn).ClusterStatus(ctx, &controllerv1.ClusterStatusRequest{})
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return nil, ctx.Err()
	}
	return resp, err
}

// printStatus escribe la tabla de nodos y, debajo, el controlador, el
// término y quién respondió.
func printStatus(w io.Writer, r *controllerv1.ClusterStatusResponse) {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "NODO\tDIRECCIÓN\tEPOCH\tESTADO")
	for _, b := range r.GetBrokers() {
		state := "disponible"
		if b.GetFenced() {
			state = "cercado"
		}
		fmt.Fprintf(tw, "%s\t%s\t%d\t%s\n", b.GetNodeId(), b.GetClientAddr(), b.GetBrokerEpoch(), state)
	}
	tw.Flush()
	leader := r.GetLeaderId()
	if leader == "" {
		leader = "desconocido"
	}
	fmt.Fprintf(w, "\ncontrolador: %s · term: %d · respondió: %s (%s, imagen hasta el índice %d)\n",
		leader, r.GetTerm(), r.GetNodeId(), r.GetRole(), r.GetAppliedIndex())
}
