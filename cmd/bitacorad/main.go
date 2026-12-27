// Command bitacorad ejecuta un nodo del grupo de metadatos: el log en disco,
// el término y el voto, la máquina de estados de metadatos, el controlador y
// el coordinador de los grupos, con sus servicios internos sobre gRPC, en
// --raft-addr.
//
// Uso:
//
//	bitacorad --node-id n1 --cluster-id c1 --raft-addr 127.0.0.1:7101 \
//	    --peers n2=127.0.0.1:7102,n3=127.0.0.1:7103 --data-dir data/n1 \
//	    [--addr 127.0.0.1:9101] [--init]
//
// Con --addr, el nodo atiende en esa dirección el servicio público Admin
// (GetMetadata, CreateTopic y ResetGroupOffsets) y el servicio Groups, se
// registra en el controlador con ella y le envía un heartbeat cada segundo. Sin
// --addr, solo forma parte del grupo de metadatos.
//
// Con --tokens y --cluster-token-file, toda llamada debe traer un token
// (docs/confianza.md): los servicios internos solo aceptan el token de
// clúster, que el nodo envía también en sus propias llamadas a los demás, y
// el servicio público acepta los tokens de cliente según su rol. Sin ellos, el
// nodo no autentica a nadie (perfil básico) y lo avisa al arrancar.
//
// La primera vez, --init crea la identidad del directorio. Después el nodo
// arranca solo si el directorio es suyo y su log no está dañado. El proceso
// termina con código 0 al recibir SIGTERM o SIGINT, con 1 si el nodo se
// detiene por un error de almacenamiento o por una entrada del log que no
// sabe aplicar, y con 2 si la configuración o el arranque no son válidos.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"

	controllerv1 "github.com/alinadelanoval/bitacora/gen/go/bitacora/controller/v1"
	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/auth"
	"github.com/alinadelanoval/bitacora/internal/controller"
	"github.com/alinadelanoval/bitacora/internal/coordinator"
	"github.com/alinadelanoval/bitacora/internal/metadata"
	"github.com/alinadelanoval/bitacora/internal/raft"
	"github.com/alinadelanoval/bitacora/internal/replica"
	"github.com/alinadelanoval/bitacora/internal/server"
)

// options es la configuración del proceso, leída de los flags.
type options struct {
	nodeID    string
	clusterID string
	raftAddr  string
	addr      string
	peers     map[raft.NodeID]string
	dataDir   string
	init      bool
	runID     string
	// tokens es el archivo de tokens de los clientes y clusterToken, el del
	// token de clúster. Van juntos: o los dos o ninguno.
	tokens       string
	clusterToken string
	minISR       int           // --min-insync-replicas
	lagTimeMax   time.Duration // --replica-lag-time-max
	maxPending   int           // --max-pending-writes
	producerIDs  bool          // --producer-ids
}

func parseFlags(args []string) (options, error) {
	var o options
	var peers string
	fs := flag.NewFlagSet("bitacorad", flag.ContinueOnError)
	fs.StringVar(&o.nodeID, "node-id", "", "identificador de este nodo")
	fs.StringVar(&o.clusterID, "cluster-id", "", "identificador del grupo")
	fs.StringVar(&o.raftAddr, "raft-addr", "", "dirección host:puerto del servicio interno Raft")
	fs.StringVar(&o.addr, "addr", "", "dirección host:puerto para clientes; si se da, el nodo se registra en el controlador")
	fs.StringVar(&peers, "peers", "", "los demás nodos, como id=host:puerto separados por comas")
	fs.StringVar(&o.dataDir, "data-dir", "", "directorio del estado del nodo")
	fs.BoolVar(&o.init, "init", false, "crear la identidad del directorio si no existe")
	fs.StringVar(&o.runID, "run-id", "", "identificador de la ejecución, solo para los logs")
	fs.StringVar(&o.tokens, "tokens", "", "archivo JSON con los tokens de los clientes, como hash SHA-256")
	fs.StringVar(&o.clusterToken, "cluster-token-file", "", "archivo con el token de clúster, legible solo por su dueño")
	fs.IntVar(&o.minISR, "min-insync-replicas", 2, "réplicas sincronizadas que hacen falta para aceptar escrituras con ACKS_ALL")
	fs.DurationVar(&o.lagTimeMax, "replica-lag-time-max", replica.DefaultLagTimeMax, "cuánto puede pasar una seguidora sin estar al día antes de salir del ISR")
	fs.IntVar(&o.maxPending, "max-pending-writes", server.DefaultMaxPendingWrites,
		"escrituras en espera por nodo por encima de las cuales Produce responde RESOURCE_EXHAUSTED sin escribir; 0, sin límite")
	fs.BoolVar(&o.producerIDs, "producer-ids", true, "atender InitProducerId (perfil completo); con false responde UNIMPLEMENTED, como el perfil básico")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	switch {
	case o.minISR < 1:
		return o, errors.New("--min-insync-replicas debe ser al menos 1")
	case o.lagTimeMax <= 0:
		return o, errors.New("--replica-lag-time-max debe ser positivo")
	case o.maxPending < 0:
		return o, errors.New("--max-pending-writes no puede ser negativo")
	case o.nodeID == "":
		return o, errors.New("falta --node-id")
	case o.clusterID == "":
		return o, errors.New("falta --cluster-id")
	case o.raftAddr == "":
		return o, errors.New("falta --raft-addr")
	case o.dataDir == "":
		return o, errors.New("falta --data-dir")
	case (o.tokens == "") != (o.clusterToken == ""):
		return o, errors.New("--tokens y --cluster-token-file van juntos")
	}
	o.peers = map[raft.NodeID]string{}
	if peers != "" {
		for _, p := range strings.Split(peers, ",") {
			id, addr, ok := strings.Cut(p, "=")
			if !ok || id == "" || addr == "" {
				return o, fmt.Errorf("--peers: %q no tiene la forma id=host:puerto", p)
			}
			if raft.NodeID(id) == raft.NodeID(o.nodeID) {
				return o, fmt.Errorf("--peers incluye al propio nodo %s", id)
			}
			o.peers[raft.NodeID(id)] = addr
		}
	}
	return o, nil
}

// reconnect son los plazos para volver a conectar con otro nodo. Los de gRPC
// por defecto crecen hasta dos minutos: un nodo que volviera tras una caída
// larga esperaría todo ese tiempo a que el líder de Raft lo llamara, y hasta
// entonces seguiría cercado. Con un máximo de un segundo, igual que el latido,
// vuelve enseguida, y los intentos hacia un nodo caído siguen siendo pocos.
var reconnect = grpc.ConnectParams{
	Backoff:           backoff.Config{BaseDelay: 100 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: time.Second},
	MinConnectTimeout: 2 * time.Second,
}

func main() {
	os.Exit(run(os.Args[1:]))
}

// run arranca el nodo y espera a una señal de parada o a que el nodo se
// detenga. Devuelve el código de salida del proceso.
func run(args []string) int {
	o, err := parseFlags(args)
	if err != nil {
		fmt.Fprintln(os.Stderr, "bitacorad:", err)
		return 2
	}
	base := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	if o.runID != "" {
		base = base.With("run_id", o.runID)
	}
	// El nodo de Raft añade "node" a sus propios mensajes; el resto de
	// mensajes del proceso lo lleva aquí.
	logger := base.With("node", o.nodeID)
	fail := func(msg string, err error) int {
		logger.Error(msg, "err", err)
		return 2
	}

	// Autenticación: los interceptores de los dos servidores y la credencial
	// con la que este nodo llama a los demás.
	var internalOpts, publicOpts []grpc.ServerOption
	nodeDial := []grpc.DialOption{grpc.WithConnectParams(reconnect)}
	if o.tokens != "" {
		secret, err := readClusterToken(o.clusterToken)
		if err != nil {
			return fail("token de clúster no válido", err)
		}
		tokens, err := auth.LoadTokens(o.tokens, secret)
		if err != nil {
			return fail("archivo de tokens no válido", err)
		}
		authz := auth.NewAuthorizer(tokens, logger)
		internalOpts = []grpc.ServerOption{grpc.ChainUnaryInterceptor(authz.Unary()),
			grpc.ChainStreamInterceptor(authz.Stream())}
		publicOpts = []grpc.ServerOption{grpc.ChainUnaryInterceptor(authz.Unary(), server.Logging(base, o.nodeID)),
			grpc.ChainStreamInterceptor(authz.Stream())}
		nodeDial = append(nodeDial, auth.WithToken(secret))
	} else {
		publicOpts = []grpc.ServerOption{grpc.ChainUnaryInterceptor(server.Logging(base, o.nodeID))}
		logger.Warn("sin --tokens: el nodo no autentica ninguna llamada (perfil básico)")
	}

	if err := os.MkdirAll(o.dataDir, 0o755); err != nil {
		return fail("no se pudo crear el directorio de datos", err)
	}
	id := raft.Identity{Node: raft.NodeID(o.nodeID), Cluster: o.clusterID}
	if err := raft.CheckIdentity(o.dataDir, id, o.init); err != nil {
		return fail("el directorio de datos no es de este nodo", err)
	}
	raftLog, err := raft.OpenFileLog(raft.LogPath(o.dataDir), logger)
	if err != nil {
		return fail("no se pudo abrir el log", err)
	}
	defer raftLog.Close()
	fsm := metadata.NewFSM()
	journal, err := newAppliedFSM(o.dataDir, fsm)
	if err != nil {
		return fail("no se pudo abrir el registro de lo aplicado", err)
	}
	defer journal.Close()
	trans, err := raft.NewGRPCTransport(o.peers, nodeDial...)
	if err != nil {
		return fail("no se pudo crear el transporte", err)
	}
	defer trans.Close()

	peerIDs := make([]raft.NodeID, 0, len(o.peers))
	for id := range o.peers {
		peerIDs = append(peerIDs, id)
	}
	cfg := raft.DefaultConfig(raft.NodeID(o.nodeID), peerIDs, o.dataDir)
	cfg.Logger = base
	node, err := raft.NewNode(cfg, journal, trans, raft.NewStateStore(o.dataDir), raft.WithLog(raftLog))
	if err != nil {
		return fail("no se pudo crear el nodo", err)
	}

	lis, err := net.Listen("tcp", o.raftAddr)
	if err != nil {
		return fail("no se pudo escuchar en --raft-addr", err)
	}
	ml := metadata.NewLog(node, fsm, logger)
	ctrl := controller.New(controller.DefaultConfig(), ml, node.Status, logger)
	srv := grpc.NewServer(internalOpts...)
	raft.NewGRPCServer(node, node).Register(srv)
	ctrlSrv := controller.NewGRPCServer(ctrl, ml, node.Status)
	ctrlSrv.Register(srv)
	groups := coordinator.New(coordinator.DefaultConfig(), ml, node.Status, logger)
	controllerv1.RegisterGroupCoordinatorServer(srv, server.NewCoordination(groups))

	var agent *controller.Agent
	var replicas *replica.Local
	stopPublic := func() {}
	if o.addr != "" {
		peers := map[string]string{o.nodeID: lis.Addr().String()}
		for id, addr := range o.peers {
			peers[string(id)] = addr
		}
		fwd := controller.NewForwarder(o.nodeID, ctrlSrv, peers, node.Status, nodeDial...)
		defer fwd.Close()
		pubLis, err := net.Listen("tcp", o.addr)
		if err != nil {
			return fail("no se pudo escuchar en --addr", err)
		}
		// Las seguidoras copian de la dirección interna de cada líder, con el
		// token de clúster cuando hay autenticación.
		peersData := replica.NewPeers(peers, append([]grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials())}, nodeDial...)...)
		defer peersData.Close()
		replicas = replica.NewLocal(replica.LocalConfig{
			Node: o.nodeID, Dir: filepath.Join(o.dataDir, "partitions"), Logger: base, Peers: peersData,
			MinInsyncReplicas: o.minISR, ISR: fwd, LagTimeMax: o.lagTimeMax,
		}, ml)
		pub := grpc.NewServer(publicOpts...)
		groupsSrv := server.NewGroups(fwd)
		admin := server.NewAdmin(ml, fwd, groupsSrv)
		if o.producerIDs {
			admin.ServeProducerIDs(fwd)
		}
		admin.Register(pub)
		pb.RegisterGroupsServer(pub, groupsSrv)
		logSrv := server.NewLogService(replicas)
		logSrv.SetMaxPendingWrites(o.maxPending)
		pb.RegisterLogServer(pub, logSrv)
		pb.RegisterReplicationServer(srv, server.NewReplicationService(replicas))
		// El estado del nodo, en los dos puertos: la CLI lo pide a cada réplica
		// por la dirección que anuncia GetMetadata.
		status := server.NewNodeStatus(o.nodeID, replicas, logSrv, groups.Expelled)
		status.Register(srv)
		status.Register(pub)
		go pub.Serve(pubLis)
		stopPublic = pub.Stop
		acfg := controller.DefaultAgentConfig(o.nodeID, o.addr, peers, func() uint64 { return fsm.Current().Index() })
		acfg.Logger = base
		acfg.DialOptions = nodeDial
		if agent, err = controller.NewAgent(acfg); err != nil {
			return fail("no se pudo crear el agente de registro", err)
		}
	}

	// Los servicios se registran todos antes de atender la primera llamada.
	go srv.Serve(lis)
	defer srv.Stop()
	node.Start()
	logger.Info("nodo arrancado", "raft_addr", lis.Addr().String(), "addr", o.addr,
		"last_index", node.Status().LastIndex, "pid", os.Getpid())

	// Las goroutines del controlador terminan al cancelar ctx; se espera a
	// que terminen antes de detener el nodo.
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() { ml.Run(ctx) })
	wg.Go(func() { ctrl.Run(ctx) })
	wg.Go(func() { groups.Run(ctx) })
	if agent != nil {
		wg.Go(func() { agent.Run(ctx) })
	}
	if replicas != nil {
		wg.Go(func() {
			if err := replicas.Run(ctx); err != nil {
				logger.Error("no se pudieron cerrar todas las réplicas", "err", err)
			}
		})
	}
	// Los servidores se detienen antes que las réplicas: ninguna petición, de
	// un cliente o de una seguidora, llega a un log ya cerrado.
	stop := func() {
		stopPublic()
		srv.Stop()
		cancel()
		wg.Wait()
		node.Stop()
	}

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(signals)
	select {
	case s := <-signals:
		logger.Info("señal recibida; el nodo se detiene", "signal", s.String())
		stop()
		return 0
	case <-fsm.Failed():
		logger.Error("entrada del log que el nodo no sabe aplicar; el nodo se detiene", "err", fsm.Err())
		stop()
		return 1
	case <-node.Done():
		stop()
		if err := node.Err(); err != nil {
			logger.Error("el nodo se detuvo por un error de almacenamiento", "err", err)
			return 1
		}
		return 0
	}
}

// minClusterToken es la longitud mínima del token de clúster: 32 caracteres
// hexadecimales son 128 bits de entropía.
const minClusterToken = 32

// readClusterToken lee el token de clúster de path. Es un secreto: el archivo
// no puede ser legible por el grupo ni por otros, como una clave privada de
// SSH, y el token debe tener al menos minClusterToken caracteres.
func readClusterToken(path string) (string, error) {
	info, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	if perm := info.Mode().Perm(); perm&0o077 != 0 {
		return "", fmt.Errorf("%s tiene permisos %#o; debe ser legible solo por su dueño (chmod 600)", path, perm)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	token := strings.TrimSpace(string(data))
	if len(token) < minClusterToken {
		return "", fmt.Errorf("%s: el token tiene %d caracteres; hacen falta al menos %d", path, len(token), minClusterToken)
	}
	return token, nil
}
