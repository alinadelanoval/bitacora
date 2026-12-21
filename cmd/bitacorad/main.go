// Command bitacorad ejecuta un nodo del grupo de metadatos: el log en disco,
// el término y el voto, la máquina de estados de metadatos, el controlador y
// los servicios internos Raft y Controller sobre gRPC, en --raft-addr.
//
// Uso:
//
//	bitacorad --node-id n1 --cluster-id c1 --raft-addr 127.0.0.1:7101 \
//	    --peers n2=127.0.0.1:7102,n3=127.0.0.1:7103 --data-dir data/n1 \
//	    [--addr 127.0.0.1:9101] [--init]
//
// Con --addr, el nodo atiende en esa dirección el servicio público Admin
// (GetMetadata y CreateTopic), se registra en el controlador con ella y le
// envía un heartbeat cada segundo. Sin --addr, solo forma parte del grupo de
// metadatos.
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

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/alinadelanoval/bitacora/gen/go/bitacora/v1"
	"github.com/alinadelanoval/bitacora/internal/controller"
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
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	switch {
	case o.nodeID == "":
		return o, errors.New("falta --node-id")
	case o.clusterID == "":
		return o, errors.New("falta --cluster-id")
	case o.raftAddr == "":
		return o, errors.New("falta --raft-addr")
	case o.dataDir == "":
		return o, errors.New("falta --data-dir")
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
	trans, err := raft.NewGRPCTransport(o.peers)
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
	ml := metadata.NewLog(node, fsm, base)
	ctrl := controller.New(controller.DefaultConfig(), ml, node.Status, base)
	srv := grpc.NewServer()
	raft.NewGRPCServer(node, node).Register(srv)
	ctrlSrv := controller.NewGRPCServer(ctrl, ml, node.Status)
	ctrlSrv.Register(srv)
	go srv.Serve(lis)
	defer srv.Stop()

	var agent *controller.Agent
	var replicas *replica.Local
	stopPublic := func() {}
	if o.addr != "" {
		peers := map[string]string{o.nodeID: lis.Addr().String()}
		for id, addr := range o.peers {
			peers[string(id)] = addr
		}
		fwd := controller.NewForwarder(o.nodeID, ctrlSrv, peers, node.Status)
		defer fwd.Close()
		pubLis, err := net.Listen("tcp", o.addr)
		if err != nil {
			return fail("no se pudo escuchar en --addr", err)
		}
		peersData := replica.NewPeers(grpc.WithTransportCredentials(insecure.NewCredentials()))
		defer peersData.Close()
		replicas = replica.NewLocal(replica.LocalConfig{
			Node: o.nodeID, Dir: filepath.Join(o.dataDir, "partitions"), Logger: base, Peers: peersData,
		}, ml)
		pub := grpc.NewServer()
		server.NewAdmin(ml, fwd).Register(pub)
		pb.RegisterLogServer(pub, server.NewLogService(replicas))
		pb.RegisterReplicationServer(pub, server.NewReplicationService(replicas))
		go pub.Serve(pubLis)
		stopPublic = pub.Stop
		acfg := controller.DefaultAgentConfig(o.nodeID, o.addr, peers, func() uint64 { return fsm.Current().Index() })
		acfg.Logger = base
		if agent, err = controller.NewAgent(acfg); err != nil {
			return fail("no se pudo crear el agente de registro", err)
		}
	}

	node.Start()
	logger.Info("nodo arrancado", "raft_addr", lis.Addr().String(), "addr", o.addr,
		"last_index", node.Status().LastIndex, "pid", os.Getpid())

	// Las goroutines del controlador terminan al cancelar ctx; se espera a
	// que terminen antes de detener el nodo.
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() { ml.Run(ctx) })
	wg.Go(func() { ctrl.Run(ctx) })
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
	// El servidor público se detiene antes que las réplicas: ninguna petición
	// llega a un log ya cerrado.
	stop := func() {
		stopPublic()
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
