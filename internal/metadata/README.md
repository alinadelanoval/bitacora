# internal/metadata

Metadatos del clúster replicados por el grupo Raft (`internal/raft`). El
paquete define los comandos que entran en el log, la máquina de estados que
los aplica y la interfaz con la que los demás componentes leen y escriben
metadatos.

- `command.go`: los comandos (`RegisterBroker`, `FenceBroker`,
  `UnfenceBroker`, `Barrier`, `CreateTopic`, `LeaderChange` e `IsrChange`) y su
  codificación. Cada
  entrada del log es un sobre JSON `{"type":"RegisterBroker","v":1,"payload":{…}}`; `Decode` rechaza una versión o un
  tipo desconocidos en lugar de ignorarlos. `testdata/` guarda la forma
  exacta de cada comando para detectar un cambio de formato accidental.
- `image.go`: `Image`, la imagen de los metadatos tras aplicar el log hasta
  un índice. Es inmutable: cada cambio produce una imagen nueva que comparte
  lo que no cambió, así que un lector puede conservarla sin bloqueos.
  Contiene los nodos registrados y los temas, cada uno con sus particiones:
  réplicas, ISR, líder, época del líder y época de la partición.
- `fsm.go`: `FSM`, la máquina de estados. Aplica cada entrada confirmada en
  orden, publica la imagen nueva con un puntero atómico y avisa a quien
  espera cambios. El epoch de un nodo es el índice del log de su registro;
  un registro repetido por el mismo proceso (misma encarnación) conserva el
  epoch. Un nodo registrado empieza cercado. Ante una entrada que no sabe
  aplicar, se detiene (`Failed`, `Err`) para no divergir de los demás nodos.
  `CreateTopic` trae las réplicas ya asignadas: la primera de cada partición
  es su líder, el ISR empieza con todas, la época de líder en 1 y la de partición en 0. El tema guarda
  el `request_id` de la petición que lo creó; un `CreateTopic` posterior con
  el mismo identificador no cambia nada y, con otro, se rechaza
  (`ErrTopicExists`). Así el efecto y su deduplicación están en la misma
  entrada del log y sobreviven a reinicios y cambios de controlador.
  `LeaderChange` cambia el líder y sube su época; solo puede conservar o
  reducir el ISR, y sin líder deja la partición sin nadie que la lidere.
  `IsrChange` cambia el ISR sin tocar al líder. Los dos traen las épocas sobre
  las que se decidieron: si ya no son las actuales, se rechazan.
- `log.go`: `MetadataLog`, la interfaz para los demás componentes, y `Log`,
  su implementación sobre `raft.Node`:
  - `Current` devuelve la imagen aplicada localmente, que puede ir por detrás
    del log confirmado;
  - `Watch` devuelve un canal que recibe un aviso, con hueco para uno solo,
    cada vez que cambia la imagen; quien lo recibe vuelve a leer `Current`;
  - `Propose` escribe un comando y espera a que se aplique; fuera del
    controlador devuelve `NotControllerError` con el líder conocido;
  - `IsController` indica si este nodo es el controlador activo: el líder del
    término en curso que ya ha aplicado una barrera propuesta en ese término.

La imagen vive solo en memoria: al arrancar, el nodo la reconstruye aplicando
el log desde el principio
([ADR-007](../../docs/decisions/ADR-007-direccion-del-controlador.md)).
