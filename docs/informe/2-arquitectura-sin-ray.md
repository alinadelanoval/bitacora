# 2. Arquitectura sin Ray

## Nodos, procesos y canales

El clúster tiene cinco nodos, `n1` a `n5`, y en cada uno corre un único proceso
`bitacorad`. Todos los procesos tienen el mismo código y cumplen varios papeles a
la vez:

| Papel | Cuántos | Qué hace |
|---|---|---|
| Votante de Raft | Los cinco | Guarda el log de metadatos y vota en las elecciones |
| Controlador | Uno, el líder de Raft | Registra los nodos, declara caídos a los que no responden, elige líderes, crea temas y coordina los grupos |
| Réplica de partición | Cuatro por partición | La líder acepta escrituras; las seguidoras copian |
| Servidor de la API pública | Los cinco | Atiende a los clientes y reenvía al controlador lo que le toca |

Cada proceso abre dos direcciones:

- **La dirección para clientes** (`--addr`): la API pública `bitacora.v1`.
- **La dirección interna** (`--raft-addr`): los servicios que solo usan los
  nodos entre sí: Raft (`bitacora.raft.v1`), el controlador
  (`bitacora.controller.v1`), el coordinador de grupos y la copia entre réplicas
  ([ADR-015](../decisions/ADR-015-copia-por-la-direccion-interna.md)).

Los servicios internos exigen el token de clúster, que un cliente no tiene.

El diagrama muestra el clúster con una partición, `pedidos-0`. Cada recuadro es un
nodo con su único proceso, `bitacorad`. El controlador y la
líder están aquí en nodos distintos, pero cualquier nodo puede tener cualquiera de
los dos papeles, o los dos a la vez.

```mermaid
flowchart TB
    subgraph clientes["Clientes (fuera del clúster)"]
        direction LR
        P["Productor"]
        C["Consumidores<br/>de un grupo"]
        A["Administración<br/>(CLI)"]
    end
    subgraph n1["n1 (bitacorad)"]
        N1["Líder de pedidos-0<br/>Votante de Raft"]
        D1[("Disco")]
    end
    subgraph n2["n2 (bitacorad)"]
        N2["Seguidora de pedidos-0<br/>Votante de Raft"]
        D2[("Disco")]
    end
    subgraph n3["n3 (bitacorad)"]
        N3["Seguidora de pedidos-0<br/>Votante de Raft"]
        D3[("Disco")]
    end
    subgraph n4["n4 (bitacorad)"]
        N4["Seguidora de pedidos-0<br/>Votante de Raft"]
        D4[("Disco")]
    end
    subgraph n5["n5 (bitacorad)"]
        N5["Controlador y<br/>coordinador de grupos<br/>Líder de Raft"]
        D5[("Disco")]
    end
    P -->|"Produce"| N1
    C -->|"Fetch"| N1
    C -->|"Heartbeat, CommitOffsets<br/>(por cualquier nodo)"| N5
    A -->|"CreateTopic<br/>(por cualquier nodo)"| N5
    N2 & N3 & N4 -->|"ReplicaFetch"| N1
    N5 <-.->|"Raft, latidos y registro"| N1 & N2 & N3 & N4
    N1 --- D1
    N2 --- D2
    N3 --- D3
    N4 --- D4
    N5 --- D5
```

Las flechas continuas son el plano de datos y las peticiones de los clientes; las
discontinuas, el plano de control. Cada nodo tiene su propio disco y no comparte
memoria con los demás: todo lo que se dicen va por gRPC. En el disco de `n5` solo
hay metadatos, porque no es réplica de esta partición.

### Plano de control

El plano de control decide quién hace qué. El controlador escribe cada decisión en
un log de metadatos, que Raft mantiene idéntico en los cinco nodos. Al aplicar
ese log, cada nodo obtiene su *imagen de los metadatos*: qué nodos hay, qué temas
existen y quién lidera cada partición. Cuando la imagen cambia, el nodo abre o
cierra sus réplicas y pasa de líder a seguidora, o al revés. El controlador no da
órdenes directas a nadie: todos reaccionan a la imagen.

### Plano de datos

El plano de datos guarda y sirve los registros. Cada partición tiene una réplica
líder, que recibe las escrituras, y las seguidoras le piden lo que les falta por
la dirección interna. La imagen de los metadatos dice a cada nodo qué réplicas
tiene y con qué papel. También lleva la época de cada partición, un número que
sube con cada líder nueva y permite rechazar a la anterior.

La líder recuerda qué réplicas están al día: es el *ISR*, el conjunto de réplicas
sincronizadas, y solo una de ellas puede sustituirla. Los registros no pasan por
el controlador ni por Raft. Así el volumen de datos no carga el consenso, y una
partición sigue confirmando mientras se elige otro controlador, siempre que su
líder y su ISR no cambien.

Cada réplica guarda su log en disco como una serie de segmentos a los que solo se
añade. Los registros viajan y se guardan agrupados en lotes, con el mismo
formato y un código de comprobación: el nodo valida el lote y escribe sus bytes
sin abrirlo, y así los reciben también las seguidoras y los lectores.

El cliente pide los metadatos a un nodo cualquiera y después habla directamente
con la líder de cada partición. Con `Produce`, la líder escribe el lote y, si el
productor pidió `acks=all`, responde cuando lo tienen todas las réplicas
sincronizadas. Con `Fetch`, entrega solo lo confirmado, y si no hay nada nuevo
espera un momento antes de responder vacío. Las dos llevan la época de la líder
que conoce el cliente, y un nodo con otra época las rechaza.

## Lo que hacía Ray y quién lo hace ahora

| Responsabilidad | En el prototipo (Ray) | En Bitácora | Componente |
|---|---|---|---|
| Detectar que un proceso ha caído | El runtime de Ray detecta la muerte del proceso | Cada nodo late cada segundo; tras 6 s sin latido, el controlador lo cerca (lo declara no disponible), también si está vivo pero aislado | [Controlador](componentes/controlador.md) |
| Elegir la líder de una partición | El actor `Controller` promovía la réplica viva más avanzada, sin épocas que frenaran a la anterior | El controlador nombra a otra réplica del ISR con la época siguiente; una decisión tomada sobre una época antigua se rechaza | [Controlador](componentes/controlador.md) |
| Que el decisor no sea un punto único de fallo | Un único actor `Controller`, reiniciado por Ray | El controlador es el líder de Raft entre cinco votantes; si cae, la mayoría elige otro con el mismo estado | [Raft](componentes/raft.md) |
| Guardar los metadatos | Estado del actor `Controller` | Log de comandos replicado por Raft en los cinco nodos | [Metadatos](componentes/metadatos.md) |
| Localizar los componentes | Actores con nombre, registrados en Ray | Cada nodo se registra en el controlador con su dirección; `GetMetadata` la devuelve a los clientes | [Controlador](componentes/controlador.md) |
| Ubicar las réplicas | Recursos lógicos por nodo | Reparto en anillo determinista entre los nodos disponibles al crear el tema | [Controlador](componentes/controlador.md) |
| Coordinar los grupos | Tres actores coordinadores con offsets en archivos | Coordinador en el controlador, con membresía y offsets en el log de metadatos | [Coordinador de grupos](componentes/coordinador-de-grupos.md) |
| Reintentar una llamada fallida | `max_task_retries` del actor | Identidad de productor asignada por el controlador; la deduplicación la hace la líder | [Controlador](componentes/controlador.md), [Productor](componentes/productor.md) |
| Invocación remota | Llamadas a métodos de actor | gRPC con plazos propios, sin reintentos, balanceo ni conmutación de la biblioteca | Todos |
| Copiar los registros a las réplicas | El actor líder enviaba cada escritura a los actores de las copias | Cada seguidora pide a su líder lo que le falta, por un stream gRPC, y recibe los lotes como están en disco | [Replicación](componentes/replicacion.md) |
| Que cada réplica tenga un solo escritor | Un actor ejecuta sus métodos de uno en uno | El gestor de réplicas detiene la copia o retira a la líder anterior antes de cambiar de papel; las épocas rechazan a las demás | [Replicación](componentes/replicacion.md) |
| Guardar los registros | Archivos que escribía cada actor réplica | Log propio en segmentos con índice, recuperación tras una caída y truncamiento por época | [Almacenamiento](componentes/almacenamiento.md) |
| Dar formato a los mensajes | Ray serializaba los argumentos entre actores | Protobuf para las llamadas y un lote binario con CRC-32C para los registros, igual en la red y en disco | [Almacenamiento](componentes/almacenamiento.md) |
| Llevar al cliente hasta la réplica correcta | Un gateway recibía todo y llamaba al actor líder | El cliente conoce a la líder por los metadatos y le habla sin intermediario | [Cliente](componentes/cliente.md) |

## Despliegue

Los cinco procesos se arrancan en una sola máquina con `make cluster`
([`scripts/dev/cluster.py`](../../scripts/dev/README.md)): cada uno con su
directorio de datos, su identificador, la dirección interna `127.0.0.1:7101` a
`7105` y la dirección para clientes `127.0.0.1:9101` a `9105`. La orden termina
cuando los cinco se han registrado en el controlador. La primera vez se crea la
identidad de cada directorio (`--init`), que nunca sobrescribe un estado
existente ([ADR-006](../decisions/ADR-006-recuperacion-del-log-de-metadatos.md)),
y los tokens de clúster y de cliente.

| Parámetro | Valor | Dónde se explica |
|---|---|---|
| Plazo de elección de Raft | 500 ms, con desfase aleatorio | [Raft](componentes/raft.md) |
| Latido de Raft | 50 ms | [Raft](componentes/raft.md) |
| Latido de cada nodo al controlador | 1 s | [Controlador](componentes/controlador.md) |
| Sesión de un nodo | 6 s | [Controlador](componentes/controlador.md) |
| Sesión de un miembro de grupo | 10 s; 15 s para soltar una partición | [Coordinador de grupos](componentes/coordinador-de-grupos.md) |
| Réplicas sincronizadas mínimas (`--min-insync-replicas`) | 2 | [Replicación](componentes/replicacion.md) |
| Factor de replicación de la campaña | 4 | [Parte 5](5-dos-fallos.md) |
