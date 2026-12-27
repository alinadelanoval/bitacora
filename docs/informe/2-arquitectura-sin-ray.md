# 2. Arquitectura sin Ray

## Nodos, procesos y canales

El clúster tiene cinco nodos, `n1` a `n5`, y en cada uno corre un único proceso
`bitacorad`. Todos los procesos tienen el mismo código y cumplen varios papeles a
la vez:

| Papel | Cuántos | Qué hace |
|---|---|---|
| Votante de Raft | Los cinco | Guarda el log de metadatos y vota en las elecciones |
| Controlador | Uno, el líder de Raft | Registra nodos, cerca, elige líderes, crea temas y coordina los grupos |
| Réplica de partición | Cuatro por partición | La líder acepta escrituras; las seguidoras copian |
| Servidor de la API pública | Los cinco | Atiende a los clientes y reenvía al controlador lo que le toca |

Cada proceso abre dos direcciones:

- **La dirección para clientes** (`--addr`): la API pública `bitacora.v1`.
- **La dirección interna** (`--raft-addr`): los servicios que solo usan los
  nodos entre sí: Raft (`bitacora.raft.v1`), el controlador
  (`bitacora.controller.v1`), el coordinador de grupos y la copia entre réplicas
  ([ADR-015](../decisions/ADR-015-copia-por-la-direccion-interna.md)).

Los servicios internos exigen el token de clúster, que un cliente no tiene.

### Plano de control

El plano de control decide quién hace qué. Raft ordena los comandos de
metadatos en un log común a los cinco nodos; el controlador escribe en él sus
decisiones; cada nodo aplica el log sobre su imagen de los metadatos y, cuando
la imagen cambia, abre o cierra sus réplicas y cambia su papel de líder a
seguidora. Ningún componente recibe órdenes directas del controlador: todos
reaccionan a la imagen.

### Plano de datos

El plano de datos guarda y sirve los registros. Cada partición tiene una réplica
líder, que recibe las escrituras, y las seguidoras le piden lo que les falta por
la dirección interna. La imagen de los metadatos dice a cada nodo qué réplicas
tiene, con qué papel y en qué época; los registros no pasan por el controlador
ni por Raft. Así el volumen de datos no carga el consenso, y una partición sigue
confirmando mientras se elige un controlador nuevo, si su líder y su ISR no
cambian.

<!-- Almacenamiento del log, Produce y Fetch, y el cliente. -->

## Lo que hacía Ray y quién lo hace ahora

| Responsabilidad | En el prototipo (Ray) | En Bitácora | Componente |
|---|---|---|---|
| Detectar que un proceso ha caído | El runtime de Ray detecta la muerte del proceso | Cada nodo late cada segundo; sin latido en 6 s el controlador lo cerca, también si está vivo pero aislado | [Controlador](componentes/controlador.md) |
| Elegir la líder de una partición | El `Controller` promovía la réplica viva del ISR con mayor LEO, sin épocas ni cercado | El controlador escribe un `LeaderChange` con la época siguiente; la máquina de estados rechaza el decidido sobre una época antigua | [Controlador](componentes/controlador.md) |
| Que el decisor no sea un punto único de fallo | Un único actor `Controller`, reiniciado por Ray | El controlador es el líder de Raft entre cinco votantes; si cae, la mayoría elige otro con el mismo estado | [Raft](componentes/raft.md) |
| Guardar los metadatos | Estado del actor `Controller` | Log de comandos replicado por Raft en los cinco nodos | [Metadatos](componentes/metadatos.md) |
| Localizar los componentes | Actores con nombre, registrados en Ray | Cada nodo se registra en el controlador con su dirección; `GetMetadata` la devuelve a los clientes | [Controlador](componentes/controlador.md) |
| Ubicar las réplicas | Recursos lógicos por nodo | Reparto en anillo determinista entre los nodos disponibles al crear el tema | [Controlador](componentes/controlador.md) |
| Coordinar los grupos | Tres actores coordinadores con offsets en archivos | Coordinador en el controlador, con membresía y offsets en el log de metadatos | [Coordinador de grupos](componentes/coordinador-de-grupos.md) |
| Reintentar una llamada fallida | `max_task_retries` del actor | Identidad de productor asignada por el controlador; la deduplicación la hace la líder | [Controlador](componentes/controlador.md), [Productor](componentes/productor.md) |
| Invocación remota | Llamadas a métodos de actor | gRPC con plazos propios, sin reintentos, balanceo ni conmutación de la biblioteca | Todos |
| Copiar los registros a las réplicas | El actor líder enviaba cada escritura a los actores de las copias | Cada seguidora pide a su líder desde su LEO por un stream gRPC y recibe los lotes como están en disco | [Replicación](componentes/replicacion.md) |
| Que cada réplica tenga un solo escritor | Un actor ejecuta sus métodos de uno en uno | El gestor de réplicas detiene la copia o retira a la líder anterior antes de cambiar de papel; las épocas rechazan a las demás | [Replicación](componentes/replicacion.md) |

<!-- Filas del log, la serialización y el cliente. -->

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
