# Arquitectura de Bitácora

## Principios de diseño

Bitácora separa el comportamiento que observa el cliente de los mecanismos
internos que lo proporcionan. El contrato de
[`contract.md`](contract.md) se mantiene entre el prototipo Ray y la versión
nativa Go para las operaciones incluidas en ambas fases.

La arquitectura se desarrolla de forma incremental: la primera fase permite
observar el comportamiento real del middleware y la segunda implementa en Go
los mecanismos que el sistema necesita sin depender de Ray en ejecución. Las
decisiones que cambien garantías, interfaces o límites de componentes se
registran en ADR y se verifican mediante pruebas.

## Fase 1: prototipo con Ray

El prototipo valida el flujo funcional y permite observar qué capacidades de
Ray intervienen en el sistema. Su arquitectura documentada debe corresponder
al código que se ejecute, no a un diseño supuesto.

Los artefactos de esta fase viven en [`phase-1-ray/`](phase-1-ray/):

- [`dependencies.md`](phase-1-ray/dependencies.md): diagrama de arquitectura
  (componentes de Bitácora y de Ray) y mapa de dependencias del middleware.
- [`exit-gate.md`](phase-1-ray/exit-gate.md): puerta de salida y congelación
  del contrato.

Las observaciones del prototipo deben distinguirse de las garantías del
contrato: una limitación de Ray o del prototipo no redefine por sí misma el
comportamiento objetivo. Este documento describe a partir de aquí la
arquitectura nativa; el material de la Fase 1 queda congelado al cerrar la
fase.

La fase termina con el prototipo funcional, el contrato inicial, un diagrama,
el mapa de dependencias observado, pruebas iniciales, al menos un experimento
reproducible y la puerta de salida respondida.

## Fase 2: implementación nativa en Go

La versión nativa organiza el sistema en dos planos coordinados:

- **Plano de control:** administra la membresía del clúster, el estado de los
  temas y particiones, el liderazgo y la coordinación de grupos.
- **Plano de datos:** recibe, almacena, replica y entrega registros de cada
  partición.

El plano de control mantiene el estado de coordinación con una implementación
propia de Raft (`internal/raft`, [ADR-004](decisions/ADR-004-raft-propio-para-los-metadatos.md)). La replicación de los datos de las particiones es
independiente de ese consenso: cada partición tiene un líder y réplicas
seguidoras que solicitan los registros pendientes. El mecanismo de consenso no
sustituye la replicación del log de datos.

### Componentes

| Componente | Responsabilidad |
|---|---|
| API y servidor | Validar solicitudes, autenticar clientes mediante interceptores y exponer las operaciones del contrato. |
| Metadatos y clúster | Mantener la configuración de temas, particiones, nodos y liderazgo mediante el plano de control. |
| Log y almacenamiento | Añadir registros, asignar offsets, persistir segmentos y recuperar el estado después de un reinicio. |
| Replicación | Transferir registros del líder a las réplicas, mantener el conjunto de réplicas sincronizadas y gestionar épocas de liderazgo. |
| Productor | Asignar identidad y secuencias a las escrituras, aplicar la política de confirmación y permitir reintentos sin duplicar registros aceptados. |
| Coordinador de grupos | Gestionar membresía, generaciones, asignaciones y offsets confirmados. |
| Cliente | Ofrecer una interfaz para publicar, leer y operar con grupos conforme al contrato. |

La estructura de paquetes mantiene estas responsabilidades y evita interfaces
innecesarias. No se crea un paquete separado por cada concepto si no existe
una frontera de estado o una historia que lo justifique. La organización actual
es:

```text
cmd/bitacorad/         Ejecutable del servidor
cmd/bitacora/          Interfaz de línea de comandos
proto/bitacora/v1/     Definiciones versionadas de la API
pkg/client/            Cliente público
internal/record/       Modelo de registro
internal/storage/      Log de partición y almacenamiento
internal/replica/      Replicación y liderazgo de particiones
internal/raft/         Consenso para el log de metadatos
internal/metadata/     Metadatos y su imagen
internal/controller/   Registro de nodos, sesiones y cercado
internal/assign/       Reparto de réplicas y líderes de un tema nuevo
internal/group/        Reglas de reparto de un grupo
internal/coordinator/  Sesiones y progreso de los grupos
internal/auth/         Autenticación y autorización por token (docs/confianza.md)
internal/server/       Servicios y transporte
tests/                 Pruebas funcionales, distribuidas, de fallos y carga
tools/                 Verificación de invariantes y generación de carga
```

Las carpetas representan las fronteras funcionales del proyecto; los README
de cada componente delimitan su responsabilidad.

### Despliegue de referencia

La configuración distribuida de referencia utiliza cinco procesos
`bitacorad`. Cada proceso participa en el grupo Raft de metadatos y puede
alojar líderes o réplicas de particiones. El factor de replicación 4 y el
mínimo de 2 réplicas sincronizadas permiten perder dos nodos a la vez sin
perder escrituras confirmadas con `acks=all`. El clúster se ejecuta localmente
de forma reproducible; la CLI opera como proceso independiente.

### Flujo de escritura

1. El servidor valida la solicitud, las credenciales y la identidad/secuencia
   del productor.
2. El líder vigente asigna el siguiente offset de la partición y añade el
   registro al log local.
3. Las réplicas seguidoras solicitan y almacenan los registros pendientes.
4. El líder determina qué registros están replicados y actualiza el límite de
   visibilidad de acuerdo con la configuración del clúster.
5. La respuesta se envía según el nivel de confirmación solicitado.

Las solicitudes con la misma identidad y secuencia aceptada se reconocen como
reintentos y no añaden otro registro. La información necesaria para conservar
esta propiedad debe recuperarse tras reiniciar el proceso.

### Flujo de lectura

1. El consumidor solicita una partición desde un offset y especifica los
   límites de lectura.
2. El servidor consulta el líder vigente y obtiene registros disponibles hasta
   el límite de visibilidad.
3. El cliente recibe los registros en orden de offset.
4. Si pertenece a un grupo, el consumidor confirma la siguiente posición que
   leerá. El coordinador valida que la generación siga vigente.

### Replicación, liderazgo y recuperación

Cada partición tiene un líder y un conjunto de réplicas seguidoras. El líder
coordina las escrituras y mantiene el límite hasta el que los registros pueden
ser visibles. Los productores y consumidores no deben aceptar operaciones de
un líder que haya perdido su autoridad; las épocas permiten rechazar mensajes
obsoletos.

La configuración fija el factor de replicación y el número mínimo de réplicas
sincronizadas necesario para aceptar escrituras con `acks=all`. Si no se alcanza
ese mínimo, el servidor rechaza la escritura. La elección de líder respeta el
conjunto de réplicas sincronizadas de modo que no se elija una réplica que
carezca de registros confirmados conforme a esa política.

Al iniciar, cada nodo recupera sus segmentos y reconstruye los offsets y el
estado necesario del log. Los registros parciales o inválidos se detectan y
no se publican como registros completos. Una réplica atrasada solicita los
datos que le faltan antes de volver a considerarse sincronizada.

## Protocolo interno

El protocolo entre nodos es independiente de la API de clientes. Va por la
dirección interna y exige el token de clúster.

| Mensaje | Emisor → receptor | Efecto | Si falla o se pierde la respuesta |
|---|---|---|---|
| `RequestVote`, `PreVote`, `AppendEntries` | Nodo → nodo (Raft) | Eligen líder y copian el log de metadatos | Se repiten en el siguiente latido o elección; son idempotentes |
| `Register` | Nodo → controlador | El nodo entra en el clúster con una época nueva | Prueba el siguiente nodo y lo repite |
| `Heartbeat` | Nodo → controlador, cada 1 s | Renueva la sesión del nodo | Tras 6 s sin latido, el controlador lo cerca |
| `ReplicaFetch` | Seguidora → líder | Pide lotes desde su final de log; ese offset confirma los anteriores | Espera 1 s y vuelve a pedir desde el mismo offset |
| `OffsetForLeaderEpoch` | Seguidora → líder nueva | Pregunta dónde truncar antes de copiar | Se repite; no cambia nada en la líder |
| `AlterPartition` | Líder → controlador | Saca o readmite una réplica en el ISR | Se repite cada 1 s; una petición con una época antigua se rechaza |
| Reenvío de temas, identidades y grupos | Nodo → controlador | Lleva la petición de un cliente a quien decide | Se repite hasta 10 s con el controlador vigente |

El detalle de cada componente está en el [informe](informe/componentes/README.md).

## Propiedades de arquitectura

Propiedades que dependen de un mecanismo concreto. Cada una **sostiene** uno o
más invariantes del problema ([`requirements.md`](requirements.md#invariantes-del-problema)).
Las once están implementadas.

| ID | Propiedad | Mecanismo | Sostiene | Decisión | Cómo se ha comprobado |
|---|---|---|---|---|---|
| AI-01 | Una época antigua no modifica el estado del líder vigente. | Validación de época en cada operación | I-04 | [ADR-014](decisions/ADR-014-eleccion-de-lider-al-cercar.md), [ADR-017](decisions/ADR-017-epoca-de-lider-en-produce-y-fetch.md) | EXP-012, EXP-033 y EXP-035: la líder aislada no confirma |
| AI-02 | Como máximo un nodo acepta escrituras por (partición, época). | Época escrita en el log de metadatos | I-04 | [ADR-014](decisions/ADR-014-eleccion-de-lider-al-cercar.md) | EXP-015 y EXP-016; `tests/faults/failover_test.go` |
| AI-03 | Una réplica solo cuenta para la confirmación si posee el prefijo requerido del log. | ISR y offset desde el que pide cada seguidora | I-03, I-04 | [ADR-013](decisions/ADR-013-confirmacion-con-las-replicas-sincronizadas.md), [ADR-018](decisions/ADR-018-isr-dinamico.md) | EXP-011 y EXP-032. EXP-017 la desactiva y se pierden escrituras confirmadas |
| AI-04 | Un consumidor solo lee hasta el límite de visibilidad: nunca lee un registro que luego desaparece. | High watermark | I-03, I-02 | [ADR-013](decisions/ADR-013-confirmacion-con-las-replicas-sincronizadas.md) | Checker en EXP-030 a 038, 040 y 041 |
| AI-05 | Un seguidor elimina los registros no confirmados del líder anterior antes de replicar. | Truncamiento por época | I-03, I-04 | [ADR-021](decisions/ADR-021-truncamiento-por-epoca.md) | EXP-014, EXP-016 y EXP-033; `tests/faults/truncation_test.go` |
| AI-06 | El estado de metadatos confirmado no diverge entre nodos. *Election Safety* y *State-Machine Safety* las garantiza la implementación propia de Raft y se verifican con pruebas y experimentos. | Raft propio | I-07 | [ADR-004](decisions/ADR-004-raft-propio-para-los-metadatos.md) | EXP-004 y EXP-005; `tests/faults/raft_test.go` |
| AI-07 | Un miembro con generación obsoleta no puede confirmar offsets. | Época de miembro | I-07 | [ADR-016](decisions/ADR-016-coordinador-en-el-controlador.md) | EXP-033, EXP-035 y EXP-040 |
| AI-08 | Los offsets confirmados de un grupo no retroceden, salvo reinicio explícito con el grupo vacío. | Validación en el coordinador y en los metadatos | I-06 | [ADR-016](decisions/ADR-016-coordinador-en-el-controlador.md) | `internal/coordinator/offsets_test.go`, `internal/metadata/group_test.go` |
| AI-09 | Para cada clave, el orden de lectura coincide con el orden de confirmación. | El cliente elige la partición con el hash de la clave y tiene un lote en curso por partición | I-02 | Sin ADR | `pkg/client/partitioner_test.go`, `tests/faults/producer_test.go` |
| AI-10 | La recuperación local no expone registros parciales como completos. | Lotes con CRC, recorridos al abrir | I-05 | [ADR-001](decisions/ADR-001-formato-de-lote-en-el-contrato.md) | `internal/storage/recovery_test.go`: 100 `kill -9` y cortes en cada byte |
| AI-11 | El estado de deduplicación se reconstruye tras una recuperación o un cambio de líder. | Tabla de productores en cada réplica | I-08 | [ADR-019](decisions/ADR-019-productor-idempotente.md) | EXP-034 y EXP-039; `tests/faults/idempotence_test.go` |

Los límites de cada una están en el
[análisis de garantías](informe/anexos/b-garantias.md). Las propiedades
observables por el cliente se definen en el contrato y en los invariantes del
problema.

## Fase 3: verificación y evolución

Las pruebas comunes de conformidad se ejecutan contra Ray y Go. Las pruebas de
integración validan interacciones entre componentes; las pruebas distribuidas
verifican coordinación y replicación; los experimentos de fallos y carga
caracterizan los límites del sistema.

Cada experimento conserva la configuración, la versión del código, el
procedimiento, los resultados y las incertidumbres. Si un resultado contradice
una expectativa, se actualizan el contrato, la arquitectura o la decisión
correspondiente antes de presentar la propiedad como garantizada.
