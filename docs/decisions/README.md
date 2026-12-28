# Decisiones de arquitectura

Este directorio recoge las decisiones que afectan a garantías, interfaces o
límites de componentes. Tiene dos vistas complementarias:

1. **Registro de decisiones** (esta página): una tabla compacta que muestra qué
   proporcionaba el runtime del prototipo, qué alternativas existen en la
   versión nativa, qué se elige y por qué.
2. **ADR** (`ADR-NNN-*.md`): el razonamiento detallado de cada decisión
   importante, con alternativas, consecuencias y verificación.

No se crea un ADR para cada detalle de implementación. Una decisión aceptada
no se edita: se sustituye por un ADR nuevo que la enlace.

## Estados

| Estado | Significado |
|---|---|
| Por redactar | La decisión está identificada pero no se ha estudiado |
| Propuesta | Hay un ADR con alternativas; no está aceptada por las dos integrantes |
| Implementada | Está en el código y probada, sin un ADR propio que compare alternativas |
| Aceptada | Aceptada con alternativas comparadas |
| Respaldada | Hay un experimento que apoya los supuestos |
| Sustituida | Reemplazada por otro ADR |

## Registro de decisiones Ray → nativo

La columna *Fase 1 (Ray)* se completa con lo observado en
[`phase-1-ray/dependencies.md`](../phase-1-ray/dependencies.md). La columna
*Propiedades* indica qué invariantes sostiene la decisión
([`requirements.md`](../requirements.md#invariantes-del-problema),
[`architecture.md`](../architecture.md#propiedades-de-arquitectura)).

| Decisión | Fase 1 (Ray) | Alternativas nativas | Diseño elegido | Razón y compromiso | Propiedades | ADR | Estado |
|---|---|---|---|---|---|---|---|
| Comunicación entre procesos | Llamadas a actores | gRPC · protocolo binario propio · HTTP/JSON | gRPC solo como transporte, sin sus reintentos ni su balanceo | Contratos tipados y streams; los plazos y los reintentos los decide cada componente | — | [ADR-022](ADR-022-plazos-de-reconexion.md) (reconexión) | Implementada |
| Descubrimiento y arranque | Actores con nombre | Semillas estáticas · registro · gossip | Direcciones configuradas para el grupo de Raft; cada nodo se registra en el controlador, y el cliente parte de una semilla | Sencillo con cinco nodos fijos; añadir un votante exige cambiar la configuración | — | [ADR-005](ADR-005-cinco-nodos-en-el-grupo-de-metadatos.md), [ADR-010](ADR-010-nodos-en-getmetadata.md) | Implementada |
| Reconexión entre nodos | Runtime de Ray | Plazos de gRPC por defecto · máximo corto · aviso al registrarse | Espera de 100 ms que crece hasta 1 s, con un ±20 % al azar, en todas las conexiones entre nodos | Un nodo que vuelve recibe enseguida los metadatos; hacia uno caído se hace cerca de un intento por segundo y conexión | — | [ADR-022](ADR-022-plazos-de-reconexion.md) | Propuesta |
| Membresía y detección de fallos | Runtime de Ray | Latidos y sesiones · lease · gossip | Un latido por segundo al controlador; sin latido en 6 s, el nodo se cerca | Un único decisor; un nodo pausado o aislado se trata como caído, y la recuperación espera ese plazo | AI-01 | [ADR-007](ADR-007-direccion-del-controlador.md), [ADR-014](ADR-014-eleccion-de-lider-al-cercar.md) | Implementada |
| Propiedad del estado de una partición | Actor por réplica | Líder por partición · primario/copia | Una líder por partición y época; un solo escritor por réplica | Un orden único sin consenso por registro; las escrituras de una partición van en serie | I-04 | [ADR-014](ADR-014-eleccion-de-lider-al-cercar.md) | Implementada |
| Confirmación y durabilidad | Espera a réplicas vivas | Réplicas sincronizadas · quórum · confirmación local | Confirmado cuando lo tienen todas las réplicas del ISR; `ACKS_ALL` espera al high watermark; mínimo de 2 réplicas sincronizadas por nodo (`--min-insync-replicas`); la líder pide sacar del ISR a una seguidora que lleva más de `--replica-lag-time-max` sin estar al día y readmitirla cuando alcanza el high watermark | Con f+1 réplicas en el ISR se toleran f caídas; una réplica lenta frena las confirmaciones como mucho ese plazo | I-03, AI-03 | [ADR-013](ADR-013-confirmacion-con-las-replicas-sincronizadas.md), [ADR-018](ADR-018-isr-dinamico.md) | Propuesta |
| Replicación de datos | Envío del líder (*push*) | *Pull* de seguidores · quórum · *push* | *Pull*: cada seguidora pide desde su LEO por `ReplicaFetch` y añade los lotes tal como están en disco (`record_batches`); la líder espera hasta 500 ms si no hay nada nuevo y anota `followerLEO` y `lastCaughtUp` | La seguidora marca el ritmo; se conservan offsets, épocas y CRC de cada lote; una seguidora lenta solo se retrasa a sí misma | I-03, AI-03 | [ADR-012](ADR-012-replicacion-por-pull-con-lotes.md), [ADR-015](ADR-015-copia-por-la-direccion-interna.md) | Propuesta |
| Visibilidad de lecturas | Lectura hasta el límite del líder | Límite de visibilidad · lectura de cualquier réplica | Los consumidores leen de la líder hasta el high watermark, el menor LEO del ISR | Nadie lee un registro que la caída de una réplica podría borrar; un registro tarda en verse lo que tardan en copiarlo | I-03, AI-04 | [ADR-013](ADR-013-confirmacion-con-las-replicas-sincronizadas.md) | Propuesta |
| Elección de líder y cercado | Promoción por el `Controller` | Elección entre sincronizadas con época · sin cercado | Al cercar un nodo, el controlador nombra a la primera réplica disponible del ISR con la época siguiente y saca al nodo de los ISR; sin nadie disponible en el ISR, la partición queda sin líder. `Produce` y `Fetch` llevan la época que leyó el cliente, y la líder rechaza las de otra | Ninguna réplica atrasada lidera; una partición puede quedar parada hasta que vuelva una réplica de su ISR | I-03, I-04, AI-01, AI-02 | [ADR-014](ADR-014-eleccion-de-lider-al-cercar.md), [ADR-017](ADR-017-epoca-de-lider-en-produce-y-fetch.md) | Propuesta |
| Reconciliación tras cambio de líder | Ninguna | Truncamiento por posición · por época | Antes de copiar de una líder nueva, la seguidora pregunta dónde termina su última época y trunca ahí; repite si no tiene la época que le responden | Lo que escribió sola una líder antigua desaparece y lo confirmado se conserva; una llamada más por cada líder que sigue | I-03, I-04, AI-05 | [ADR-021](ADR-021-truncamiento-por-epoca.md) | Propuesta |
| Consenso para metadatos | Actor `Controller` único | Biblioteca de Raft · servicio externo · Raft propio | Raft propio con pre-voto en `internal/raft`; grupo de cinco nodos | Consenso sin delegar operaciones distribuidas en dependencias; tolera dos caídas; la seguridad se verifica con pruebas propias | AI-06 | [ADR-004](ADR-004-raft-propio-para-los-metadatos.md), [ADR-005](ADR-005-cinco-nodos-en-el-grupo-de-metadatos.md) | Propuesta |
| Recuperación del log de metadatos | Sin log persistente | Recortar desde el primer error · reparar con las copias de los demás · detenerse ante la corrupción | Recortar solo la cola incompleta; con un registro completo inválido, no arrancar; identidad explícita por directorio; detenerse ante un error de escritura | Nunca se pierde en silencio una entrada confirmada; un nodo con el disco dañado necesita intervención | I-03, I-05, AI-06 | [ADR-006](ADR-006-recuperacion-del-log-de-metadatos.md) | Propuesta |
| Controlador de metadatos | Actor `Controller` único con estado en memoria | Dirección en un campo del contrato · sin dirección · sesiones replicadas | Dirección del controlador en el trailer `bitacora-controller`; servicio interno `Controller`; epoch = índice del registro; sesiones en memoria con gracia de 6 s; imagen reconstruida desde el log | Contrato sin cambios; el cliente sabe a dónde ir; un controlador nuevo tarda hasta 6 s más en cercar | RF-05, RNF-02, AI-06 | [ADR-007](ADR-007-direccion-del-controlador.md) | Propuesta |
| Creación de temas | Actor `Controller`: anillo fijo sobre los nodos configurados; `request_id` guardado con el tema | Reparto en la FSM o aleatorio · tabla de `request_id` con caducidad · `NOT_CONTROLLER` al cliente | Anillo calculado por el controlador sobre los nodos disponibles; `request_id` en la fila del tema; reenvío al controlador desde cualquier nodo; factor 4 por defecto en la CLI | Reintento seguro sin estado extra; contrato sin cambios; con cinco nodos, dos réplicas tras dos caídas | RF-01, RF-11, I-08 | [ADR-008](ADR-008-creacion-de-temas.md) | Propuesta |
| Descubrimiento del líder | Gateway único: todas las particiones en el mismo endpoint | Semillas con identificador · reenvío al líder en el servidor · dirección en cada partición | `GetMetadata` anuncia los nodos disponibles con su dirección (contrato 1.1); el cliente va al líder | El cliente llega al líder sin conocer de antemano el clúster; compatible con clientes 1.0 | RF-01, RF-05 | [ADR-010](ADR-010-nodos-en-getmetadata.md) | Propuesta |
| Disponibilidad de un tema recién creado | Las réplicas arrancan antes de responder a `CreateTopic` | `CreateTopic` síncrono hasta los líderes · espera en el líder · asíncrono con reintento del cliente | Asíncrono en los líderes: la partición responde `UNKNOWN_TOPIC_OR_PARTITION` o `NOT_LEADER` hasta que su líder la abre; el cliente y `contracttest/` reintentan o esperan | Sin mensajes nuevos entre nodos y como en Kafka; un cliente que no reintente puede ver un error justo después de crear el tema | RF-01, RF-02 | [ADR-011](ADR-011-creacion-de-temas-asincrona-en-los-lideres.md) | Propuesta |
| Reintentos y duplicados | Reintentos del runtime | Idempotencia de productor · identidad de petición · sin reintento | Productor idempotente: identidad de `InitProducerId` y secuencia por registro y partición; cada réplica recuerda los 5 últimos lotes de cada productor y la líder responde `DUPLICATE_SEQUENCE` con el offset original o `OUT_OF_ORDER_SEQUENCE`; el productor reintenta con la misma secuencia lo que no sabe si se escribió | Reintentar no duplica, tampoco tras un cambio de líder; una tabla que crece con los productores, no con los lotes | I-08, AI-11 | [ADR-019](ADR-019-productor-idempotente.md) | Propuesta |
| Coordinación de grupos y offsets | Actor `GroupCoordinator` | Coordinador en el líder de consenso · por hash · en el cliente | Coordina el controlador, con los grupos y su progreso en los metadatos; reconciliación incremental por latidos; épocas de grupo y de miembro | Ningún lector duplicado y sin detener las particiones que no cambian; exige estado por miembro y clientes que reconcilien | I-06, I-07, AI-07, AI-08 | [ADR-002](ADR-002-reconciliacion-incremental-de-grupos.md), [ADR-016](ADR-016-coordinador-en-el-controlador.md) | Propuesta |
| Nombres de tema y de grupo | Sin validar | Lista de caracteres permitidos · nombres como datos | `[a-zA-Z0-9._-]`, ni `.` ni `..`; 249 y 64 caracteres | Nombres utilizables en rutas sin riesgo de salir del directorio de datos | RNF-08 | [ADR-003](ADR-003-nombres-de-tema-y-de-grupo.md) | Propuesta |
| Partición por clave | No aplica | Hash de clave · explícita · sin clave | La que diga la aplicación; si no, el hash murmur2 de la clave; sin clave, una al azar por lote | Una clave conserva su orden mientras no cambie el número de particiones | AI-09 | — | Implementada |
| Formato de almacenamiento y recuperación | Archivo por réplica | Segmentos con integridad e índices · registro por archivo | Lote binario con CRC-32C, mismo formato en la red y en disco | Integridad de extremo a extremo; el servidor no decodifica los registros; un único formato para red y disco | I-05, AI-10 | [ADR-001](ADR-001-formato-de-lote-en-el-contrato.md) | Propuesta |
| Control de carga | Cola del actor | Colas acotadas y plazos · rechazo · créditos | Máximo de escrituras en espera por nodo (`--max-pending-writes`, 500); por encima, `Produce` responde `RESOURCE_EXHAUSTED` en el acto y sin escribir, y el cliente reintenta dentro de su presupuesto sin refrescar metadatos | La memoria y la latencia quedan acotadas cuando la copia se frena; el máximo es por nodo, así que una partición frenada puede quitar huecos a las demás | — | [ADR-020](ADR-020-limite-de-escrituras-en-espera.md) | Propuesta |
| Observabilidad | Dashboard de Ray | Logs estructurados con identificadores y métricas | Un log JSON por nodo, con petición, partición y época; contadores y posiciones por `Node.Status` | Se consulta sin servicios externos; no hay un panel ni series históricas | — | — | Implementada |
| Seguridad | Ninguna | Tokens por rol · TLS mutuo · tokens firmados · sin autenticación | Tokens opacos por principal y rol, guardados como hash SHA-256; token de clúster aparte para el rol `node`; autorización en interceptores con una tabla única; auditoría de rechazos y acciones administrativas | Ninguna llamada fuera de rol alcanza al servicio; clientes y nodos separados; los tokens viajan en claro (TLS queda como mejora) | RF-10, RNF-08, I-09 | [ADR-009](ADR-009-autenticacion-por-token.md) | Propuesta |

Los mecanismos que no se implementen se registran con una omisión justificada
en la misma tabla.

## Plantilla de ADR

Ver [`ADR-000-template.md`](ADR-000-template.md). Cada ADR cubre una decisión,
enumera alternativas serias con su razón de descarte, indica los cambios de
contexto que obligarían a revisarla y enlaza los experimentos que respaldan sus
supuestos.
