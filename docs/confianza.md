# Modelo de confianza de Bitácora

Este documento dice quién puede hablar con un nodo de Bitácora, qué puede
hacer cada uno, dónde se comprueba y qué queda fuera de la protección. La
decisión técnica y sus alternativas están en
[ADR-009](decisions/ADR-009-autenticacion-por-token.md); el comportamiento
observable, en [`contract.md`](contract.md), «Administración y autenticación».

## Actores

| Actor | Qué hace | Credencial |
|---|---|---|
| Productor | Publica registros en las particiones de un tema. | Token de cliente con el rol `producer` |
| Consumidor | Lee particiones, busca offsets y opera con grupos de consumidores. | Token de cliente con el rol `consumer` |
| Administradora | Crea temas, consulta metadatos y el estado del clúster, y reinicia offsets de grupos vacíos. Usa la CLI. | Token de cliente con el rol `admin` |
| Nodo `bitacorad` | Forma parte del grupo Raft de metadatos, se registra en el controlador, le reenvía peticiones y replica particiones. | Token de clúster, con el rol `node` |
| Operadora del despliegue | Arranca los nodos y reparte los tokens. Es quien escribe el archivo de tokens y el token de clúster. | Acceso a la máquina; no habla con la API |

Cada token identifica a un **principal**: un nombre, que aparece en la
auditoría, y un único rol. Ningún rol concede las capacidades de otro: un
administrador no publica, un productor no crea temas y un nodo no usa la API
pública.

## Fronteras de confianza

Hay tres fronteras, y en cada una se decide algo distinto.

1. **Cliente → nodo** (la dirección para clientes, `--addr`). Aquí llegan
   peticiones de procesos que no controlamos. Cada llamada debe traer un token
   de cliente válido y su rol debe permitir la operación.
2. **Nodo → nodo** (la dirección interna, `--raft-addr`: Raft, el controlador
   y la replicación). Aquí solo se acepta el token de clúster. Es distinto de
   todos los tokens de cliente, de modo que un cliente, aunque sea
   administrador, no puede votar en Raft, registrarse como nodo ni pedir datos
   de replicación.
3. **Proceso → máquina** (el directorio de datos, el archivo de tokens y el
   token de clúster). Bitácora confía en el sistema operativo: quien puede leer
   o escribir esos archivos puede todo. Deben tener permisos solo para el
   usuario que ejecuta el nodo; protegerlos es tarea del despliegue.

## Qué se protege

El **estado protegido** es el que una llamada puede cambiar o revelar: los
registros de cada partición, los metadatos del clúster (temas, particiones,
nodos y líderes) y el progreso confirmado de los grupos de consumidores.

Sobre ese estado, el sistema garantiza:

- **Toda RPC está autenticada.** Una llamada sin token, con un token mal
  formado o con uno que no corresponde a ningún principal se rechaza.
- **La autorización va antes de la operación.** Una llamada fuera de rol no
  llega al servicio: no escribe, no lee y no cambia metadatos. En la API
  pública la respuesta es `ERROR_CODE_PERMISSION_DENIED`; en los servicios
  internos sin ese campo, el estado gRPC `PermissionDenied`.
- **Los secretos no salen del proceso.** Los tokens se guardan como su hash
  SHA-256, nunca en claro, y ni el token ni su hash aparecen en los logs ni en
  los mensajes de error.
- **Queda rastro.** Cada rechazo deja un evento de auditoría con el
  principal (si se pudo identificar), su rol, la operación, el motivo, la
  dirección de origen y el identificador de la petición. Cada acción
  administrativa que cambia el estado (crear un tema, reiniciar offsets,
  cambiar el líder de una partición) deja
  también un evento, con su resultado, aunque se permita.
- **La comparación no da pistas.** El hash del token presentado se compara
  con todos los guardados en tiempo constante, sin detenerse en el primero que
  coincide: el tiempo de respuesta no dice cuánto se parece un token a uno
  válido.

## Dónde se impone

En un único punto por proceso: los interceptores gRPC del servidor, uno para
llamadas unarias y otro para streams, que se ejecutan antes que cualquier
servicio. Leen el metadato `authorization: Bearer <token>`, lo resuelven en su
principal y consultan la tabla de permisos. Esa tabla, rol → RPC permitidas,
está en un solo sitio del código (`internal/auth/policy.go`), y una prueba
recorre todos los métodos de todos los servicios para que ninguno nuevo quede
sin decidir. Lo que no está en la tabla está prohibido para todos.

| Rol | RPC permitidas |
|---|---|
| `producer` | `Produce`, `InitProducerId`, `GetMetadata` |
| `consumer` | `Fetch`, `ListOffsets`, el servicio `Groups` entero, `GetMetadata` |
| `admin` | `GetMetadata`, `CreateTopic`, `ResetGroupOffsets`, `ListOffsets`, las consultas de estado del clúster, de un nodo y de un grupo, y el cambio de líder de una partición |
| `node` | Los servicios internos `Raft`, `Controller`, `GroupCoordinator` y `Replication` |

`GetMetadata` es de todos los roles de cliente porque un productor y un
consumidor lo necesitan para encontrar a la líder de cada partición; solo
lee metadatos que no son secretos. `ListOffsets` es también del rol `admin`:
da posiciones de una partición (su principio, su high watermark o el offset
de una hora), no sus registros, y la CLI lo necesita para mostrar el retraso
de un grupo. Leer los registros (`Fetch`) sigue siendo solo del rol
`consumer`.

## Despliegue

Cada nodo arranca con dos archivos: el de los tokens de los clientes, con el
hash de cada uno, y el del token de clúster, que debe ser legible solo por el
usuario que ejecuta el nodo; si no lo es, el nodo se niega a arrancar. Todos
los nodos de un clúster usan los mismos dos archivos. Los clientes y la CLI
envían su token en cada llamada; la CLI lo toma de la variable
`BITACORA_TOKEN` para que no quede en el historial del intérprete de órdenes.

Un nodo arrancado sin esos archivos no autentica a nadie: es el perfil
básico del contrato, útil para desarrollo, y el nodo lo avisa en su log al
arrancar. Un nodo con un token de clúster distinto del de los demás no entra
en el grupo: sus llamadas se rechazan y los demás lo dan por caído.

## Repetición de una petición capturada

Un token es una credencial al portador: quien lo tenga puede usarlo. Por eso
la autenticación, por sí sola, **no impide** que alguien reenvíe una petición
válida capturada con su token (escenario F21). Lo que evita que una
repetición tenga efecto es la propia operación:

- `CreateTopic` y `ResetGroupOffsets` llevan un `request_id`; repetir una
  petición con el mismo identificador no crea un segundo tema ni aplica dos
  veces el cambio.
- `Produce` con identidad de productor (perfil completo) se deduplica por la
  identidad y la secuencia del lote. La líder recuerda los cinco últimos lotes
  de cada productor en cada partición. Un reenvío de uno de ellos no se
  escribe: recibe `DUPLICATE_SEQUENCE` con el offset original. Uno más antiguo
  se rechaza con `OUT_OF_ORDER_SEQUENCE`, y tampoco se escribe.
- Un `Produce` sin identidad de productor sí escribe una copia más con cada
  reenvío, como permite el contrato para los lotes sin identidad.

[El experimento de la réplica autenticada](../evidence/phase-2-native/EXP-039-f21-replica-autenticada/record.md)
lo comprueba con un segundo cliente que tiene el token de productor y reenvía
cada petición cinco veces. Con identidad, ninguno de los 500 reenvíos de sus
cinco ejecuciones se escribió; sin ella, se escribieron todos.

## Qué queda fuera

- **Cifrado en tránsito (TLS).** Los tokens viajan en claro por la red. Quien
  pueda observar el tráfico entre un cliente y un nodo, o entre nodos, puede
  leer un token y usarlo. El modelo de despliegue es una red local de
  confianza; TLS mutuo es la mejora natural y no cambia la autorización.
- **Nodos bizantinos.** Un nodo con el token de clúster puede hacer todo lo
  que hace un nodo, incluido votar y proponer en Raft. Un nodo que mienta,
  como en Kafka y en Raft, está fuera del modelo de fallos.
- **Gestión de identidades.** No hay altas, bajas, caducidad ni rotación de
  tokens en caliente: cambiar el archivo exige reiniciar el nodo. Tampoco hay
  permisos por tema (ACL); un rol vale para todos los temas.
- **Denegación de servicio.** Un cliente sin token puede seguir consumiendo
  conexiones y CPU del nodo, aunque sus llamadas se rechacen.
- **Compromiso de la máquina.** Quien tenga acceso al disco de un nodo tiene
  sus datos, su token de clúster y su archivo de tokens.

## Supuestos

- Los tokens son cadenas aleatorias largas (al menos 128 bits de entropía),
  no contraseñas elegidas por personas. Por eso basta un hash SHA-256 sin sal:
  con esa entropía no hay diccionario que probar, y un hash lento como bcrypt
  solo encarecería cada llamada.
- Todos los nodos de un clúster comparten el mismo token de clúster y el mismo
  archivo de tokens de cliente.

## Cómo se comprueba

- Pruebas de `internal/auth`: la tabla de permisos frente al contrato y frente
  a todos los métodos de los protos; la carga de tokens, que rechaza el
  archivo entero ante cualquier error; y los interceptores sobre un servidor
  gRPC real, con servicios que cuentan sus llamadas para demostrar que una
  llamada rechazada no los alcanza.
- Pruebas con cinco procesos `bitacorad` reales (`tests/faults`): con
  tokens, el grupo se forma y los nodos se registran; un administrador crea
  un tema desde un nodo que no es el controlador y los demás roles, o una
  llamada sin token, reciben `PERMISSION_DENIED` sin que el tema aparezca en
  ningún nodo; los puertos internos rechazan las credenciales de cliente; y un
  nodo con otro token de clúster queda fuera mientras los demás siguen.
- El experimento de F20
  ([EXP-006](../evidence/phase-2-native/EXP-006-f20-operacion-no-autorizada/record.md)),
  contra cinco nodos reales: de 1 200 intentos con un token de consumidor, sin
  token o con un token inventado, los 1 200 recibieron `PERMISSION_DENIED`; el
  estado no cambió en ningún nodo, cada intento dejó un evento de auditoría en
  el nodo que lo recibió, ningún log ni respuesta contenía un token, y el
  tráfico autorizado siguió sin errores. Rechazar costó 0,26 ms de mediana.
- La comprobación 10 de `contracttest/`, con `make contract-native-auth` contra
  cinco nodos: cada operación pública, llamada sin token, con un token mal
  formado o desconocido, o con un rol que no le corresponde, recibe
  `PERMISSION_DENIED` sin escribir, sin entregar datos y sin cambiar temas ni
  grupos. La suite entera se ejecuta además con el token del rol de cada
  operación, y al terminar ni los logs de los nodos ni la salida de la suite
  contienen un token o su hash.
