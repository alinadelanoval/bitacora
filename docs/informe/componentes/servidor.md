# Servidor: Produce, Fetch y administración

## Responsabilidad

Atiende la API pública en cada nodo: escribe y lee en las particiones que lidera
ese nodo, da los metadatos, y lleva al controlador lo que le toca a él
(crear temas, identidades de productor y operaciones de grupo). Valida cada
petición y traduce cada error a un código del contrato. No decide cuándo un lote
está confirmado, ni quién lidera, ni el reparto de un grupo.

## Ubicación

Paquete `internal/server`, en el proceso `bitacorad` de cada nodo, en la
dirección para clientes. Los servicios son los del contrato (`Log`, `Admin` y
`Groups`) y, en la dirección interna, el servicio de estado del nodo y el que
atiende las operaciones de grupo reenviadas
([ADR-016](../../decisions/ADR-016-coordinador-en-el-controlador.md)).

## Entradas y salidas

| Llamada | Qué hace |
|---|---|
| `Produce` | Escribe un lote en la réplica líder local y responde según `acks`: con `acks=0`, al validar el lote; con `acks=1`, al escribirlo; con `acks=all`, cuando el high watermark lo cubre. Devuelve el offset del primer registro |
| `Fetch` | Lee desde un offset hasta el high watermark. Si no hay nada nuevo, espera hasta `max_wait_ms` a que suba |
| `ListOffsets` | El primer offset disponible, el high watermark o el primero con una marca de tiempo igual o posterior |
| `GetMetadata` | La imagen de los metadatos de este nodo: líder, época, réplicas e ISR de cada partición, y los nodos disponibles con su dirección ([ADR-010](../../decisions/ADR-010-nodos-en-getmetadata.md)) |
| `CreateTopic`, `InitProducerId`, `ResetGroupOffsets` y las de `Groups` | Las reenvía al controlador por la dirección interna y devuelve su respuesta |

Cada llamada deja una línea de log con un `request_id`, que vuelve al cliente en
la cabecera de la respuesta, y con el tema, la partición y la duración.

## Estado

Casi ninguno. Las particiones son de la replicación, y los metadatos, de la
imagen. El servidor solo lleva dos contadores del nodo: las escrituras en
espera y las rechazadas por sobrecarga.

## Dependencias y protocolo

- **Réplicas locales:** pide al gestor de réplicas la réplica líder de cada
  partición. Si este nodo no la lidera, el gestor responde `NOT_LEADER`.
- **Imagen de los metadatos:** para `GetMetadata`.
- **Controlador:** las llamadas que reenvía van al controlador activo, que el
  nodo conoce por Raft. Si el controlador cambia a mitad, el reenvío se repite
  con el nuevo, dentro de un plazo de 10 s.

## Cómo decide

Antes de escribir, `Produce` comprueba en este orden, y si falla algo no escribe
nada:

1. **Hay sitio en el nodo.** Si el nodo ya tiene `--max-pending-writes`
   escrituras en espera (500), responde en el acto el estado
   `RESOURCE_EXHAUSTED`
   ([ADR-020](../../decisions/ADR-020-limite-de-escrituras-en-espera.md)).
2. **La forma de la petición.** Partición, `acks` y `timeout_ms` presentes y
   válidos; si no, `INVALID_REQUEST`.
3. **Es la líder, con la época de la petición.** Si no lidera la partición,
   `NOT_LEADER`. Si la época que trae el productor es menor que la suya,
   `FENCED_LEADER_EPOCH`, y si es mayor, `NOT_LEADER`
   ([ADR-017](../../decisions/ADR-017-epoca-de-lider-en-produce-y-fetch.md)).
4. **Con `acks=all`, hay réplicas suficientes.** Si el ISR tiene menos de
   `--min-insync-replicas` (2), `NOT_ENOUGH_REPLICAS`.
5. **Al escribir, el lote es válido y no es un reintento.** El almacenamiento
   comprueba longitud, versión y CRC (`CORRUPT_MESSAGE`). Si el lote trae
   identidad de productor, comprueba también su secuencia: un reintento de uno
   de los cinco últimos recibe `DUPLICATE_SEQUENCE` con el offset original, y
   una secuencia que no es la siguiente, `OUT_OF_ORDER_SEQUENCE`.

Si el lote no se confirma dentro de `timeout_ms`, o la réplica deja de ser
líder mientras espera, responde `REQUEST_TIMED_OUT`: el lote está escrito en su
log y puede acabar confirmado o no. El resultado es indeterminado, no un
rechazo.

`Fetch` hace las mismas comprobaciones de líder y época, y responde
`OFFSET_OUT_OF_RANGE` a un offset que no está en el log.

## Por qué este diseño

Cualquier nodo acepta cualquier llamada que no sea de datos y la lleva al
controlador. Así el cliente no necesita saber dónde está el controlador, y un
cambio de controlador no le llega como error. Las de datos, en cambio, no se
reenvían: van a la líder, que el cliente conoce por los metadatos. Reenviarlas
haría pasar todo el volumen por dos nodos.

El límite de escrituras en espera es por nodo, no por conexión. Cada escritura
en espera retiene su lote en memoria y, con `acks=all`, espera a las
seguidoras. Si la copia se frena, sin límite se acumularían sin fin. El límite
de gRPC es por conexión y no protege de muchos clientes
([ADR-020](../../decisions/ADR-020-limite-de-escrituras-en-espera.md)).

## Ante un fallo

- **Cae este nodo.** Sus llamadas en curso no reciben respuesta y el cliente
  obtiene un error del canal; una escritura en curso queda indeterminada.
- **Este nodo deja de ser líder a mitad de una escritura.** `REQUEST_TIMED_OUT`,
  indeterminado.
- **No hay controlador.** Las llamadas reenviadas esperan a que se elija uno, y
  si no lo hay en 10 s responden `Unavailable`. `Produce` y `Fetch` no dependen
  del controlador y siguen funcionando con la última imagen.
- **El nodo se satura.** `RESOURCE_EXHAUSTED` sin escribir. En la campaña, con
  128 escritores y un límite de 50, se rechazó menos del 1 % y las demás
  mantuvieron 24 000 escrituras por segundo (EXP-037).
- **Un nodo aislado del controlador.** Sigue respondiendo con su imagen, que ya
  no está al día: se anuncia como líder de lo que lideraba. No puede confirmar
  nada con `acks=all`, porque su ISR está al otro lado (EXP-035); con `acks=1`
  sí responde, y esas escrituras pueden perderse. Las llamadas que reenvía
  esperan hasta 10 s y fallan.
