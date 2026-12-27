# Log de metadatos y su imagen

## Responsabilidad

Define qué comandos de metadatos existen, los aplica en orden sobre una imagen
del clúster y ofrece a los demás componentes una forma de leer esa imagen y de
proponer cambios. Todos los nodos aplican el mismo log y obtienen la misma
imagen.

## Ubicación

Paquete `internal/metadata`, en el proceso `bitacorad` de cada nodo, encima de
`internal/raft`.

## Entradas y salidas

- **Entradas:** las entradas confirmadas que entrega Raft; las propuestas del
  controlador y del coordinador de grupos mediante `Propose`.
- **Salidas:** `Current()`, la imagen aplicada en este nodo; `Watch()`, un aviso
  cada vez que cambia; `IsController()`, si este nodo es el controlador activo.

Los comandos son `RegisterBroker`, `FenceBroker`, `UnfenceBroker`, `Barrier`,
`CreateTopic`, `LeaderChange`, `IsrChange`, `AllocateProducerID`, `GroupChange`,
`CommitOffsets` y `ResetOffsets`. Cada uno se guarda como un sobre JSON con su
tipo y su versión, y un nodo que encuentra un tipo o una versión desconocidos se
detiene en lugar de aplicar mal el resto del log.

## Estado

La imagen contiene los nodos registrados con su dirección, su época y si están
cercados; los temas con sus particiones (réplicas, ISR, líder, época de líder y
época de partición); el siguiente identificador de productor; y los grupos con
su membresía y sus offsets confirmados. Es inmutable: cada comando produce una
imagen nueva que comparte lo que no cambió, de modo que un lector puede
conservarla sin bloqueos. Vive solo en memoria y se reconstruye al arrancar
aplicando el log desde el principio.

## Dependencias y protocolo

Depende de Raft para el orden y la durabilidad. El controlador y el coordinador
la escriben; el gestor de réplicas, el servidor y `GetMetadata` la leen.

## Cómo decide

La máquina de estados no toma decisiones de política: comprueba que cada
comando sea válido sobre la imagen actual y lo rechaza si no lo es. Así un
cambio decidido sobre un estado antiguo no se aplica:

- `LeaderChange` e `IsrChange` llevan las épocas sobre las que se decidieron;
  si ya no son las actuales, se rechazan (`ErrStaleLeaderEpoch`).
- `GroupChange`, `CommitOffsets` y `ResetOffsets` llevan la revisión del grupo.
- `CreateTopic` lleva el `request_id` del cliente: repetirlo no crea otro tema.

Un nodo es el controlador activo cuando es el líder del término en curso y ya ha
aplicado una barrera propuesta en ese término, es decir, cuando su imagen
incluye todo lo confirmado por los líderes anteriores.

## Por qué este diseño

Guardar comandos en lugar de una tabla que se modifica permite que cualquier
nodo reconstruya el estado exacto y que el estado de un controlador nuevo sea el
del anterior. El efecto de una petición y su deduplicación viajan en la misma
entrada, así que sobreviven juntos a reinicios y cambios de controlador
([ADR-008](../../decisions/ADR-008-creacion-de-temas.md)). El límite aceptado es
que el log crece sin compactarse: cien mil confirmaciones de offsets ocupan unos
20 MB y tardan unos 0,6 s en aplicarse al arrancar.

## Ante un fallo

- **Este nodo se queda atrás:** `Current()` devuelve una imagen anterior a la
  del controlador; quien la usa para decidir lo sabe, y el controlador nunca
  decide con una imagen que no incluya lo confirmado.
- **Cambia el controlador:** el nuevo solo actúa tras aplicar su barrera, y
  continúa con la misma imagen.
- **Entrada que no sabe aplicar:** la máquina de estados se detiene (`Failed`)
  para no divergir de los demás nodos.
