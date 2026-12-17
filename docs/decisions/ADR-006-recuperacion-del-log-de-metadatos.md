# ADR-006: recuperación del log de metadatos y arranque sin estado

- **Estado:** propuesta
- **Fecha:** 2026-12-14
- **Responsables:** equipo de Bitácora
- **Requisitos / historias relacionados:** I-03, I-05, AI-06, BIT-05

## Contexto

El log del grupo de metadatos se guarda en un único archivo de solo añadir
(`raft-log`). Cada registro lleva su longitud y un CRC-32C, y cada escritura se
sincroniza antes de responder a `AppendEntries` y antes de contar la entrada
para la mayoría. El término y el voto se guardan aparte, en `raft-state.json`,
sustituido de forma atómica.

Al arrancar, un nodo puede encontrar dos clases de registros inválidos. Un
último registro incompleto solo puede dejarlo una caída durante la escritura,
y esa escritura nunca se dio por terminada: ninguna respuesta dependió de
ella. Un registro completo que no supera su CRC, en cambio, puede ser una
entrada ya confirmada que se dañó en el almacenamiento. Si el nodo lo descarta
y después forma mayoría con nodos atrasados, la entrada confirmada desaparece
sin que nadie lo note. Un último registro completo con el CRC incorrecto no se
puede atribuir con certeza a ninguna de las dos causas.

Además, un nodo que ha perdido su directorio de estado arranca con el término
0, sin voto y con el log vacío, igual que uno nuevo. Con su identidad antigua
podría votar dos veces en un término o completar una mayoría sin tener
entradas confirmadas. El grupo tiene una composición fija de cinco nodos
([ADR-005](ADR-005-cinco-nodos-en-el-grupo-de-metadatos.md)), así que no puede
reincorporarlo con otra identidad.

## Decisión

1. Al abrir el log, un último registro incompleto, o un final del archivo
   relleno de ceros, se descarta recortando el archivo en el inicio de ese
   registro y sincronizando el recorte.
2. Cualquier otro registro inválido impide abrir el log: CRC que no coincide,
   longitud imposible, índice que no sigue al anterior o término menor que el
   anterior. También el último registro completo con el CRC incorrecto. El
   error indica el archivo, el índice esperado y el byte donde empieza el
   registro, y el archivo no se modifica.
3. Cada directorio de estado contiene `node.json`, con el identificador del
   nodo y el del grupo. Solo se crea con una inicialización explícita, y nunca
   sobre un directorio que ya tenga log o estado. Sin ese archivo, o con una
   identidad distinta de la configurada, el nodo no arranca.
4. Un error al escribir o sincronizar el log o el estado durante la ejecución
   detiene el nodo. El mensaje en curso recibe el error y no se responde
   `success` por nada que no esté en disco.

## Alternativas consideradas

- **Recortar desde el primer registro inválido, sea cual sea.** El nodo
  siempre arranca, pero puede perder en silencio entradas confirmadas.
- **Reparar los registros dañados con las copias de los demás nodos.** Es
  seguro y no pierde disponibilidad, pero exige un protocolo adicional entre
  nodos y un tratamiento propio del líder con entradas dañadas. Es la
  evolución natural si la disponibilidad lo exige.
- **Arrancar con el estado vacío cuando falta el directorio.** Permite votar
  dos veces en un término y deshacer una mayoría confirmada.
- **Reintentar una sincronización fallida.** En Linux, una segunda llamada a
  `fsync` puede devolver éxito aunque los datos del primer intento se hayan
  descartado.

## Consecuencias y límites

- Un nodo con el almacenamiento dañado queda fuera del grupo hasta una
  intervención manual. El grupo de cinco sigue funcionando con cuatro y
  tolera una caída más.
- Para reincorporar un nodo cuyo almacenamiento se ha perdido o dañado, se
  vacía su directorio y se inicializa de nuevo. Es seguro solo si los demás
  nodos conservan una mayoría con todas las entradas confirmadas; con el
  grupo fijo no hay otra forma segura de devolverle su identidad.
- El último registro completo con CRC incorrecto se trata como corrupción
  aunque pudiera deberse a una caída: el coste es una intervención, nunca una
  pérdida.
- La decisión deja de valer si se admiten cambios de composición del grupo
  (un nodo sin estado podría volver con otra identidad) o si se añade una
  recuperación basada en las copias de los demás nodos.

## Verificación

- `internal/raft/filelog_test.go`: el último registro cortado en cada byte se
  recupera; un CRC incorrecto en un registro intermedio o en el último, un
  hueco de índice, un término que baja o ceros seguidos de datos devuelven
  `ErrCorrupt` sin modificar el archivo.
- `internal/raft/storage_test.go`: un directorio sin identidad no arranca sin
  inicialización; una identidad ajena se rechaza; un error de escritura del
  log detiene el nodo con `ErrStorage`; un nodo reiniciado recupera su log y
  vuelve a aplicar lo confirmado.
- `tests/faults/raft_test.go` y [EXP-005](../../evidence/phase-2-native/EXP-005-raft-processes/record.md):
  cinco procesos `bitacorad` reales; matar al líder, a dos nodos o a los
  cinco con `SIGKILL` y reiniciarlos no pierde ningún comando confirmado, y
  un directorio vacío sin inicialización no arranca.

## Trazabilidad

- Código: `internal/raft/filelog.go`, `internal/raft/identity.go`,
  `internal/raft/node.go`.
- Requisitos: I-03, I-05; propiedad AI-06.
