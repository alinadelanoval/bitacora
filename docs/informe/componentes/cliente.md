# Cliente

## Responsabilidad

Es la librería con la que las aplicaciones publican y leen. Encuentra a la líder
de cada partición, agrupa los mensajes en lotes, reintenta lo que se puede
reintentar y dice a la aplicación, para cada escritura, si está escrita, si no
lo está o si no se sabe. No guarda nada en disco ni decide qué está confirmado.

## Ubicación

Paquete `pkg/client`, dentro del proceso de la aplicación, fuera de los nodos.
Lo usan la herramienta de línea de órdenes y el generador de carga de la
campaña. Tiene tres piezas sobre una misma caché de metadatos: `Producer`,
`Consumer` y `GroupConsumer`.

## Entradas y salidas

| Pieza | Recibe de la aplicación | Devuelve |
|---|---|---|
| Productor | Mensajes con tema, clave opcional y valor | La partición y el offset, o el error |
| Consumidor | Las particiones que leer y desde dónde | Registros en orden de offset dentro de cada partición |
| Consumidor en grupo | El grupo y los temas | Registros de las particiones que le tocan; confirma su progreso |

## Estado

Todo está en memoria y se pierde con el proceso:

- la líder, su época y su dirección para cada partición, durante 5 minutos o
  hasta que un nodo responde que ya no son válidas;
- en el productor, los lotes abiertos y, con idempotencia, su
  [identidad y sus secuencias](productor.md);
- en el consumidor, la posición de cada partición. Con grupo, la que cuenta tras
  un reinicio es la confirmada, que guarda el coordinador.

## Dependencias y protocolo

Habla la API pública por gRPC, con una conexión por nodo. Solo necesita la
dirección de algún nodo para empezar: `GetMetadata` le da las demás. `Produce` y
`Fetch` van directamente a la líder y llevan su época; las llamadas de grupo
pueden ir a cualquier nodo, que las reenvía al
[coordinador](coordinador-de-grupos.md).

## Cómo decide

- **A qué partición va un mensaje.** A la que indique la aplicación. Si no, a la
  que da el hash de su clave, de modo que una misma clave va siempre a la misma
  partición mientras no cambie su número. Sin clave, a una elegida al azar que
  se mantiene hasta cerrar el lote.
- **Cuándo envía un lote.** Al llegar a 16 KiB o a los 5 ms de su primer mensaje.
  Hay como mucho un lote en curso por partición, así que los reintentos no
  alteran el orden.
- **Qué reintenta.** Depende de lo que se sabe del intento:

| Respuesta | Qué se sabe | Qué hace el productor |
|---|---|---|
| `NOT_LEADER`, `FENCED_LEADER_EPOCH`, `UNKNOWN_TOPIC_OR_PARTITION`, `NOT_ENOUGH_REPLICAS` | No se escribió | Pide metadatos y reintenta |
| `RESOURCE_EXHAUSTED` | No se escribió: el nodo está saturado | Reintenta tras esperar, en el mismo nodo |
| `REQUEST_TIMED_OUT` o conexión cortada | No se sabe | Con idempotencia, reintenta con la misma secuencia; sin ella, devuelve un resultado indeterminado |
| `DUPLICATE_SEQUENCE` | Lo escribió un intento anterior | Éxito, con el offset original |
| Otro código | No se escribirá | Devuelve el error |

- **Cuánto reintenta.** Espera entre intentos de 100 ms a 1 s, con una parte al
  azar, y como mucho 30 s por lote. Además, un presupuesto limita los
  reintentos al 10 % de los lotes nuevos, con diez de partida.
- **Cuándo confirma un consumidor en grupo.** Cada 5 s confirma lo que devolvió
  en la lectura anterior, y también antes de soltar una partición. La
  aplicación puede encargarse ella misma.

## Por qué este diseño

El productor distingue «no se escribió» de «no se sabe» porque confundirlos rompe
una garantía: tratar una duda como rechazo duplica, y tratarla como éxito
pierde. La aplicación recibe el resultado indeterminado como tal.

El presupuesto evita que un fallo multiplique la carga justo cuando el clúster
está peor. Su coste es que algunas escrituras acaban indeterminadas aunque un
reintento más habría bastado. Durante la caída de una líder, los intentos de más
no llegaron al 0,05 % de los lotes (EXP-038).

gRPC ofrece reintentos y balanceo propios, y no se usan: no sabe qué respuesta
permite repetir una escritura ni qué nodo lidera cada partición.

## Ante un fallo

- **Cae la líder de una partición.** El productor reintenta hasta que los
  metadatos dan otra. El consumidor hace lo mismo sin devolver error, y sigue en
  el mismo offset.
- **Un nodo está vivo, pero no contesta.** Las llamadas de grupo y la petición
  de identidad le dan como mucho la mitad del plazo, prueban el siguiente y
  después empiezan por el que respondió. Antes de este cambio, un nodo aislado
  hizo que se expulsara a un grupo entero (EXP-033); con él, el grupo no lo nota
  (EXP-041).
- **Un nodo aislado sigue dando metadatos viejos.** El cliente acepta la primera
  respuesta y puede insistir en la líder antigua hasta que se repara la red. Con
  `acks=all` no pierde nada, porque esa líder no puede confirmar, pero espera
  más de lo necesario. Está en los [límites](../6-limites-y-riesgos.md).
- **Cae un consumidor en grupo.** Otro miembro sigue desde lo último confirmado
  y relee lo que faltaba por confirmar: cada registro se entrega al menos una
  vez (EXP-040).
- **El coordinador expulsa al consumidor.** Deja todas sus particiones sin
  confirmar, vuelve a entrar y avisa a la aplicación.
