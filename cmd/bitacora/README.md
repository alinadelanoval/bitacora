# cmd/bitacora

Herramienta de operación del clúster.

```sh
bitacora cluster status --addr 127.0.0.1:7101
```

`cluster status` pregunta al nodo de `--addr`, en su puerto interno
(`--raft-addr` de `bitacorad`), por los nodos registrados, el controlador y el
término de Raft. Contesta con su propia copia de los metadatos, que puede ir
algo atrasada: la última línea dice qué nodo respondió y hasta qué índice del
log llega su copia.

```sh
bitacora topics create pedidos --partitions 6 --replication-factor 4 --addr 127.0.0.1:9101
bitacora topics list --addr 127.0.0.1:9101
bitacora topics describe pedidos --addr 127.0.0.1:9101
```

Las órdenes `topics` hablan con el servicio público `Admin` en la dirección
para clientes (`--addr` de `bitacorad`) de cualquier nodo; el nodo lleva
`CreateTopic` al controlador.

- `create` crea el tema con `--partitions` (1 por defecto) y
  `--replication-factor` (4 por defecto: con cinco nodos, quedan dos copias
  tras dos caídas cualesquiera). Envía un `request_id` aleatorio, o el de
  `--request-id`. Si la respuesta no llega, o el error es
  `ERROR_CODE_REQUEST_TIMED_OUT`, el tema pudo crearse o no: la orden muestra
  el identificador y repetirla con el mismo `--request-id` no crea un segundo tema.
- `list` muestra cada tema con su número de particiones y de réplicas.
- `describe` muestra, por partición, el líder, la época del líder, las
  réplicas y el ISR, tal como están en los metadatos. Debajo, una fila por
  réplica con lo que dice su propio nodo (`Node.Status`, por la dirección que
  anuncia `GetMetadata`): su rol, la época de líder con la que lo adoptó, la
  última época de su log, su LEO, su high watermark y, en la líder, el ISR con
  el que confirma. Si un nodo no responde o aún no ha abierto la réplica, su
  fila sale con `?` y una línea dice por qué.

`list` y `describe` responden con la imagen del nodo al que se pregunta, que
puede ir algo atrasada; la tabla de réplicas, con el estado de cada nodo en el
momento en que responde.

```sh
bitacora produce pedidos --addr 127.0.0.1:9101,127.0.0.1:9102
bitacora consume pedidos --group facturacion --addr 127.0.0.1:9101,127.0.0.1:9102
```

- `produce` publica cada línea de la entrada, espera a que la confirmen todas las
  réplicas sincronizadas y muestra su partición y su offset. `--key` pone la
  misma clave a todos los mensajes; con `--key-separator :`, la línea
  `ana: hola` tiene la clave `ana`. Con
  `--acks leader` basta con la líder, y con `--acks none` no se espera respuesta;
  ninguna de las dos garantiza que el mensaje sobreviva a una caída. Si algún mensaje queda sin confirmar, sigue
  con los demás y termina con el código 1. Necesita un token del rol `producer`.
- `consume` entra en el grupo y muestra lo que recibe, y qué particiones toma y
  deja, hasta Ctrl+C o hasta `--max N` mensajes. Un grupo nuevo empieza por el
  principio o, con `--latest`, por lo que llegue después. Al salir confirma su posición. Necesita un token del rol `consumer`.

Con varias direcciones en `--addr`, las dos funcionan aunque alguno de esos nodos
esté caído. Para probar en local, [`./bit write` y
`./bit read`](../../docs/pruebas-manuales.md) ponen las direcciones y el token.

```sh
bitacora group describe facturacion --addr 127.0.0.1:7101
```

`group describe` pregunta al nodo de `--addr`, en su puerto interno, por el
grupo tal como lo ve: sus miembros, con su época, sus temas, las particiones
que tienen y las que están dejando, y el progreso confirmado. Después pide a
la líder de cada partición su high watermark (`ListOffsets`, por la dirección
para clientes que anuncia el nodo) y muestra, por partición, quién la tiene,
lo confirmado, el high watermark y el retraso: el high watermark menos lo
confirmado, o todo lo visible si no hay nada confirmado. Si una líder no
responde, su high watermark sale como `?` y una línea dice por qué. Con
autenticación usa un token del rol `admin`.

```text
MIEMBRO  ÉPOCA  TEMAS    PARTICIONES          DEJANDO
m1       5      pedidos  pedidos-0            -
m2       4      pedidos  pedidos-1,pedidos-2  pedidos-2

TEMA     PARTICIÓN  MIEMBRO  CONFIRMADO  HW  RETRASO
pedidos  0          m1       10          15  5
pedidos  1          m2       -           8   8

época del grupo: 5 · respondió: n2 (imagen hasta el índice 40)
```

```sh
bitacora group reset facturacion --topic pedidos --to-earliest --dry-run --addr 127.0.0.1:7101
```

```text
TEMA     PARTICIÓN  ANTES  DESPUÉS  PRIMERO  HW  POR LEER
pedidos  0          15     0        0        15  15
pedidos  1          6      0        0        8   8

--dry-run: la posición de facturacion no ha cambiado
```

`group reset` cambia desde dónde volverá a leer un grupo, para procesar otra
vez lo ya leído o saltarse un tramo (RF-08). No modifica el log. Lleva una sola
de estas opciones:

| Opción | Posición nueva |
|---|---|
| `--to-earliest` | El primer registro que conserva la partición |
| `--to-latest` | El high watermark: solo lo que llegue después |
| `--to-offset N` | Ese offset |
| `--to-datetime 2026-12-29T10:00:00Z` | El primer registro desde esa fecha (RFC 3339); si no hay ninguno, el high watermark |
| `--shift-by N` | N registros después de la actual, o antes si es negativo |

Actúa sobre todas las particiones del tema, o solo sobre la de `--partition`.
Hay que elegir entre `--dry-run`, que muestra la tabla sin cambiar nada, y
`--execute`, que la muestra y cambia la posición; sin ninguna de las dos, la
orden no es válida. Así, olvidar una opción no cambia nada. Una posición fuera de lo que
se puede leer, del primer registro al high watermark, es un error: no se cambia
por la más cercana.

El grupo no puede tener consumidores activos
(`ERROR_CODE_GROUP_NOT_EMPTY`): seguirían leyendo desde su posición y su
siguiente confirmación desharía el cambio. Un consumidor detenido sin salir del
grupo cuenta como activo hasta que vence su sesión.

La posición actual se pide al nodo de `--addr`, en su puerto interno, y el
cambio se envía al servicio público `Admin` por la dirección para clientes que
anuncia el clúster. Ese nodo puede ir algo atrasado: si el consumidor acaba de
salir, conviene comprobar antes con `--dry-run` que ya no figura como activo.
Con autenticación usa un token del rol `admin`.

Código de salida: 0 si fue bien, 1 si el nodo no respondió o rechazó la orden
(el error del contrato se muestra, como `ERROR_CODE_TOPIC_ALREADY_EXISTS`) y 2
si la orden no es válida.

Una orden con un argumento de más o con un número fuera de rango no es válida y
no se envía: `--to-earliest 5 --dry-run` da un error en lugar de ignorar
`--dry-run`.

Las demás órdenes se añaden con sus historias; no se introducen operaciones no
documentadas.
