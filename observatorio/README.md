# Observatorio (rama temporal, no se integra)

Una web para **ver por dentro el prototipo Ray mientras funciona** y provocarle
fallos con un botón. No modifica `prototype/`: lee el estado con los métodos de
lectura que ya tienen los actores y con los archivos de la carpeta de datos, y
actúa como lo haría un cliente (gRPC) o un operador (señales a procesos).

```sh
source .venv/bin/activate
make proto                       # stubs gRPC, si no están
python -m observatorio           # http://127.0.0.1:8090  (Ctrl+C lo apaga todo)
python -m observatorio --slow    # plazo de replicación de 10 min, para depurar
```

Desde Windows se abre igual, en `http://127.0.0.1:8090` (WSL reenvía el puerto).
Cada arranque usa una carpeta de datos nueva en `evidence/local/observatorio/`
(ignorada por Git): ahí quedan `gateway.log`, `controller.json`,
`events.ndjson`, los archivos de réplica y los de grupos.

## Qué se ve

- **Procesos de control**: gateway, `Controller` y los tres coordinadores, con
  PID y estado (viva, pausada, muerta, no creado). Un coordinador solo existe
  cuando un grupo le toca.
- **Temas → particiones → réplicas**: papel (líder / seguidora), LEO, HW, PID,
  estado del proceso y si está en el ISR (borde punteado = fuera). La líder que
  dice el `Controller` y la que se cree líder pueden no coincidir un momento:
  eso también es información.
- **Productores** de la web: enviadas, `ok`, `fail`, `indeterminate`, último
  offset y latencia. Nunca reintentan: cada registro tiene un valor nuevo.
- **Consumidores** de la web: grupo, época, particiones que tienen, pendientes,
  posición por partición y leídos. Siguen el contrato: latidos con su época,
  confirman antes de soltar una partición.
- **Grupos**, tal como los guarda el coordinador en disco.
- **Línea de tiempo**: tus acciones (*tú*), lo que hacen los clientes, los
  cambios que observa la web (*observado*) y los eventos que escribe el propio
  prototipo (*prototipo*: `leader_change`, `isr_change`, `member_joined`…).

**Acciones**: **caída, pausa y reanudación de un nodo lógico entero** (todos sus procesos a la vez; ver `ESCALA.md`); **Reset** (para los clientes, elimina todos los actores y empieza con una carpeta de datos nueva, `run-2`, `run-3`…; las anteriores se conservan); crear tema; lanzar productores y consumidores; pausar, reanudar,
parar o hacer caer un cliente («caída» = deja de latir sin avisar); `kill -9`,
pausar (`SIGSTOP`) y reanudar (`SIGCONT`) cualquier réplica, el `Controller`, un
coordinador o el gateway; relanzar el gateway.

**El observador también afecta.** Leer `status()` mete una llamada en la cola
de la réplica; por eso hay como mucho una consulta pendiente por actor, no se
consulta a un proceso pausado y lo que tarda más de 0,4 s sale «sin
respuesta». Matar o pausar desde la web son fallos reales: haz las pruebas con
datos que no te importen.

## Depurar con breakpoints

1. **La lógica, sin Ray** (por aquí se empieza). `PartitionReplica`,
   `Controller` y `GroupCoordinator` son clases normales; Ray solo las envuelve.
   Las pruebas de `test_partition_replica.py`, `test_replication.py` y
   `test_group_coordinator.py` las usan directamente. En VS Code, un breakpoint
   en `append`, `replicate` o `heartbeat` y *Debug Test* sobre una prueba: un
   solo proceso, paso a paso, sin prisas.
2. **El gateway** es un proceso normal: lánzalo con el depurador
   (`python -m prototype.gateway --listen 127.0.0.1:9091`) y pon breakpoints en
   `prototype/gateway/server.py`.
3. **Dentro de un actor** (otro proceso): pon `breakpoint()` en el método,
   arranca con `RAY_DEBUG=legacy python -m observatorio --slow` y, en otra
   terminal, `source .venv/bin/activate && RAY_AUTH_MODE=token ray debug` para
   entrar en el pdb del actor. *No lo he probado en esta máquina.*

**Un breakpoint es un fallo para los demás.** Una líder parada más de 2 s hace
que el gateway avise al `Controller` y que se promueva otra; una seguidora
parada sale del ISR. Para estudiar la lógica usa `--slow` y un `timeout_ms`
grande; o úsalo a propósito: un breakpoint en la líder es el escenario B4.

## Cómo se prueba un sistema distribuido

1. **Propiedades, no respuestas**: ¿se perdió algo confirmado?, ¿hay dos
   dueños?, ¿un offset con dos valores? (I-01 a I-09).
2. **Lo que vio el cliente contra el estado final**: historial + Checker
   (`tools/checker`).
3. **Un fallo cada vez, luego combinaciones.**
4. **Predicción antes de ejecutar**: si no sabes qué esperar, no sabes si salió bien.
5. **Repetir**: el orden de los eventos cambia; una ejecución verde no prueba nada.
6. **Seguridad frente a vivacidad**: «nunca pasa algo malo» frente a «al final pasa algo bueno, y en cuánto tiempo».
7. **Medir la recuperación**, no solo comprobar que ocurre.

## Lista de pruebas por flujo

«Auto» = ya existe una prueba automática; las ❌ son las que esta web permite hacer a mano.

| | Acción | Qué debe pasar | Prop. | Auto |
|---|---|---|---|---|
| A1 | Crear tema de 3 particiones, RF=3 | Réplicas en anillo; líderes repartidos | — | ✅ |
| A2 | Produce y Fetch con `acks=all` | Offsets contiguos; HW = LEO en las 3 | I-02, I-03 | ✅ |
| A3 | 3 productores en la misma partición | Un solo orden total | I-02 | ✅ EXP-001 |
| A4 | Igual con `acks=leader` | Responde antes; el HW avanza con la siguiente llamada (L-08) | — | parcial |
| A5 | `acks=none` | Offset `-1`; el dato aparece después | — | ✅ |
| A6 | Fetch al final con `max_wait_ms` | Espera; si llega un dato, lo devuelve | — | ✅ |
| B1 | `kill -9` a una seguidora | Sale del ISR en ~2 s; se sigue confirmando; vuelve al ponerse al día | I-03 | parcial |
| B2 | `kill -9` a la líder | ~2 s sin `ok`; escrituras en curso `indeterminate`; promoción | I-03, I-04 | ✅ EXP-002 |
| B3 | Pausar una seguidora y reanudarla | Sale del ISR si hay escrituras; **si no hay tráfico, nadie lo nota** (L-06) | I-03 | ❌ |
| B4 | Pausar la líder 10 s y reanudarla | **No hay promoción**: el gateway solo avisa al `Controller` si la líder muere o contesta `NotLeader`, no si tarda; la partición queda sin escrituras toda la pausa. Al reanudarla sigue siendo líder | I-04, disponibilidad | ❌ |
| B5 | Pausar las 2 seguidoras (matarlas no sirve: Ray las reinicia en ~1 s) | El ISR baja a la líder sola y `acks=all` se confirma con una única copia (sin mínimo de ISR) | I-03 | ❌ |
| B6 | Matar las 3 réplicas | Sin líder hasta que Ray las reinicia y el `Controller` elige | I-03 | ❌ |
| B7 | Matar una seguidora mientras se replica | Ninguna confirmación falsa | I-03 | parcial |
| C1 | `kill -9` al `Controller` | Ray lo reinicia; recuerda los temas | — | ✅ |
| C2 | Pausar el `Controller` y matar la líder | Nadie promueve hasta reanudarlo | I-04 | ❌ |
| C3 | `kill -9` al gateway y relanzarlo | Sin servicio (L-13); los actores siguen; luego continúa | — | ❌ |
| C4 | `CreateTopic` repetido | Idempotente / `TOPIC_ALREADY_EXISTS` | — | ✅ |
| D1 | Un consumidor | Recibe todas las particiones | I-07 | ✅ |
| D2 | Entra un segundo consumidor | Uno suelta antes de que el otro reciba: nunca dos dueños | I-07 | ✅ |
| D3 | Un consumidor sale | El reparto vuelve | I-07 | ✅ |
| D4 | «Caída» de un consumidor | Expulsado a los 10–11 s; lo leído sin commit se relee | I-06 | parcial |
| D5 | Pausar un consumidor durante un reequilibrio | Expulsado a los 15 s por no soltar | I-07 | ✅ |
| D6 | Commit con época vieja | `ILLEGAL_GENERATION` | I-07 | ✅ |
| D7 | Salir y volver a entrar | Retoma desde el último commit | I-06 | ✅ |
| D8 | `kill -9` al coordinador | Recupera sus grupos; las sesiones vuelven a contar | I-06 | ✅ |
| D9 | `ResetGroupOffsets` con miembros | `GROUP_NOT_EMPTY` | I-06 | ✅ |
| E1 | Lote con CRC dañado | `CORRUPT_MESSAGE`; nada escrito | I-05 | ✅ |
| E2 | Fetch fuera de rango / tema inexistente | `OFFSET_OUT_OF_RANGE` / `UNKNOWN_TOPIC_OR_PARTITION` | — | ✅ |
| F1 | Caída de la líder durante un reequilibrio | Sin dos dueños; nada confirmado se pierde | I-04, I-07 | ❌ |
| F2 | Matar la líder dos veces seguidas | Segunda promoción correcta | I-03, I-04 | ❌ |
| F3 | Reintentos de Ray (`BITACORA_REPLICA_TASK_RETRIES=3`) | `indeterminate`; duplicado confirmado posible (L-02) | I-08 | ✅ EXP-003 |

Lo observado en la primera prueba de la web: matar la líder dio 1 escritura
`indeterminate` y `leader_change` n1 → n2; pausar una seguidora de una
partición **sin tráfico** no cambió el ISR (L-06); con un segundo consumidor,
el primero soltó la partición antes de que el segundo la recibiera; un
consumidor caído fue expulsado por `session_timeout` y el otro siguió desde el
último commit.

Recorrido completo de los 11 escenarios guiados por la API (28/11/2026): todos
funcionan con los botones. Dos hallazgos que corrigieron los textos: en **B4**
una líder colgada (no muerta) deja la partición sin servicio sin que nadie la
sustituya, porque solo una muerte o un `NotLeader` llegan al `Controller`; y en
**B5** matar réplicas no basta para ver «una sola copia», porque Ray las
reinicia antes de que salgan del ISR.
