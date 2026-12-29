# Scripts de experimentos

Preparan, ejecutan y limpian un escenario: arrancar el clúster, lanzar la
carga, inyectar el fallo (terminación de proceso, pausa, proxy de red), esperar
por condición y ejecutar el Checker. Registran la semilla y la configuración
para reproducir cada ejecución. La salida se guarda en
`evidence/<fase>/EXP-NNN-…/`.

La limpieza se limita a directorios explícitos de datos locales.

## `scenario` (versión nativa)

Arranca los nodos `bitacorad` con la red intermediada, lanza el LoadGen, ejecuta
los pasos de un archivo en cuanto hay escrituras confirmadas, espera a la
lectura final y pasa el Checker:

```sh
go run ./scripts/experiments/scenario -out evidence/local/f05-1 \
  -scenario scripts/experiments/scenarios/f05-lider-en-minoria.txt
```

| Opción | Para qué |
|---|---|
| `-workload`, `-acks`, `-duration` | Elegir la carga y sustituir sus valores |
| `-nodes` | Número de nodos; por defecto, 5 |
| `-node-args` | Argumentos para todos los nodos, como `"--min-insync-replicas 1"` |

La carga tiene que durar más que el escenario. El código de salida es el del
Checker, o 2 si la ejecución no se completó y no se puede juzgar.

### Pasos

Uno por línea; lo que sigue a `#` es un comentario.

| Paso | Qué hace |
|---|---|
| `wait 10s` | Deja pasar el tiempo |
| `name old leader` | Llama `old` al nodo que ahora lidera, para referirse a él después |
| `kill X`, `restart X` | `SIGKILL`, y volver a arrancar sobre la misma carpeta |
| `stop X`, `cont X`, `pause X 5s` | `SIGSTOP`, `SIGCONT` y los dos con una espera en medio |
| `partition X,Y \| Z,rest` | Corta la red entre los dos grupos |
| `cut X->Y`, `drop X->Y` | Corta o pierde las respuestas de lo que X pide a Y |
| `delay X->Y 200ms` | Retrasa lo que X pide a Y en los dos sentidos: cada petición y cada respuesta llegan 200 ms tarde, así que una ida y vuelta tarda 400 ms más |
| `heal` | Deshace todos los cambios en la red |

Un nodo se nombra por su identificador (`n1`) o por su papel en la partición 0
del tema de la carga en ese momento: `leader`, `follower` (la primera del ISR),
`spare` (uno que no es réplica) o `controller`. En `partition` valen también
`followers`, `rest` (los nodos que faltan) y `load`, la carga.

### Lo que guarda

| Archivo | Contenido |
|---|---|
| `config.json`, `scenario.txt` | Opciones, commit y pasos |
| `faults.ndjson` | Cada paso con su hora y el nodo que tenía cada papel |
| `history.ndjson`, `summary.json`, `loadgen.txt` | Lo que hizo la carga |
| `checker.json`, `checker.txt` | El veredicto |
| `nodes/` | El registro de cada nodo |
| `metrics/` | Instantáneas del estado de todos los nodos (ver abajo) |

### Instantáneas (`metrics/`)

El estado de cada nodo tal como lo cuenta él mismo, en tres momentos:

| Archivo | Cuándo |
|---|---|
| `before.json` | Justo antes del primer paso, con la carga ya confirmando |
| `step-NN.json` | Al terminar el paso NN (el mismo orden que `faults.ndjson`) |
| `after.json` | Al terminar la carga, con el clúster ya en calma |

Cada archivo tiene `name`, `ts` (hora de pared), `elapsed_ms` (desde el
inicio del escenario, con un reloj que no retrocede), `step` (el paso que
acaba de terminar) y, en `nodes`, una entrada por nodo con:

- `status`: su `Node.Status`, con sus réplicas locales (rol, época, LEO, high
  watermark, inicio del log, última época del log e ISR en la líder) y sus
  contadores (lotes escritos, rechazos por época, duplicados descartados,
  rechazos por sobrecarga, expulsiones de grupo y escrituras en espera);
- `cluster`: su `ClusterStatus`, con el controlador, el término de Raft y los
  nodos registrados y cercados que ve;
- `error`: por qué falta lo anterior, si el nodo no respondió en 500 ms
  (muerto, pausado o sin red).

Los campos son los del proto, con sus nombres (`log_end_offset`); como en
todo JSON de protobuf, los enteros de 64 bits van entre comillas. Las de los
pasos se toman en segundo plano a la vez en todos los nodos: un nodo pausado no
retrasa el escenario.

## `overload.py` (EXP-022)

Mide la vuelta a la normalidad tras una sobrecarga: ejecuta `scenario` con
W5-RF4 durante 60 s y, a los 15 s, le suma W8-SOBRECARGA durante 20 s.

```sh
python scripts/experiments/overload.py --out evidence/local/f16-1
```

La carpeta de salida es la de `scenario`, con `overload/` añadida:
`result.json` compara la carga normal antes, durante y después, y da los
segundos que tarda en recuperar el 80 % de su ritmo (`recovery_s`, `null` si no
lo recupera en 20 s); `resources.json`, la memoria y la CPU de los cinco nodos.

## `leader_loss.py` (EXP-001 a EXP-003)

Una ejecución por llamada, con una carpeta de datos nueva y un nodo Ray propio:

```sh
# EXP-001: sin fallo
python scripts/experiments/leader_loss.py --out evidence/local/EXP-001/all-1 --acks all
# EXP-002: SIGKILL al worker de la líder a los 10 s de carga (F1 / F15)
python scripts/experiments/leader_loss.py --out evidence/local/EXP-002/all-1 --acks all --kill-after 10
# EXP-003: igual, con max_task_retries=3 en las réplicas
python scripts/experiments/leader_loss.py --out evidence/local/EXP-003/run-1 --kill-after 10 --task-retries 3
```

`--kill` elige qué réplicas caen a la vez: `leader` (por defecto),
`leader-follower` o `two-followers`, para los dos fallos simultáneos de la
comparación. Las víctimas se eligen del ISR en el momento del fallo y se anotan
en `fault.json`.

`resources.json` guarda el arranque del gateway (desde que se lanza hasta que
acepta conexiones) y, cada segundo, la memoria residente sumada y el tiempo de
CPU de todos sus procesos descendientes, que incluyen los de Ray. Lo mide
[`resources.py`](resources.py), que sirve también para la versión nativa:

```sh
python scripts/experiments/resources.py bitacorad 60 evidence/local/f00-1/resources.json
```

La caída se dispara cuando la carga lleva `--kill-after` segundos **y** ya hay
escrituras confirmadas; después se espera a que el `Controller` registre
`leader_change`. Toda espera es por condición, con un plazo de 60 s. La
carpeta de salida recoge `config.yaml`, el historial, el resumen del LoadGen,
el informe del Checker, `fault.json` (PID, líderes, LEO de cada réplica y
tiempo sin escrituras `ok`) y `nodes/` (eventos y metadatos del `Controller`,
log del gateway). El código de salida es el del Checker, o 2 si la ejecución
no se completó.
