# Bitácora — Prototipo con Ray (Fase 1)

| | |
|---|---|
| **Tema** | P13 · Log de eventos replicado y grupos de consumidores |
| **Entrega** | Implementación con Ray, 1 de diciembre de 2026 |
| **Estado** | Fase cerrada; contrato congelado en la etiqueta `contract-v1.0` |
| **Cómo ejecutarlo** | [README del repositorio](../../README.md#cómo-ejecutar-el-prototipo-fase-1) |

Bitácora es un registro distribuido de eventos: unos programas (productores)
escriben mensajes en temas divididos en particiones, y otros (consumidores) los
leen después, en el orden de cada partición, aunque falle alguna máquina. En
esta fase construimos sobre Ray un prototipo completo del sistema, fijamos el
contrato que verá cualquier cliente, medimos qué ocurre cuando algo falla y
separamos lo que resuelve nuestro código de lo que resuelve Ray. Esto último es
lo que la versión sin Ray de la siguiente fase tendrá que construir por sí
misma.

## Dónde está cada parte de la entrega

| Lo que pide el curso | Dónde está |
|---|---|
| Prototipo funcional con Ray, ejecutándose en varios procesos | [`prototype/`](../../prototype/README.md) |
| Diagrama de arquitectura | [Vista de contenedores](dependencies.md#2-vista-de-contenedores) |
| Contrato de comportamiento | [`contract.md`](../contract.md) y [`bitacora.proto`](../../proto/bitacora/v1/bitacora.proto) |
| Mapa de dependencias del middleware | [Mapa de dependencias](dependencies.md#5-mapa-de-dependencias-del-middleware) |
| Experimento inicial | [Experimentos de la Fase 1](../../evidence/phase-1-ray/) |
| Respuestas antes de retirar Ray | [Declaración de salida](exit-gate.md#2-declaración-de-salida) |
| Declaración de uso de IA | [`AI_USE.yaml`](../../AI_USE.yaml) |

## Cómo está construido

Un cliente nunca habla con Ray: habla con un **gateway gRPC** que expone el
contrato del sistema y traduce cada operación en llamadas a actores de Ray. Un
actor es un objeto que vive en su propio proceso y atiende las peticiones de
una en una. Hay cuatro tipos:

- **Una réplica por cada copia de cada partición.** Guarda los mensajes en su
  propio archivo y, al reiniciarse, reconstruye el log a partir de él. De las
  tres copias de una partición, una es la **líder**: recibe las escrituras,
  decide la posición de cada mensaje y las reenvía a las otras dos.
- **El controlador.** Crea los temas, reparte las copias entre los nodos,
  decide qué réplica es líder y la sustituye si deja de responder.
- **Tres coordinadores de grupos.** Reparten las particiones entre los
  consumidores de un mismo grupo y guardan hasta dónde ha leído cada grupo.
- **El gateway**, ya descrito, que también traduce los fallos de Ray a errores
  del contrato.

Los nodos son tres etiquetas de Ray (`n1`, `n2` y `n3`) sobre las que se
reparten las copias. Cada actor es un proceso del sistema operativo distinto,
así que los mensajes entre ellos son reales y los fallos que se provocan
también. El [diagrama de arquitectura](dependencies.md#2-vista-de-contenedores)
muestra los componentes y los elementos de Ray de los que dependen, y las
[vistas de ejecución](dependencies.md#3-vista-de-ejecución) siguen una
escritura y una caída de la líder paso a paso.

## Qué garantiza y cómo se comprueba

El [contrato](../contract.md) define lo que ve un cliente: escribir y leer
mensajes, consultar posiciones, crear temas, y entrar en un grupo, mantenerse
en él y guardar el progreso de lectura. Tres de sus reglas explican casi todo
el comportamiento:

- **El orden es por partición.** Cada mensaje recibe una posición única y
  creciente, y todos los lectores ven la misma secuencia.
- **El cliente elige cuánta confirmación espera.** Puede pedir una respuesta
  inmediata, una vez escrita en la líder, o una vez escrita en todas las copias
  al día. Solo la última promete sobrevivir a la caída de la líder.
- **Una escritura termina de tres formas: correcta, fallida o
  indeterminada.** «Fallida» promete que no tuvo efecto. «Indeterminada»
  significa que nadie sabe si lo tuvo, por ejemplo porque la respuesta se
  perdió. Confundir una con otra es la forma más fácil de perder o duplicar
  datos.

Lo comprueban 177 pruebas del prototipo, más las de las herramientas en Go,
que se ejecutan también en la integración continua. Además hay una **suite
pública de pruebas del contrato** que trata el sistema como una caja negra:
el prototipo la supera entera (13 de 13), y la versión de la siguiente fase
tendrá que superarla sin cambios. El contrato queda congelado al cerrar esta
fase: cualquier cambio posterior necesitará una decisión documentada.

## Qué hace Ray por nosotros

El [mapa de dependencias](dependencies.md#5-mapa-de-dependencias-del-middleware)
recorre los 14 problemas distribuidos que resuelve el prototipo, cada uno con
una prueba o un experimento que lo comprueba. En resumen:

- **Lo resuelve nuestro código:** el orden de los mensajes, el estado durable
  de cada réplica, la replicación y el cálculo de lo que ya se puede leer, la
  sustitución de una líder caída y la coordinación de los grupos.
- **Lo resuelve Ray:** lanzar los procesos y encontrarlos por su nombre,
  reiniciarlos cuando mueren, detectar que un proceso ha muerto, llevar los
  mensajes entre ellos y encolar las peticiones, sin límite.

Lo segundo es justo lo que la versión sin Ray tendrá que construir. La
[declaración de salida](exit-gate.md#2-declaración-de-salida) lo desarrolla y
plantea, para cada mecanismo de Ray, la pregunta de diseño que deja abierta.

## Cómo se comporta ante fallos

Medimos el comportamiento con dos herramientas propias. Un **generador de
carga** escribe mensajes únicos y anota lo que el cliente recibió en cada caso.
Un **verificador** compara después esas respuestas con lo que de verdad quedó
en el log: si se perdió algo confirmado, si algo aparece dos veces o si dos
lectores ven cosas distintas. Cada experimento escribe su predicción antes de
ejecutarse y conserva toda la evidencia: configuración, historial de
operaciones, informe del verificador y eventos del sistema.

| Experimento | Qué se hizo | Qué se observó |
|---|---|---|
| [Funcionamiento sin fallos](../../evidence/phase-1-ray/EXP-001-baseline/record.md) | Cuatro escritores durante 30 s, 6 ejecuciones | Ninguna anomalía. Unos 720 mensajes por segundo esperando todas las copias y unos 1 200 esperando solo a la líder |
| [Caída de la líder](../../evidence/phase-1-ray/EXP-002-leader-worker-loss/record.md) | Terminación abrupta del proceso de la líder a mitad de la carga, 8 ejecuciones | Ningún mensaje confirmado se pierde. Las escrituras en curso quedan como indeterminadas, nunca falsamente confirmadas. El sistema deja de escribir 1,9 s, lo que tarda Ray en dar el proceso por muerto |
| [Caída de la líder con reintentos de Ray](../../evidence/phase-1-ray/EXP-003-leader-worker-loss-retries/record.md) | Lo mismo, con Ray repitiendo las llamadas interrumpidas, 5 ejecuciones | En 4 de 5 caídas, una escritura quedó con un segundo efecto: comunicada como fallida pero presente en el log, o escrita dos veces y confirmada |

Tres conclusiones salen de aquí:

1. **Encontramos y corregimos un defecto propio.** Con los reintentos de Ray
   activados, el gateway respondía «fallida» a escrituras que sí estaban en el
   log; ahora responde «indeterminada». El duplicado confirmado no se puede
   evitar dentro del prototipo: hace falta que el productor tenga una
   identidad, como prevé el contrato para la siguiente fase.
2. **La detección de fallos la pone Ray, no nuestro código.** Los 1,9 s sin
   servicio son el tiempo de su detección.
3. **El reintento automático no sirve para operaciones con efecto.** Por eso
   el prototipo lo deja desactivado.

Cada registro explica en qué acertó la predicción y en qué no. Una primera
tanda de ejecuciones se descartó porque medía los intervalos con la hora del
sistema, que en este entorno salta hacia atrás; la medida se corrigió y se
repitió todo.

## Exploración adicional

Para entender el prototipo por dentro construimos una herramienta local, que
no forma parte de la entrega. Muestra en vivo el estado de cada réplica, de
los grupos y de los clientes, y permite matar o congelar cualquier proceso, o
un nodo entero. Con ella recorrimos 13 escenarios. Son observaciones de una
sola ejecución, sin la predicción escrita previa de los experimentos, pero
aclararon cuatro comportamientos:

- **Una líder colgada no se sustituye nunca.** Si el proceso de la líder se
  congela, en vez de morir, nadie avisa al controlador y su partición deja de
  aceptar escrituras mientras dure el bloqueo. Sustituirla sería peor: el
  prototipo no tiene forma de impedir que la líder antigua, al despertar, siga
  escribiendo. Sin buscarlo, prefiere quedarse sin servicio antes que tener dos
  líderes a la vez.
- **Una copia colgada en una partición sin tráfico pasa inadvertida**, porque
  solo se detectan los fallos de quien recibe peticiones.
- **Con dos de las tres copias colgadas, el sistema sigue confirmando
  escrituras con una sola copia**, porque el prototipo no exige un mínimo de
  copias al día.
- **A más escala, el comportamiento se mantiene.** Con 12 particiones y un
  productor en cada una, la caída de un nodo entero deja sin escrituras a las 4
  particiones que lideraba unos 1,5 s, o 2,5 s si el nodo es el del
  controlador. Leídos después los 36 archivos de réplica, no hay pérdidas, ni
  diferencias entre copias, ni duplicados. Un grupo de 6 consumidores se
  reparte las 12 particiones en unos 3 s y, al caer dos de ellos, vuelve a
  repartirlas en unos 11,5 s, sin que ninguna partición tenga dos lectores a la
  vez.

## Límites de lo demostrado

Todo corre en **una sola máquina**: los tres nodos son etiquetas de Ray que
comparten disco, reloj y red. Solo se han provocado fallos de proceso, no de
red ni de disco. El prototipo fija tres nodos y tres copias como máximo, y no
implementa lo que el contrato reserva a la versión completa: identidad del
productor, mínimo de copias al día, épocas de líder y autenticación. La
[lista de limitaciones](dependencies.md#7-limitaciones-y-riesgos-conocidos)
explica cada una, con su efecto y qué se hace con ella.

## Lo que pasa a la siguiente fase

La versión sin Ray tiene que construir todo lo que hoy pone Ray, sin ninguna
librería que oculte una operación distribuida:

- **Detectar caídas y cuelgues** con latidos y plazos propios.
- **Sustituir a una líder sin riesgo de tener dos**, con épocas que invaliden a
  la antigua.
- **Funcionar con un número configurable de nodos**, exigiendo un mínimo de
  copias al día.
- **Reintentar escrituras sin duplicarlas**, con una identidad por productor.
- **Seguir atendiendo a los clientes y recuperarse si fallan dos componentes a
  la vez**, como exige la defensa final.

## Cómo se trabajó

El trabajo se organizó en historias con su issue, ramas con commits pequeños y
pull requests con revisión cruzada, que enlazan requisitos, pruebas y
evidencia. Las decisiones de diseño están en
[`docs/decisions/`](../decisions/README.md): el formato de los mensajes, el
reparto incremental de los grupos y las reglas de nombres. El historial de la
fase está en los pull requests
[#9 a #19](https://github.com/alinadelanoval/bitacora/pulls?q=is%3Apr+is%3Aclosed)
(contrato, réplicas, replicación y grupos) y
[#34 a #37](https://github.com/alinadelanoval/bitacora/pulls?q=is%3Apr+is%3Aclosed)
(gateway, experimentos, mapa de dependencias y la corrección del defecto).
