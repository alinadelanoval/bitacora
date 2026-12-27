# Replicación de particiones

## Responsabilidad

Mantiene en cada nodo sus réplicas de las particiones con el papel que dice la
imagen de los metadatos. Una réplica seguidora copia el log de su líder; la
líder decide qué está confirmado y qué réplicas están al día. No elige líderes
ni aplica por su cuenta un cambio del ISR, el conjunto de réplicas
sincronizadas: lo pide al controlador.

## Ubicación

Paquete `internal/replica`, en el proceso `bitacorad` de cada nodo. `Local` es
el gestor de las réplicas del nodo; `Partition`, una réplica líder durante una
época; `fetcher`, la copia de una réplica seguidora. El servicio interno
`Replication`, en `internal/server`, atiende a las seguidoras por la dirección
interna
([ADR-015](../../decisions/ADR-015-copia-por-la-direccion-interna.md)).

## Entradas y salidas

- **Entradas:** la imagen de los metadatos; los lotes de los productores, por
  `Append` (`acks` 0 o 1) y `AppendCommitted` (`acks=all`); las peticiones
  `ReplicaFetch` y `OffsetForLeaderEpoch` de las seguidoras.
- **Salidas:** los lotes para las seguidoras; el *high watermark* (HW), hasta
  donde leen los consumidores; las peticiones `AlterPartition` al controlador.

## Estado

| Estado | Dónde | Quién lo cambia |
|---|---|---|
| Papel, líder y época de cada réplica local | Memoria, a partir de la imagen | Solo la goroutine de `Local` |
| Log de la partición y su HW | Disco; el HW se guarda cada 5 s y al cerrar | La líder con lo que recibe de los productores, o la seguidora con lo que copia; nunca las dos cosas a la vez |
| LEO de cada seguidora y último momento en que estuvo al día | Memoria de la líder; empieza vacío en cada época | Las peticiones de copia |
| ISR | Log de metadatos | El controlador, a petición de la líder |

El LEO (*log end offset*) de una réplica es el offset que tendrá su siguiente
registro.

## Dependencias y protocolo

Depende del almacenamiento, de la imagen de los metadatos y, para cambiar el
ISR, del controlador. Una seguidora mantiene un stream `ReplicaFetch` por
partición, sobre una sola conexión con cada nodo:

1. Al empezar a seguir a una líder, pregunta por `OffsetForLeaderEpoch` dónde
   termina su última época y borra lo que la líder no tiene
   ([ADR-021](../../decisions/ADR-021-truncamiento-por-epoca.md)).
2. Pide desde su LEO, hasta 1 MiB por petición.
3. Añade los lotes tal como llegan, con sus offsets, épocas y CRC, y fija su HW
   en el menor entre el de la líder y su propio LEO.

Si no hay nada nuevo, la líder retiene la petición 500 ms como máximo. Tras un
error, la seguidora espera 1 s. Toda petición lleva la época de la líder que
sigue: una menor que la vigente recibe `FENCED_LEADER_EPOCH`, y una mayor,
`NOT_LEADER`.

## Cómo decide

- **Papel.** Con cada imagen nueva, `Local` compara lo que dice con lo que tiene
  abierto. Ante un cambio de papel o de época, detiene la copia o retira a la
  líder anterior y solo entonces abre el estado nuevo, de modo que cada log
  tiene un único escritor.
- **Confirmación.** El HW es el menor LEO del ISR. La líder conoce el de cada
  seguidora por el offset desde el que pide, y no avanza mientras una réplica
  del ISR no haya pedido nada en esta época ni con el ISR por debajo de
  `--min-insync-replicas`, 2 por defecto.
- **Salida del ISR.** La líder pide sacar a una seguidora que lleva más de 10 s
  sin estar al día.
- **Vuelta al ISR.** Pide añadir a una que ha alcanzado el HW y el comienzo de
  la época. Desde que lo pide, la cuenta para confirmar: el controlador podría
  elegirla líder antes de que la imagen llegue de vuelta.

## Por qué este diseño

Copian las seguidoras, no envía la líder: cada seguidora marca su ritmo, y el
offset desde el que pide sirve además de confirmación
([ADR-012](../../decisions/ADR-012-replicacion-por-pull-con-lotes.md)). Se
confirma con el ISR y no con una mayoría de las réplicas, porque así una
partición tolera las mismas caídas con menos copias; a cambio, una réplica lenta
frena las escrituras hasta que sale del conjunto
([ADR-013](../../decisions/ADR-013-confirmacion-con-las-replicas-sincronizadas.md)).
El cambio del ISR pasa por el controlador para que la elección de una líder use
siempre un ISR acordado
([ADR-018](../../decisions/ADR-018-isr-dinamico.md)).

## Ante un fallo

- **Cae una seguidora:** el HW se detiene hasta que sale del ISR, a los 6 s si
  el controlador cerca su nodo. Las escrituras con `acks=all` esperan ese
  tiempo.
- **Una seguidora sigue viva pero lenta:** las escrituras van a su paso hasta
  que lleva 10 s sin estar al día.
- **Cae la líder:** el controlador elige otra del ISR, que tiene todo lo
  confirmado. Lo escrito sin confirmar puede perderse, y el productor lo sabe
  porque no recibió «correcto» con `acks=all`.
- **La antigua líder vuelve:** entra como seguidora, borra lo que la nueva no
  tiene y copia el resto. Si tuviera que borrar por debajo de su HW, se detiene
  y lo registra.
- **El ISR baja del mínimo:** `Produce` con `acks=all` recibe
  `NOT_ENOUGH_REPLICAS` sin escribir nada; lo ya confirmado se sigue leyendo.
- **El controlador no responde:** el ISR no cambia y la copia continúa con la
  última imagen.
