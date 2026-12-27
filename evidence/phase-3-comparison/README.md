# Evidencia — Fase 3 (verificación y comparación)

Comparación entre el prototipo Ray y la versión Go, con la misma carga (W5, tres
réplicas, `acks=all`), los mismos fallos y la misma máquina.

Estructura y reglas: [`evidence/README.md`](../README.md).

| Experimento | Registro |
|---|---|
| Línea base, sin fallos (EXP-053) | [`EXP-053-f00-linea-base/record.md`](EXP-053-f00-linea-base/record.md) |
| Cae la líder (EXP-054) | [`EXP-054-f15-cae-la-lider/record.md`](EXP-054-f15-cae-la-lider/record.md) |
| Caen las dos seguidoras (EXP-055) | [`EXP-055-dos-seguidoras/record.md`](EXP-055-dos-seguidoras/record.md) |

## Resultados

Mediana de cinco ejecuciones por configuración. Los rangos están en cada registro.

| Medida | Prototipo Ray | Go, 3 nodos | Go, 5 nodos | Experimento |
|---|---|---|---|---|
| Escrituras confirmadas por segundo | 763 | 4 189 | 4 449 | Línea base (EXP-053) |
| Latencia p50 / p95 / p99, ms | 4,9 / 6,7 / 8,4 | 0,8 / 1,3 / 1,7 | 0,8 / 1,3 / 1,7 | Línea base (EXP-053) |
| Arranque, s | 2,4 | 2,0 | 2,0 | Línea base (EXP-053) |
| Memoria máxima, MB | 1 480 | 79 | 130 | Línea base (EXP-053) |
| CPU por escritura confirmada, ms | 3,5 | 0,7 | 0,7 | Línea base (EXP-053) |
| Tiempo sin confirmar al caer la líder, s | 1,9 | 6,9 | 5,9 | Caída de la líder (EXP-054) |
| Al caer las dos seguidoras | Sigue confirmando con una copia | Deja de confirmar; vencen los plazos | Deja de confirmar y responde `NOT_ENOUGH_REPLICAS` | Dos seguidoras (EXP-055) |

En las 45 ejecuciones, el Checker no encuentra ninguna escritura confirmada que
falte (I-03) ni ninguna otra anomalía en I-01, I-02, I-04 e I-08.

**La versión Go rinde más y gasta menos; el prototipo se recupera antes.** En Ray,
llamar a un proceso muerto falla en seguida, y eso inicia el cambio de líder. La versión Go lo deduce de 6 s sin
latidos, sin depender de nadie que se lo diga.

## Mecanismos: lo que hacía Ray y lo que hace ahora el proyecto

| Necesidad | En el prototipo | En la versión Go |
|---|---|---|
| Comunicación entre nodos | Llamadas a actores | gRPC, con contratos en `proto/` |
| Encontrar a los nodos | Actores con nombre | Direcciones configuradas y registro en el controlador |
| Detectar una caída | La llamada a un actor muerto falla en el acto; quien la hizo avisa al `Controller`, que lo comprueba | Latidos y plazo de sesión |
| Reiniciar un proceso | Ray reinicia el actor | Lo reinicia quien opera el nodo |
| Acordar los metadatos | Un único actor `Controller` | Raft propio entre cinco nodos |
| Reintentar | Ray puede repetir una llamada | El cliente, con número de secuencia |

## Garantías que cambian

| Garantía | Prototipo Ray | Versión Go |
|---|---|---|
| Copias mínimas para confirmar | Una, si las demás han caído | Dos, o se rechaza la escritura |
| Pérdida del controlador | Es único: lo recupera Ray | Se elige otro si queda mayoría |
| Antigua líder | Sin épocas que la rechacen | La época la rechaza al escribir, leer y copiar |
| Reintento del runtime | Duplicó en 4 de 5 caídas (EXP-003) | No hay reintentos ocultos; la secuencia descarta los repetidos |

## Dependencias, operación y depuración

| Aspecto | Prototipo Ray | Versión Go |
|---|---|---|
| Lo que hay que instalar | Python, `ray` 2.59.0 y `grpcio`: 315 MB de entorno | Un ejecutable de 17 MB |
| Librerías directas | `ray`, `grpcio` | `grpc`, `protobuf`; `rapid`, solo en pruebas |
| Procesos con tres réplicas | 12 | 3 |
| Código propio, sin pruebas | Menos: lo distribuido lo resuelve Ray | Más: Raft, sesiones, elección y copia son propios |
| Buscar la causa de un fallo | Parte de la respuesta está en los procesos internos de Ray | Un registro JSON por nodo, con época y offsets |

## Lo que no dice esta comparación

- Todo se ejecutó en una sola máquina, y los fallos son procesos terminados con
  `kill -9`. En la caída de una máquina, Ray no recibiría el aviso inmediato.
- Cuatro escritores no buscan el máximo de ninguna versión.
- La diferencia de ritmo no se puede atribuir solo al lenguaje: el prototipo
  pasa cada escritura por un gateway.

## Historiales

Los historiales de operaciones no están en Git, por su tamaño. Cada experimento
tiene un Release con todos ellos en un archivo, y `SHA256SUMS` guarda en Git la
huella de cada historial. Para descargarlos y comprobar que son los mismos:

```sh
cd evidence/phase-3-comparison/EXP-053-f00-linea-base
gh release download evidencia-EXP-053 --pattern '*.tar'
tar xf EXP-053-historiales.tar && sha256sum -c SHA256SUMS
```

Después, el veredicto de una ejecución se repite desde la raíz del repositorio:

```sh
gunzip -k evidence/phase-3-comparison/EXP-053-f00-linea-base/runs/go3-1/history.ndjson.gz
go run ./tools/checker -history evidence/phase-3-comparison/EXP-053-f00-linea-base/runs/go3-1/history.ndjson
```
