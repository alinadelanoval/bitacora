# 5. Dos fallos y recuperación

Con cinco nodos y cuatro réplicas por partición, dos nodos cualesquiera pueden
caer a la vez y la partición vuelve a confirmar escrituras sin haber perdido
ninguna confirmada.

## Por qué se cubre cualquier par de componentes

Cada nodo aloja un solo proceso, `bitacorad`. Por eso perder dos procesos, dos
nodos, o un proceso y otro nodo, es siempre el mismo caso: faltan dos de los
cinco.

Cada nodo es un voto de Raft y, en cuatro de los cinco, una réplica de la
partición. Al caer dos se cumple siempre lo mismo:

| Hace falta | Con dos nodos caídos quedan | Mínimo necesario |
|---|---|---|
| Decidir una líder nueva | 3 votantes de 5 | 3, la mayoría |
| Conservar lo confirmado | Al menos 2 de las 4 réplicas, y toda réplica del ISR lo tiene | 1 |
| Volver a confirmar escrituras | Al menos 2 réplicas en el ISR | 2, por `min.insync.replicas` |

La tabla supone el ISR completo cuando ocurren los fallos. Si ya faltaba una
réplica, puede quedar una sola: lo confirmado se conserva, pero las escrituras
se rechazan con `NOT_ENOUGH_REPLICAS` hasta que vuelva otra.

La tabla siguiente agrupa los pares por el papel de los nodos que caen. El
controlador es uno de los cinco, así que puede coincidir con cualquiera de los
otros papeles.

| Par que falla | Por qué se comporta así | Qué observa el cliente | Experimento |
|---|---|---|---|
| Dos seguidoras | La líder sigue, pero no confirma mientras las espera. El controlador las cerca y el ISR queda en dos | Sin confirmaciones de 6,4 a 7,4 s; después, el servicio sigue con la misma líder | Dos seguidoras a la vez (EXP-050): sin pérdidas en cinco ejecuciones |
| La líder y una seguidora | El controlador cerca a las dos y nombra líder a la primera réplica disponible del ISR | Resultados indeterminados de lo que estaba en curso; después, `NOT_LEADER` hasta actualizar los metadatos | Líder y seguidora a la vez (EXP-051): sin pérdidas en cinco ejecuciones; de 5,9 a 7,5 s sin confirmar |
| El controlador y la líder | Antes hay que elegir otro controlador, que concede a cada nodo un plazo de sesión completo y después cerca a la líder | Como el anterior, con una espera algo mayor | Controlador y líder a la vez (EXP-052): sin pérdidas en cinco ejecuciones; de 6,9 a 8,4 s sin confirmar |
| El controlador y una seguidora | Igual, pero la líder de la partición no cambia | Sin confirmaciones hasta que el controlador nuevo cerca a la seguidora; los consumidores siguen con sus particiones | Controlador y seguidora a la vez, con un grupo leyendo (EXP-056): sin pérdidas en cinco ejecuciones; de 6,8 a 8,3 s sin confirmar |
| La líder congelada y una seguidora muerta | Se cercan igual, pero la congelada acepta conexiones y no contesta: el cliente gasta en ella parte de su plazo | Una espera más larga; todo vuelve antes de que la líder despierte | Líder congelada y seguidora caída (EXP-057): sin pérdidas en cinco ejecuciones; de 10,2 a 14,8 s sin confirmar en la peor partición |
| Una réplica y el nodo sin réplica | Para la partición es un solo fallo; Raft conserva tres votantes | Lo mismo que con una caída | Caída de una seguidora (EXP-010) y de la líder (EXP-015), sin pérdidas |

Los tiempos salen de dos plazos: los 6 s sin latidos que el controlador espera
antes de cercar a un nodo, es decir, de darlo por caído, y, si el que cae es el
propio controlador, lo que tarda Raft en elegir otro.

## Un par representativo, paso a paso

Se retoma la escritura de la [parte 4](4-extremo-a-extremo.md) en `pedidos-0`, con
`n1` como líder en la época 1 y las cuatro réplicas en el ISR. El controlador es
`n5`. `n1` y
`n5` caen a la vez cuando el lote 120–121 está en `n1` y `n2`, pero no en `n3`
ni en `n4`. Hasta el 119 está confirmado y en las cuatro réplicas.

| Momento | Qué ocurre | Metadatos de `pedidos-0` | Productor |
|---|---|---|---|
| La caída | `n1` y `n5` dejan de responder | Líder `n1`, época 1 | El lote queda indeterminado: nadie lo confirmó ni lo rechazó |
| Menos de 2 s | `n2`, `n3` y `n4` son mayoría y eligen controlador, por ejemplo `n3` | Sin cambios | Las escrituras a `n1` fallan |
| 6 s después | `n3` no recibe latidos de `n1` ni de `n5`, y los cerca | Líder `n2`, época 2, ISR `n2`, `n3`, `n4` | Al pedir metadatos, ve la líder `n2` |
| A continuación | `n3` y `n4` copian de `n2` lo que les falta, 120 y 121 | Sin cambios | Las escrituras nuevas se confirman |

El lote indeterminado estaba en `n2`, así que aparece en el log. Si `n2` no lo
hubiera copiado, no aparecería. Las dos cosas son correctas, porque el productor
no recibió una confirmación.

**La recuperación.** `n5` vuelve como votante y recibe las entradas de metadatos
que le faltan. `n1` vuelve como seguidora, aunque antes fuera la líder:

1. Pregunta a `n2` dónde termina su última época, la 1.
2. Trunca su log a partir de ese offset, si tenía registros que la líder no
   tiene ([ADR-021](../decisions/ADR-021-truncamiento-por-epoca.md)).
3. Copia desde ahí y, cuando alcanza el high watermark, la líder pide que vuelva
   al ISR ([ADR-018](../decisions/ADR-018-isr-dinamico.md)).

## Cómo se comprueba

Cada escenario arranca cinco procesos, los somete a cuatro escritores
simultáneos sobre particiones con cuatro réplicas y, a los 5 s, provoca los dos
fallos a la vez. Dos herramientas del proyecto hacen la comprobación:
el generador de carga (LoadGen) anota la respuesta a cada escritura y, al final,
lee el log entero; el verificador (Checker) compara las dos cosas.

```sh
go run ./scripts/experiments/scenario \
  -scenario scripts/experiments/scenarios/dos-fallos-controlador-y-lider.txt \
  -workload tools/loadgen/workloads/w5-rf4.json -duration 45 -out <carpeta>
```

| Escenario | Archivo en `scripts/experiments/scenarios/` | Carga y duración |
|---|---|---|
| Dos seguidoras | `dos-fallos-seguidoras.txt` | `w5-rf4.json`, `-duration 40` |
| La líder y una seguidora | `dos-fallos-lider-y-seguidora.txt` | `w5-rf4.json`, `-duration 45` |
| El controlador y la líder | `dos-fallos-controlador-y-lider.txt` | `w5-rf4.json`, `-duration 45` |
| El controlador y una seguidora | `dos-fallos-controlador-y-seguidora.txt` | `w6-rf4-grupo.json`, `-duration 45` |
| La líder congelada y una seguidora muerta | `dos-fallos-lider-congelada-y-seguidora.txt` | `w6-rf4-grupo.json`, `-duration 45` |

`w5-rf4.json` escribe en una partición. `w6-rf4-grupo.json` escribe en tres y
añade un grupo de tres consumidores que las lee.

Una ejecución demuestra la tolerancia si se cumplen las dos cosas: el Checker no
encuentra ninguna escritura confirmada que falte o esté dos veces, y las
escrituras vuelven a confirmarse antes del final de la carga.
