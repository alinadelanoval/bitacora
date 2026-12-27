# 4. Una operación de extremo a extremo

Se sigue una escritura con `acks=all` en la partición `pedidos-0`, con factor de
replicación 4: réplicas `n1`, `n2`, `n3` y `n4`, líder `n1` en la época 1 e ISR
completo. El productor envía un lote de dos registros y la partición tiene ya
120 registros, así que el lote ocupará los offsets 120 y 121.

```mermaid
sequenceDiagram
    participant P as Productor
    participant L as n1 (líder)
    participant S as n2, n3, n4 (seguidoras)
    participant C as Controlador
    P->>L: GetMetadata (pedidos)
    L-->>P: líder n1, época 1
    P->>L: Produce(lote, acks=all)
    L->>L: escribe 120 y 121 (LEO 122)
    S->>L: ReplicaFetch(desde 120)
    L-->>S: lote 120–121
    S->>L: ReplicaFetch(desde 122)
    L->>L: HW = 122
    L-->>P: OK, offset base 120
```

## Pasos

### 1. El productor busca la líder

<!-- El cliente pide GetMetadata, recibe líder y época, y elige la partición. -->

### 2. La líder comprueba y escribe

Antes de escribir, `n1` hace tres comprobaciones, y si falla alguna no escribe
nada:

1. Es la líder de la partición. Si no lo es, responde `NOT_LEADER`.
2. La época de la petición es la suya. Una menor recibe `FENCED_LEADER_EPOCH`:
   el productor tiene metadatos viejos. Una mayor recibe `NOT_LEADER`: la que
   se ha quedado atrás es `n1`.
3. Con `acks=all`, el ISR tiene al menos `min.insync.replicas` réplicas, 2. Si
   no, responde `NOT_ENOUGH_REPLICAS`: escribir un lote que no se podrá
   confirmar solo retrasaría la respuesta.

Después valida el CRC del lote, le asigna los offsets 120 y 121 y lo añade a su
log. Su final de log (LEO) pasa a 122. El lote está escrito, pero no confirmado.

### 3. Las seguidoras copian

`n2`, `n3` y `n4` tienen cada una una petición abierta en `n1`, con el offset
120, su LEO, y la época 1. Como no había nada nuevo, la líder la retenía. Al
escribirse el lote, `n1` responde a las tres en el acto con los bytes tal como
están en su log, el HW, que sigue en 120, y su época. Cada seguidora comprueba
que el lote empieza en su LEO, lo escribe y vuelve a pedir, ahora desde 122
([ADR-012](../decisions/ADR-012-replicacion-por-pull-con-lotes.md)).

Esa segunda petición es también la confirmación: no hay un mensaje aparte para
decir «ya lo tengo».

### 4. Sube el high watermark

La líder conoce el LEO de cada seguidora por el offset desde el que pide: una
petición desde 122 indica que esa réplica tiene hasta el 121. El high watermark
(HW) es el menor LEO entre las réplicas del ISR, así que solo pasa a 122 cuando
`n2`, `n3` y `n4` han pedido desde 122
([ADR-013](../decisions/ADR-013-confirmacion-con-las-replicas-sincronizadas.md)).

| Momento | LEO de n1 | LEO de n2 | LEO de n3 | LEO de n4 | HW |
|---|---|---|---|---|---|
| Antes del lote | 120 | 120 | 120 | 120 | 120 |
| n1 escribe | 122 | 120 | 120 | 120 | 120 |
| n2 y n3 piden desde 122 | 122 | 122 | 122 | 120 | 120 |
| n4 pide desde 122 | 122 | 122 | 122 | 122 | 122 |

Desde ese momento, los registros 120 y 121 son visibles para los lectores y
están en las cuatro réplicas. Si `n4` dejara de pedir, el HW no avanzaría hasta
que saliera del ISR: a los 6 s si su nodo cae y el controlador lo cerca, o a los
10 s si sigue vivo pero no copia y es la líder quien lo pide.

### 5. La líder responde

La petición del productor esperaba a que el HW llegara a 122. En cuanto llega,
`n1` responde con el offset base 120.

Si el plazo de la petición vence antes, `n1` responde `REQUEST_TIMED_OUT`. Lo
mismo ocurre si deja de ser la líder mientras espera. En los dos casos el lote
ya está en su log y puede acabar confirmado o no, así que el resultado es
**indeterminado**, no un rechazo.

## Lo que puede salir mal en cada paso

### La líder cae a mitad

Si `n1` cae después de escribir y antes de que suba el HW:

1. `n1` deja de latir y, a los 6 s, el controlador la cerca.
2. En la misma revisión, el controlador escribe `LeaderChange`: líder `n2`, la
   primera réplica no cercada del ISR, con la época 2, e ISR `n2`, `n3`, `n4`.
3. Cada nodo aplica el cambio: `n2` pasa a líder y `n3` y `n4` empiezan a copiar
   de ella.
4. El productor, que no recibió respuesta, obtiene un resultado indeterminado;
   al pedir metadatos ve la líder `n2` con la época 2.

Los registros 120 y 121 pueden estar en `n2` o no, según hasta dónde copió antes
de la caída, pero ninguno fue confirmado al productor. Lo confirmado antes del
lote, hasta el offset 119, está en todas las réplicas del ISR y sobrevive.

<!-- Lo que ve el cliente en el resto de pasos: NOT_LEADER, NOT_ENOUGH_REPLICAS,
REQUEST_TIMED_OUT y los reintentos. -->
