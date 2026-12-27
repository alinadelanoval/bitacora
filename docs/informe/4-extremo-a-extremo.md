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

<!-- Comprobación de la época y del ISR mínimo; escritura en el log local; el
LEO pasa a 122. -->

### 3. Las seguidoras copian

<!-- Cada seguidora pide a la líder desde su LEO, escribe el lote y vuelve a
pedir desde 122. -->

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
que el controlador la sacara del ISR al cercarla, a los 6 s.

### 5. La líder responde

<!-- Respuesta con el offset base 120; qué pasa si vence el plazo antes. -->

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
