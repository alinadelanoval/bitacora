# B. Análisis de garantías

Para cada garantía: si es de corrección (*safety*, algo malo nunca ocurre) o de disponibilidad (*liveness*, algo bueno acaba ocurriendo), el mecanismo que la sostiene, el límite bajo el que vale y la evidencia.

## Corrección

| Garantía | Mecanismo | Límite | Evidencia |
|---|---|---|---|
| Solo añadir (I-01) | Cada réplica solo añade al final de su log de segmentos; el log de metadatos solo añade entradas confirmadas | Una réplica que vuelve sí borra el final de su log si la líder no lo tiene (AI-05): esos registros nunca se confirmaron | Checker, I-01: `verified` en EXP-010 a EXP-050 |
| Orden por partición (I-02) | Una sola líder por epoch asigna los offsets; las seguidoras copian en orden con `ReplicaFetch` | Solo dentro de una partición | Checker, I-02: `verified` en las mismas ejecuciones |
| Durabilidad declarada (I-03) | `acks=all` espera a todo el ISR (AI-03); `min.insync.replicas` 2 rechaza escribir con menos copias; solo se elige líder del ISR (ADR-014) | Hasta dos réplicas perdidas de cuatro. Con `acks=1` puede perderse lo que la líder no copió | Checker, I-03: `verified` con una caída (EXP-010, 011, 012, 015) y con dos (EXP-050). EXP-055 compara con el prototipo, que sigue confirmando con una sola copia |
| Una sola historia (I-04) | El controlador decide cada líder con un epoch nuevo y lo escribe en el log de metadatos (AI-02); cerca al nodo sin sesión antes de elegir; el epoch de partición rechaza cambios del ISR decididos sobre una versión vieja | La réplica que vuelve trunca por época antes de copiar ([ADR-021](../../decisions/ADR-021-truncamiento-por-epoca.md)) | Checker, I-04 (ningún `divergent_ack`): `verified`, también con la líder en minoría (EXP-012). La vuelta de la antigua líder, con pruebas de cinco procesos (`tests/faults/truncation_test.go`) |
| Integridad (I-05) | CRC por lote, comprobado al leer y al recuperar el log | Corrupción que el CRC no detecta | Pruebas del almacenamiento; sin experimento de fallos |
| Posición observable (I-06) | Los offsets confirmados de cada grupo se escriben en el log de metadatos | — | Pruebas del coordinador; EXP-018 pendiente |
| Un lector por partición (I-07) | Generación del grupo: un miembro con generación vieja no confirma (AI-07) | Plazo de sesión de 10 s | Pruebas del coordinador con el Checker de consumo; EXP-018 y EXP-019 pendientes |
| Reintento seguro (I-08) | Plazo vencido = resultado indeterminado, nunca rechazo; identidad de productor asignada por Raft y secuencia por lote, que cada réplica recuerda ([ADR-019](../../decisions/ADR-019-productor-idempotente.md)) | Los cinco últimos lotes de cada productor; sin identidad, un reintento puede duplicar | Checker, I-08: `verified` (ninguna escritura rechazada aparece en el log); EXP-003 muestra el fallo del prototipo |
| Autorización sin efecto (I-09) | Token por rol en cada llamada; los servicios internos solo aceptan el token de clúster | Tokens estáticos en archivo | EXP-006 |

## Disponibilidad

| Garantía | Mecanismo | Límite | Evidencia |
|---|---|---|---|
| Tras la caída de una réplica, la partición vuelve a confirmar | Latido cada segundo, cerco a los 6 s sin latido, nueva líder del ISR | Entre 5,9 y 8,4 s sin confirmar; hasta 7,4 s si el nodo caído era también el controlador, por la elección de Raft | EXP-010, EXP-015 |
| Tras la caída de dos réplicas a la vez, sigue confirmando | Factor 4 y mínimo 2: quedan dos réplicas; cinco votantes: Raft conserva la mayoría | 6,4 a 7,4 s sin confirmar | EXP-050 |
| Una partición de red no deja sin servicio al lado mayoritario | La líder aislada no consigue el ISR; la mayoría la cerca y elige otra | 10,1 a 10,4 s: la carga solo vuelve a buscar a la líder al vencer su plazo de 5 s | EXP-012 |
| Una seguidora lenta deja de frenar la partición | La líder pide sacarla del ISR si lleva 10 s sin alcanzarla ([ADR-018](../../decisions/ADR-018-isr-dinamico.md)) | Durante esos 10 s, cada confirmación va a su paso | EXP-011, anterior a este mecanismo: 800 ms por escritura. La salida y la vuelta, con pruebas de cinco procesos (`tests/faults/isr_lag_test.go`) |
