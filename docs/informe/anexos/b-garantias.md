# B. Análisis de garantías

Este anexo dice, para cada garantía, qué mecanismo la sostiene, bajo qué límite vale y con qué se ha comprobado. Las de corrección (*safety*) dicen que algo malo nunca ocurre; las de disponibilidad (*liveness*), que algo bueno acaba ocurriendo.

El Checker es el verificador del proyecto: compara la respuesta que recibió cada operación con lo que hay en el log al final. Su veredicto `verified` significa que no encontró ninguna violación en esa ejecución. No demuestra que no pueda haberla. La «campaña» son las 105 ejecuciones del [anexo A](a-campana.md).

## Corrección

| Garantía | Mecanismo | Límite | Evidencia |
|---|---|---|---|
| Solo añadir (I-01) | Cada réplica solo añade al final de su log de segmentos; el log de metadatos solo añade entradas confirmadas | Una réplica que vuelve sí borra el final de su log si la líder no lo tiene (AI-05): esos registros nunca se confirmaron | Checker: `verified` en toda la campaña |
| Orden por partición (I-02) | Una sola líder por época asigna los offsets; las seguidoras copian en orden con `ReplicaFetch` | Solo dentro de una partición | Checker: `verified` en toda la campaña |
| Durabilidad declarada (I-03) | `acks=all` espera a todo el ISR (AI-03); `min.insync.replicas` 2 rechaza escribir con menos copias; solo se elige líder del ISR (ADR-014) | Hasta dos réplicas perdidas de cuatro. Con `acks=1` puede perderse lo que la líder no copió | Checker: `verified` en toda la campaña: con un fallo (EXP-010 a 015), con cinco caídas seguidas de la líder (EXP-016) y con dos nodos caídos a la vez (EXP-050 a 052). Sin la espera al ISR faltan decenas de miles de escrituras confirmadas, y el Checker lo detecta en las cinco ejecuciones (EXP-017). EXP-055 compara con el prototipo, que sigue confirmando con una sola copia |
| Una sola historia (I-04) | El controlador decide cada líder con una época nueva y lo escribe en el log de metadatos (AI-02); cerca al nodo sin sesión antes de elegir; la época de la partición rechaza cambios del ISR decididos sobre una versión vieja | La réplica que vuelve trunca por época antes de copiar ([ADR-021](../../decisions/ADR-021-truncamiento-por-epoca.md)) | Checker: `verified` en toda la campaña, también con la líder en minoría (EXP-012) y con la red partida en dos y tres nodos (EXP-014), donde las réplicas que vuelven descartan entre 5 y 8 registros sin confirmar. La antigua líder que vuelve también descarta lo que no confirmó (EXP-033, EXP-035) |
| Integridad (I-05) | CRC por lote, comprobado al leer y al recuperar el log | Corrupción que el CRC no detecta | Pruebas del almacenamiento; sin experimento de fallos |
| Posición observable (I-06) | Los offsets confirmados de cada grupo se escriben en el log de metadatos | — | Checker: `verified` en 55 ejecuciones con grupo. Con consumidores que mueren sin confirmar, cada partición se retoma desde lo confirmado (EXP-040). Con consumidores que entran y salen no hay ninguna relectura (EXP-018) |
| Un lector por partición (I-07) | Época de miembro: uno con una época antigua no puede confirmar (AI-07) | Plazo de sesión de 10 s | Checker: `verified` en las mismas 55 ejecuciones, también tras expulsar a todo el grupo (EXP-033, EXP-035). También mientras entran y salen miembros (EXP-018) y al caer el controlador (EXP-019) |
| Reintento seguro (I-08) | Plazo vencido = resultado indeterminado, nunca rechazo; identidad de productor asignada por Raft y secuencia por lote, que cada réplica recuerda ([ADR-019](../../decisions/ADR-019-productor-idempotente.md)) | Los cinco últimos lotes de cada productor; sin identidad, un reintento puede duplicar | Checker: `verified` en toda la campaña. Con quince respuestas perdidas a propósito, ningún duplicado (EXP-034); con 500 peticiones reenviadas con identidad, ninguna escrita (EXP-039). EXP-003 muestra el fallo del prototipo |
| Autorización sin efecto (I-09) | Token por rol en cada llamada; los servicios internos solo aceptan el token de clúster | Tokens estáticos en archivo | EXP-006 |

## Disponibilidad

| Garantía | Mecanismo | Límite | Evidencia |
|---|---|---|---|
| Tras la caída de una réplica, la partición vuelve a confirmar | Latido cada segundo, cerco a los 6 s sin latido, nueva líder del ISR | Entre 5,9 y 8,4 s sin confirmar. Si el nodo caído era también el controlador, el nuevo concede a todos una sesión completa antes de cercar, y se suma cerca de 1 s | EXP-010, EXP-015, EXP-016 |
| Tras la caída de dos réplicas a la vez, sigue confirmando | Factor 4 y mínimo 2: quedan dos réplicas; cinco votantes: Raft conserva la mayoría | 6,4 a 7,4 s sin confirmar si caen dos seguidoras; 5,9 a 7,5 s, la líder y una seguidora; 6,9 a 8,4 s, el controlador y la líder | EXP-050, EXP-051, EXP-052 |
| La pérdida del controlador no detiene los metadatos | Raft elige otro entre los nodos que conservan la mayoría; el aislado deja de serlo | 0,5 a 0,7 s hasta el controlador nuevo. Sin mayoría no se admite ningún cambio de metadatos | EXP-013, EXP-052 |
| Una partición de red no deja sin servicio al lado mayoritario | La líder aislada no consigue el ISR; la mayoría la cerca y elige otra | 10,1 a 10,4 s: la carga solo vuelve a buscar a la líder al vencer su plazo de 5 s | EXP-012, EXP-014. Con varias particiones y un grupo, los clientes pueden esperar hasta que se repara la red (EXP-033) |
| Una seguidora lenta deja de frenar la partición | La líder pide sacarla del ISR si lleva 10 s sin alcanzarla ([ADR-018](../../decisions/ADR-018-isr-dinamico.md)) | Durante esos 10 s, cada confirmación va a su paso | EXP-011, anterior a este mecanismo: 800 ms por escritura. Con el plazo rebajado a 3 s, la líder pide sacarla a los 3,3 s (EXP-032) |
| Un grupo sigue leyendo aunque falle un consumidor o un nodo | Sesión de 10 s para cada miembro; otro retoma sus particiones. El cliente cambia de nodo si uno no contesta | Hasta 19,6 s sin leer una partición si también muere el sustituto | EXP-040; con un nodo aislado, EXP-041 |
