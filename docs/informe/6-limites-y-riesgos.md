# 6. Límites y riesgos

Ninguno de estos límites contradice las garantías de la
[parte 1](1-servicio-y-garantias.md) dentro del modelo de fallos declarado. Los
dos primeros marcan dónde termina ese modelo; los demás afectan a la
disponibilidad, al rendimiento o al alcance de las medidas.

| Límite | Consecuencia | Qué haría falta |
|---|---|---|
| Si caen a la vez todas las réplicas del ISR, solo una de ellas puede volver a liderar | La partición queda sin líder y no acepta escrituras hasta que vuelva una, aunque haya otras réplicas vivas fuera del ISR | Recordar qué réplicas salieron del ISR sin perder nada confirmado, como las *Eligible Leader Replicas* de Kafka, para tener más candidatas |
| No se detecta que un nodo se apagó sin escribir en disco | Los lotes no se fuerzan a disco uno a uno. Si la última réplica del ISR pierde la corriente y vuelve como líder, puede faltarle lo que solo estaba en memoria | Distinguir al arrancar un apagado ordenado de uno que no lo fue, y no dar por completa la réplica en el segundo caso |
| Una seguidora lenta pero viva frena la partición hasta que sale del ISR | Durante un plazo de 10 s, las escrituras con `acks=all` van a su paso (800 ms por escritura con 200 ms de retraso, EXP-011) | Bajar el plazo, a cambio de que el ISR cambie más a menudo |
| El tiempo sin confirmar tras un fallo lo marca el plazo de sesión | Entre 5 y 8,5 s sin escrituras confirmadas tras perder a la líder | Bajar el plazo de sesión, a cambio de más cercos por pausas cortas |
| El log de metadatos no tiene instantáneas | El arranque relee el log entero; crece con la vida del clúster | Instantáneas de la imagen e `InstallSnapshot` para seguidoras atrasadas |
| La deduplicación recuerda los cinco últimos lotes de cada productor | No afecta al productor de `pkg/client`, que tiene como mucho un lote en curso por partición. Con otro cliente que tenga más de cinco, un reintento más antiguo no se reconoce como duplicado y se rechaza por estar fuera de orden | Que ese cliente limite a cinco sus lotes en curso, como el productor idempotente de Kafka |
| El límite de escrituras en espera es de todo el nodo ([ADR-020](../decisions/ADR-020-limite-de-escrituras-en-espera.md)) | Una partición frenada puede ocupar los 500 huecos, y el nodo rechaza las escrituras de las demás | Un límite por partición además del total |
| Un nodo aislado sigue dando metadatos viejos a los clientes | El cliente acepta la primera respuesta. Si es la de una líder aislada, insiste en ella hasta que se repara la red: 12 s sin confirmar en un corte de 12 s, aunque ya había otra líder (EXP-033, EXP-041). No se pierde nada | Comparar las épocas que dan varios nodos y quedarse con la mayor |
| Un grupo tarda un plazo de sesión en detectar cada caída | Si un consumidor muere y su sustituto también, una partición puede pasar dos plazos de sesión sin leerse, unos 19 s (EXP-040) | Una sesión más corta, a cambio de expulsar antes a quien solo está pausado |
| El reparto de un grupo no conserva las particiones de quien sigue vivo | Cuando alguien entra o sale, una partición puede cambiar de lector sin necesidad, y el lector nuevo relee lo que no se había confirmado | Un reparto que mueva solo las particiones de quien se va |
| Cambiar de segmento detiene la partición un momento | Cada 64 MB, cada réplica fuerza el segmento al disco antes de empezar otro. Con `acks=all` se espera a la más lenta: unos 200 ms, en menos del 0,1 % de las peticiones (EXP-021) | Forzarlo en segundo plano |
| Los registros no se borran nunca | El disco de cada nodo crece con lo publicado | Borrar segmentos completos por antigüedad o por tamaño |
| Todos los resultados son de una sola máquina | No prueban relojes, discos ni redes físicas distintos | Repetir la campaña en varias máquinas |
