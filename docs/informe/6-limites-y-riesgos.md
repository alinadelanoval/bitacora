# 6. Límites y riesgos

Ordenados por su efecto sobre las garantías de la [parte 1](1-servicio-y-garantias.md).

| Límite | Consecuencia | Qué haría falta |
|---|---|---|
| Si caen a la vez todas las réplicas del ISR, solo una de ellas puede volver a liderar | La partición queda sin líder y no acepta escrituras hasta que vuelva una, aunque haya otras réplicas vivas fuera del ISR | Recordar qué réplicas salieron del ISR sin perder nada confirmado, como las *Eligible Leader Replicas* de Kafka, para tener más candidatas |
| No se detecta que un nodo se apagó sin escribir en disco | Los lotes no se fuerzan a disco uno a uno. Si la última réplica del ISR pierde la corriente y vuelve como líder, puede faltarle lo que solo estaba en memoria | Distinguir al arrancar un apagado ordenado de uno que no lo fue, y no dar por completa la réplica en el segundo caso |
| Una seguidora lenta pero viva frena la partición hasta que sale del ISR | Durante `replica.lag.time.max.ms`, 10 s, las escrituras con `acks=all` van a su paso (800 ms por escritura con 200 ms de retraso, EXP-011) | Bajar el plazo, a cambio de que el ISR cambie más a menudo |
| El tiempo sin confirmar tras un fallo lo marca el plazo de sesión | Entre 6 y 8,5 s sin escrituras confirmadas tras perder a la líder | Bajar el plazo de sesión, a cambio de más cercos por pausas cortas |
| El log de metadatos no tiene instantáneas | El arranque relee el log entero; crece con la vida del clúster | Instantáneas de la imagen e `InstallSnapshot` para seguidoras atrasadas |
| La deduplicación recuerda los cinco últimos lotes de cada productor | No afecta al productor de `pkg/client`, que tiene como mucho un lote en curso por partición. Con otro cliente que tenga más de cinco, un reintento más antiguo no se reconoce como duplicado y se rechaza por estar fuera de orden | Que ese cliente limite a cinco sus lotes en curso, como el productor idempotente de Kafka |
| El límite de escrituras en espera es de todo el nodo ([ADR-020](../decisions/ADR-020-limite-de-escrituras-en-espera.md)) | Una partición frenada puede ocupar los 500 huecos, y el nodo rechaza las escrituras de las demás | Un límite por partición además del total |
| Todos los resultados son de una sola máquina | No prueban relojes, discos ni redes físicas distintos | Repetir la campaña en varias máquinas |
