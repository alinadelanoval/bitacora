# 6. Límites y riesgos

Ordenados por su efecto sobre las garantías del apartado 1.

| Límite | Consecuencia | Qué haría falta |
|---|---|---|
| Una réplica que vuelve no descarta los registros no confirmados de una líder anterior ni vuelve a entrar en el ISR | Tras una caída, la partición queda con una réplica menos para siempre; tras varias, se rechazan las escrituras por `min.insync.replicas`. Una réplica vuelta con registros no confirmados no puede volver a ser líder sin riesgo | Truncamiento por época al volver (AI-05) y readmisión en el ISR cuando alcance el high watermark |
| Una seguidora lenta pero viva no sale del ISR | Con `acks=all`, todas las escrituras de la partición van a su paso (EXP-011: 800 ms) | Que la líder pida sacarla del ISR si no se pone al día en un plazo, como `replica.lag.time.max.ms` |
| El tiempo sin confirmar tras un fallo lo marca el plazo de sesión | Entre 6 y 8,5 s sin escrituras confirmadas tras perder a la líder | Bajar el plazo de sesión, a cambio de más cercos por pausas cortas |
| El log de metadatos no tiene instantáneas | El arranque relee el log entero; crece con la vida del clúster | Instantáneas de la imagen e `InstallSnapshot` para seguidoras atrasadas |
| Sin deduplicación por secuencia en la líder | Un productor que reintenta tras un resultado indeterminado puede duplicar | Secuencias por partición y tabla de lotes aceptados en la líder |
| Todos los resultados son de una sola máquina | No prueban relojes, discos ni redes físicas distintos | Repetir la campaña en varias máquinas |
