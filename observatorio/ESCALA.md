# Escala: caída de un nodo entero y grupos grandes

Experimento informal del observatorio (rama temporal), no un `EXP-NNN` de
`evidence/`. Pregunta: ¿qué pasa cuando el prototipo crece en particiones y
clientes, que es lo único que admite hoy (`NODES = 3`, RF ≤ 3)?

## Predicción (escrita el 28/11/2026, antes de implementar y ejecutar)

Configuración: un tema de **12 particiones con RF=3** en los 3 nodos lógicos
(cada nodo tiene una copia de todas; el anillo hace líder a n1 de p0, p3, p6 y
p9, a n2 de p1, p4, p7 y p10 y a n3 del resto), y **un productor por
partición** con `acks=all` a 5 escrituras/s.

1. **Caída del nodo n2** (sus 12 réplicas y el coordinador 1 a la vez; el
   `Controller` vive en n1 y sigue). Las 4 particiones que lideraba n2 se quedan
   sin líder. Ray tarda ~1,9 s en dar los procesos por muertos (EXP-002), y el
   `Controller` atiende los 4 avisos **de uno en uno**, cada uno esperando hasta
   2 s a las réplicas que no contestan. Predicción: la primera partición vuelve
   a escribir a los ~2 s, y las demás escalonadas: la última, **entre 4 y 8 s**.
   Las otras 8 particiones apenas lo notan: como mucho, una salida breve de n2
   del ISR. Ninguna escritura confirmada se pierde.
2. **Caída del nodo n1**: lo mismo, más el `Controller` (y el coordinador 0).
   Los avisos esperan a que Ray reinicie el `Controller`, que recupera los temas
   de `controller.json`. Predicción: la última partición tarda más que con n2,
   **entre 5 y 12 s**.
3. **Grupo grande**: 6 consumidores entran a la vez en un grupo de las 12
   particiones. Predicción: el reparto converge (2 particiones cada uno, ninguna
   pendiente) en **menos de 10 s**, dentro de los 15 s del contrato. Si después
   caen 2 consumidores, se les expulsa a los 10–11 s y el reparto vuelve a
   converger en unos pocos segundos más.

## Resultado (28/11/2026, una ejecución de cada escenario)

Medido con `scale.py` (fuera del repo) por la API del observatorio, sondeando
el estado cada 0,5 s: los tiempos tienen esa resolución.

| Escenario | Predicción | Observado |
|---|---|---|
| Caída de n2 (lideraba p1, p4, p7, p10) | La última partición vuelve entre 4 y 8 s, de forma escalonada | Las 4 vuelven a escribir en **~1,5 s**, a la vez. 1 `indeterminate` por partición, ninguna `fail`. Las otras 8 también paran ~1–1,5 s (n2 estaba en todos los ISR). 4 cambios de líder y 16 de ISR |
| Caída de n1, con el `Controller` | Entre 5 y 12 s | Las 4 que lideraba vuelven en **~2,5 s**, con 1 `fail` (`NOT_LEADER`) y 2 `indeterminate` cada una; el resto, 1,5–2,5 s |
| 6 consumidores entran a la vez en 12 particiones | Menos de 10 s | **3,0 s**, 2 particiones cada uno; nunca dos dueños |
| Caen 2 de los 6 | Expulsión a los 10–11 s y unos segundos más | **11,5 s** hasta volver a converger (3 particiones cada uno); nunca dos dueños |

**Integridad**, leyendo después los 36 archivos de réplica de la caída de n1:
offsets contiguos, las 3 réplicas iguales en cada partición, ningún registro
repetido, y cada líder cubre la última escritura confirmada. (El guion marcó
p10 y p11 como posibles pérdidas: fue un falso positivo, porque la web lee el
LEO un instante antes que los contadores del productor.)

**Diferencia con la predicción.** La predicción fallaba en el mecanismo:
suponía que cada aviso al `Controller` esperaría hasta 2 s a la réplica muerta
y que los avisos se acumularían. Lo observado (todo resuelto en ~1,5 s, sin
escalonar) sugiere que una réplica **muerta** contesta enseguida con un error
y el `Controller` resuelve cada aviso muy deprisa; no se ha medido cuánto
tarda cada aviso por separado. La espera de 2 s,
y por tanto la acumulación, solo aparecería con réplicas **colgadas**, que es
el caso B4: allí no hay promoción nunca. Con un nodo colgado entero
(«pausar n2») cabe esperar que sus particiones queden sin servicio mientras
dure la pausa. No se ha medido.

**Límites:** una ejecución de cada escenario; 12 particiones y 3 nodos
lógicos en una máquina (`NODES = 3` en el prototipo); «caída de un nodo» es
matar a la vez sus procesos, no perder una máquina con su disco.
