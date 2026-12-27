# Informe de arquitectura

Arquitectura de Bitácora sin Ray: qué servicio ofrece, cómo se reparte entre
nodos y procesos, cómo funciona cada componente y cómo resiste dos fallos
simultáneos. Los anexos recogen la evidencia experimental.

| Parte | Archivo |
|---|---|
| 1. Servicio y garantías | [`1-servicio-y-garantias.md`](1-servicio-y-garantias.md) |
| 2. Arquitectura sin Ray | [`2-arquitectura-sin-ray.md`](2-arquitectura-sin-ray.md) |
| 3. Componentes | [`componentes/`](componentes/README.md) |
| 4. Una operación de extremo a extremo | [`4-extremo-a-extremo.md`](4-extremo-a-extremo.md) |
| 5. Dos fallos y recuperación | [`5-dos-fallos.md`](5-dos-fallos.md) |
| 6. Límites y riesgos | [`6-limites-y-riesgos.md`](6-limites-y-riesgos.md) |
| A. Campaña de fallos y carga | [`anexos/a-campana.md`](anexos/a-campana.md) |
| B. Análisis de garantías | [`anexos/b-garantias.md`](anexos/b-garantias.md) |
| C. Comparación con el prototipo Ray | [`anexos/c-comparacion-ray.md`](anexos/c-comparacion-ray.md) |
| D. Decisiones | [`anexos/d-decisiones.md`](anexos/d-decisiones.md) |

## Convenciones

- Cada parte es un archivo, y cada componente tiene su ficha en
  `componentes/`, con los mismos apartados (`componentes/README.md`).
- Las garantías y los experimentos se citan por lo que dicen, con su código
  entre paréntesis: «una sola historia (I-04)», «caída de la líder (EXP-015)».
  Los códigos `I-xx` son de [`../requirements.md`](../requirements.md), los
  `AI-xx` de [`../architecture.md`](../architecture.md) y los `EXP-NNN` de
  [`../../evidence/`](../../evidence/README.md). En una tabla o en una repetición
  cercana basta el código.
- Las figuras van en `figuras/`, en SVG, con su fuente junto a ellas.
- Los términos siguen los del contrato ([`../contract.md`](../contract.md)).
