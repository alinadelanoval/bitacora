# Informe de arquitectura

Bitácora es un log de eventos: un servicio en el que unas aplicaciones publican
registros, en orden, y otras los leen cuantas veces necesiten. Guarda varias
copias de cada registro en nodos distintos para que la caída de una máquina no
borre nada ni detenga el servicio.

La primera versión delegaba en Ray la comunicación, la detección de fallos y los
reinicios. Este informe describe la versión actual, que resuelve todo eso con
código propio en Go: qué ofrece, cómo se reparte entre nodos y qué ocurre cuando
algo falla.

## Lo esencial

- **Tolera dos fallos simultáneos.** El clúster tiene cinco nodos y cuatro copias
  de cada partición. Al caer dos nodos a la vez, vuelve a confirmar escrituras en
  menos de 9 segundos, o de 15 si uno se congela en lugar de caer, sin perder
  ninguna confirmada ([parte 5](5-dos-fallos.md)).
- **No hay un punto único de fallo.** Los cinco nodos acuerdan los metadatos con
  una implementación propia de Raft. Si cae el que coordina, otro lo sustituye en
  menos de un segundo ([parte 2](2-arquitectura-sin-ray.md)).
- **No confunde una duda con un rechazo.** Si una respuesta se pierde, el cliente
  sabe que no sabe, y puede reintentar sin duplicar
  ([parte 4](4-extremo-a-extremo.md)).
- **Está medido.** En 150 ejecuciones, la mayoría con fallos provocados, una
  comprobación automática no encontró ninguna escritura confirmada que faltara
  ([anexo A](anexos/a-campana.md)).
- **Tiene límites conocidos.** Tarda más que el prototipo en recuperarse de una
  caída, y todo se ha medido en una sola máquina
  ([parte 6](6-limites-y-riesgos.md)).

## Contenido

| Parte | Qué responde |
|---|---|
| [1. Servicio y garantías](1-servicio-y-garantias.md) | Qué ofrece Bitácora, qué promete y qué no |
| [2. Arquitectura sin Ray](2-arquitectura-sin-ray.md) | Qué hace cada nodo y quién asumió lo que hacía Ray |
| [3. Componentes](componentes/README.md) | Cómo funciona cada pieza y por qué se diseñó así |
| [4. Una operación de extremo a extremo](4-extremo-a-extremo.md) | Qué recorre una escritura desde que sale del cliente hasta que se confirma |
| [5. Dos fallos y recuperación](5-dos-fallos.md) | Por qué resiste la caída de dos nodos cualesquiera |
| [6. Límites y riesgos](6-limites-y-riesgos.md) | Qué no hace bien y cómo se mejoraría |
| [A. Campaña de fallos y carga](anexos/a-campana.md) | Qué experimentos se hicieron y qué salió |
| [B. Análisis de garantías](anexos/b-garantias.md) | Qué mecanismo y qué evidencia sostienen cada garantía |
| [C. Comparación con el prototipo Ray](anexos/c-comparacion-ray.md) | Qué se ganó y qué se perdió al dejar Ray |
| [D. Decisiones](anexos/d-decisiones.md) | Las decisiones de diseño y dónde se explican |

Las partes 1, 2, 4 y 5 se leen seguidas. Las fichas de la parte 3 y los anexos
sirven para consultar un detalle.

## Vocabulario

| Término | Qué significa |
|---|---|
| Tema y partición | Un tema agrupa registros del mismo tipo y se divide en particiones. Cada partición es una secuencia ordenada |
| Offset | La posición de un registro en su partición: 0, 1, 2… |
| Réplica líder y seguidoras | Cada partición tiene varias copias. La líder recibe las escrituras y las seguidoras la copian |
| ISR (réplicas sincronizadas) | Las réplicas que están al día con la líder, contándola a ella. Solo una de ellas puede sustituirla |
| LEO (final del log) | El offset que tendrá el próximo registro de una réplica |
| HW (*high watermark*) | Hasta dónde está confirmado: lo que ya tienen todas las réplicas del ISR. Los lectores no ven más allá |
| Escritura confirmada | La que recibió una respuesta correcta. Salvo que se diga otra cosa, con `acks=all`: la tienen todas las réplicas del ISR |
| Época | Un número que sube con cada líder nueva. Permite rechazar a una líder antigua que aún no sabe que dejó de serlo |
| Controlador | El nodo que decide quién lidera cada partición y reparte los grupos. Es el líder de Raft |
| Imagen de los metadatos | La copia que tiene cada nodo del estado del clúster: nodos, temas, líderes y grupos |
| Cercar un nodo | Declararlo no disponible cuando pasa 6 s sin dar señales, y quitarle el liderazgo de sus particiones |
| Grupo de consumidores | Consumidores que se reparten las particiones de un tema para leerlo entre todos |
| Resultado indeterminado | No se sabe si la escritura se hizo, porque la respuesta no llegó |

## Convenciones

- Las garantías y los experimentos se nombran por lo que dicen, con su código
  entre paréntesis para poder buscarlos: «una sola historia (I-04)», «caída de la
  líder (EXP-015)».
- Los códigos `I-xx` son las garantías de [`../requirements.md`](../requirements.md);
  los `AI-xx`, las propiedades internas de [`../architecture.md`](../architecture.md);
  los `EXP-NNN`, los experimentos de [`../../evidence/`](../../evidence/README.md), y
  los `ADR-NNN`, las decisiones de [`../decisions/`](../decisions/README.md).
- Los nombres de operaciones y errores son los del [contrato](../contract.md).

## Uso de inteligencia artificial

El proyecto se hizo con ayuda de inteligencia artificial. La
[declaración](../../AI_USE.yaml) dice qué herramienta se usó, en qué actividades y
cómo se comprobó el resultado.
