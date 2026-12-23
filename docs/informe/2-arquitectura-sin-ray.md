# 2. Arquitectura sin Ray

## Nodos, procesos y canales

<!-- Figura con los cinco nodos, el proceso bitacorad de cada uno, sus papeles
(votante de Raft, controlador, réplicas de particiones) y los canales gRPC:
API pública, replicación de datos, Raft y servicios internos. -->

## Lo que hacía Ray y quién lo hace ahora

<!-- Una fila por responsabilidad que asumía Ray en el prototipo
(../phase-1-ray/dependencies.md, apartado 5): ubicación de los actores,
detección de fallos, reinicio, orden de las llamadas, paso de mensajes,
almacenamiento de objetos. Para cada una, el componente de Go que la asume y
cómo. -->

| Responsabilidad | En el prototipo (Ray) | En Bitácora | Componente |
|---|---|---|---|

## Despliegue

<!-- Cómo se arranca el clúster en una máquina, qué configuración tiene cada
nodo y qué valores por defecto se usan. -->
