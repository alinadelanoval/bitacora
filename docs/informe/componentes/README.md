# 3. Componentes

Cada componente tiene una ficha con los mismos apartados: responsabilidad,
ubicación, entradas y salidas, estado, dependencias y protocolo, cómo decide,
por qué este diseño y qué hace ante un fallo. Cada una se puede leer por separado;
los términos comunes están en el [vocabulario](../README.md#vocabulario).

| Componente | Ficha |
|---|---|
| Consenso de los metadatos (Raft) | [`raft.md`](raft.md) |
| Log de metadatos y su imagen | [`metadatos.md`](metadatos.md) |
| Controlador | [`controlador.md`](controlador.md) |
| Coordinador de grupos | [`coordinador-de-grupos.md`](coordinador-de-grupos.md) |
| Almacenamiento del log | [`almacenamiento.md`](almacenamiento.md) |
| Replicación de particiones | [`replicacion.md`](replicacion.md) |
| Servidor: Produce, Fetch y administración | [`servidor.md`](servidor.md) |
| Identidad del productor e idempotencia | [`productor.md`](productor.md) |
| Autenticación y autorización | [`autenticacion.md`](autenticacion.md) |
| Cliente | [`cliente.md`](cliente.md) |
