# cmd/bitacora

Herramienta de operación del clúster.

```sh
bitacora cluster status --addr 127.0.0.1:7101
```

`cluster status` pregunta al nodo de `--addr`, en su puerto interno
(`--raft-addr` de `bitacorad`), por los nodos registrados, el controlador y el
término de Raft. Contesta con su propia copia de los metadatos, que puede ir
algo atrasada: la última línea dice qué nodo respondió y hasta qué índice del
log llega su copia.

Las demás órdenes se añaden con sus historias; no se introducen operaciones no
documentadas.
