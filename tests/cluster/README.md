# Clúster de pruebas

Arranca nodos `bitacorad` reales en `127.0.0.1` y les provoca fallos. Lo usan
las pruebas de [`faults/`](../faults/README.md) y los experimentos; no depende
de `testing`.

| Operación | Qué hace |
|---|---|
| `Build` | Compila `bitacorad`, con o sin el detector de carreras |
| `Start` | Arranca los nodos, cada uno con su carpeta, sus puertos y su registro |
| `Kill` | `SIGKILL`: el proceso no llega a cerrar nada |
| `Stop`, `Cont` | `SIGSTOP` y `SIGCONT`: conserva su memoria y sus conexiones, pero no hace nada |
| `Restart` | Lo relanza sobre su carpeta; puede cambiar argumentos |
