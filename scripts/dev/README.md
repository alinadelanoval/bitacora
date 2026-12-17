# Scripts de desarrollo

El script [`cluster.py`](cluster.py) gestiona un grupo local de cinco nodos de
metadatos (`bitacorad`), `n1` a `n5`, con el servicio interno Raft en
`127.0.0.1:7101` a `127.0.0.1:7105`. La primera vez crea la identidad de cada
directorio (`--init`); después los nodos arrancan con el estado que dejaron.

Desde la raíz del repositorio:

```sh
make cluster
make stop
```

Requiere Linux, Python 3, Go 1.26.x y GNU Make. Los datos de cada nodo, sus
logs y los identificadores de proceso se guardan bajo `data/dev/cluster/`,
ruta ignorada por Git. Para empezar de cero, se detiene el grupo y se borra
`data/dev/cluster/`. El comando `stop`
valida la identidad de cada proceso antes de señalizarlo; no termina procesos
por nombre ni elimina sus datos.
