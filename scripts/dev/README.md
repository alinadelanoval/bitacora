# Scripts de desarrollo

El script [`cluster.py`](cluster.py) gestiona un grupo local de cinco nodos de
metadatos (`bitacorad`), `n1` a `n5`, con el servicio interno Raft en
`127.0.0.1:7101` a `127.0.0.1:7105` y la dirección para clientes en
`127.0.0.1:9101` a `127.0.0.1:9105`. La primera vez crea la identidad de cada
directorio (`--init`); después los nodos arrancan con el estado que dejaron.
`make cluster` termina cuando los cinco se han registrado en el controlador y
están disponibles, o falla a los 20 s; así, lo que se lance después encuentra
el grupo listo.

El grupo arranca con autenticación por token
([`docs/confianza.md`](../../docs/confianza.md)). La primera vez, el script
crea en `data/dev/cluster/auth/` el token de clúster que comparten los nodos,
el archivo `tokens.json` con el hash de un token por rol de cliente y, para
usarlos, `producer.token`, `consumer.token` y `admin.token`, todos legibles
solo por su dueño. Los arranques siguientes reutilizan los mismos tokens. La
CLI toma el token de `BITACORA_TOKEN`:

```sh
export BITACORA_TOKEN=$(cat data/dev/cluster/auth/admin.token)
bitacora cluster status --addr 127.0.0.1:7101
```

Desde la raíz del repositorio:

```sh
make cluster
make stop
```

Para probar a mano, [`./bit`](../../bit), en la raíz, usa este script y la CLI
con órdenes cortas: mata, congela y devuelve nodos, lanza cargas y escenarios
y comprueba las garantías
([pruebas manuales](../../docs/pruebas-manuales.md)).

Requiere Linux, Python 3, Go 1.26.x y GNU Make. Los datos de cada nodo, sus
logs y los identificadores de proceso se guardan bajo `data/dev/cluster/`,
ruta ignorada por Git. Para empezar de cero, se detiene el grupo y se borra
`data/dev/cluster/`. El comando `stop`
valida la identidad de cada proceso antes de señalizarlo; no termina procesos
por nombre ni elimina sus datos.
