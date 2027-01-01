# Pruebas manuales

Diez pruebas cortas para ver funcionar Bitácora y comprobar que resiste los
fallos. Entre todas llevan unos veinte minutos. Hace falta haber preparado el
entorno una vez ([README](../README.md), «Entorno local»).

Todo se hace con `./bit`, desde la raíz del repositorio. Ninguna orden necesita
opciones, pero casi todas las admiten para probar otros casos:

| Orden | Para qué sirve | Ejemplo con opciones |
|---|---|---|
| `./bit up` | Arranca los cinco nodos y crea el tema `pedidos` | `./bit up --partitions 6 --copies 3` |
| `./bit status` | Nodos, líderes y retraso del grupo | `./bit status --topic ventas` |
| `./bit watch` | Lo mismo, actualizado cada segundo | `./bit watch --every 2` |
| `./bit log` | Cuenta en directo lo que decide el clúster | `./bit log 2` |
| `./bit write` | Escribe mensajes: una línea, un mensaje | `./bit write ventas --count 100 --acks leader` |
| `./bit read` | Lee mensajes; en varias terminales, se los reparten | `./bit read otro ventas --max 10` |
| `./bit group` | Miembros, reparto y retraso de un grupo | `./bit group otro` |
| `./bit rewind` | Hace que un grupo vuelva a leer | `./bit rewind 5m`, `./bit rewind --shift -2 --dry-run` |
| `./bit topics`, `new`, `show` | Lista, crea y detalla temas | `./bit new ventas 6 --copies 3` |
| `./bit move 3` | Pasa el liderazgo a otro nodo | `./bit move 3 1 --topic ventas` |
| `./bit kill 2` | Mata un nodo; también `leader` o `controller` | `./bit kill leader 4 --topic ventas` |
| `./bit pause 2` | Congela un nodo: sigue vivo, pero no responde | `./bit pause leader --partition 1` |
| `./bit back` | Devuelve los nodos parados o congelados | `./bit back 2` |
| `./bit scenario` | Fallos preparados, también de red | `./bit scenario 15 --acks leader` |
| `./bit load` | Carga y veredicto de las garantías | `./bit load 60 --writers 8 --partitions 6 --size 1000` |
| `./bit auth` | Comprueba los permisos de cada rol | |
| `./bit check` | Pasa las pruebas automáticas del contrato | `./bit check all` |
| `./bit down`, `fresh` | Para los nodos; borra los datos y arranca de cero | |
| `./bit cli …` | La CLI completa, con dirección y token puestos | `./bit cli topics describe pedidos` |

`./bit help` las lista y `./bit help load` explica una, con sus opciones y sus
valores por defecto.

Para empezar:

```sh
./bit up
```

Las pruebas se hacen en orden y con tres terminales: una para leer, otra para
escribir y otra para provocar los fallos. Si cabe una cuarta, `./bit log` o
`./bit watch` muestran qué decide el clúster en cada momento.

## 1. Escribir y leer

En la terminal de lectura, `./bit read`. En la de escritura, `./bit write`, y
estas líneas:

```text
ana: primer pedido
ana: segundo pedido
luis: hola
```

**Qué debe verse.** Cada línea se confirma con su partición y su offset, y
aparece al momento en la otra terminal. Los dos mensajes de `ana` van a la misma
partición, con offsets seguidos y en orden.

**Qué demuestra.** El orden por partición (RF-02) y que quien escribe no
necesita saber quién lee (RF-03).

## 2. Repartir el trabajo

Sin cerrar la primera, `./bit read` en una terminal más.

**Qué debe verse.** La primera deja una o dos de sus tres particiones y la
segunda las toma. Lo que se escribe desde ahora sale en una terminal o en la
otra, nunca en las dos. `./bit status` muestra de quién es cada partición. Al
cerrar una con Ctrl+C, la otra recupera las tres.

**Qué demuestra.** Cada partición es de un solo miembro del grupo (RF-07).

## 3. Leer otra vez

Con Ctrl+C en una de las terminales de lectura, y ahí mismo:

```sh
./bit read otro
```

**Qué debe verse.** Un grupo nuevo recibe todos los mensajes desde el principio.
Si se cierra y se repite la orden, no vuelve a recibirlos: sigue donde se quedó.

Con el grupo cerrado, `./bit rewind otro` lo devuelve al principio y
`./bit read otro` vuelve a recibirlo todo.

**Qué demuestra.** Leer no borra nada (RF-03), cada grupo recuerda su posición
(RF-06) y se puede volver a procesar lo ya leído (RF-08).

## 4. Matar a la líder

```sh
./bit kill leader
```

Enseguida, varias líneas en la terminal de escritura.

**Qué debe verse.** Las que van a la partición que perdió a su líder muestran
`esperando la confirmación…` durante unos siete segundos y después se confirman.
No falta ningún offset en la terminal de lectura. `./bit status` muestra otra
líder, con la época una unidad mayor, y el nodo muerto como `cercado`.

**Qué demuestra.** No se pierde nada confirmado y la partición se recupera sola
(RF-05).

## 5. Un segundo fallo

Sin devolver el nodo anterior:

```sh
./bit kill leader
```

**Qué debe verse.** Lo mismo que antes, ahora con tres nodos vivos de cinco. Se
puede seguir escribiendo y leyendo.

**Qué demuestra.** El sistema tolera dos nodos caídos: hay cuatro copias de cada
partición y quedan tres nodos para decidir por mayoría (RNF-02).

Con un tercer nodo muerto no hay mayoría y las escrituras dejan de confirmarse.
Es lo correcto: el sistema se detiene antes que dar por guardado algo que podría
perderse.

## 6. Devolver los nodos

```sh
./bit back
./bit status
```

**Qué debe verse.** Los nodos vuelven a `disponible` y en unos segundos entran
otra vez en la columna `ISR`: han copiado lo que se escribió sin ellos.

**Qué demuestra.** Un nodo recupera su log del disco y se pone al día (RF-04).

## 7. Congelar un nodo

```sh
./bit pause leader
```

Unas líneas más en la terminal de escritura y, después:

```sh
./bit back
```

**Qué debe verse.** Otro nodo toma el liderazgo, como en la prueba 4. Al volver,
el nodo congelado no recupera su puesto por su cuenta: pasa a seguidora.

**Qué demuestra.** Una líder antigua que despierta no puede confirmar nada,
porque su época ya no vale. Es el caso que evita tener dos líderes a la vez.

## 8. Comprobarlo con muchos mensajes

```sh
./bit load 40
```

Y mientras corre, en otra terminal:

```sh
./bit kill leader 4
```

**Qué debe verse.** Al acabar, el veredicto: cada garantía con `verified` y el
número de operaciones comprobadas. `I-03` es la que dice que no se perdió ninguna
escritura confirmada. `./bit back` devuelve los nodos.

**Qué demuestra.** Lo mismo que las pruebas 4 y 5, con miles de mensajes y sin
fiarse de la vista: se anota cada operación y un programa aparte la comprueba.

## 9. Cortar la red

```sh
./bit scenario        # la lista
./bit scenario 15     # la red se parte en dos y la líder queda en el lado menor
```

**Qué debe verse.** Los pasos del fallo, con su hora, y el mismo veredicto. Usa un
clúster aparte, así que no afecta al de las demás pruebas. Algunos escenarios
dependen de qué nodo sea cada cosa: si no se puede ejecutar, lo dice y basta con
repetir.

**Qué demuestra.** Con la red partida solo confirma el lado que tiene la mayoría.

## 10. Permisos

```sh
./bit auth
```

**Qué debe verse.** Siete líneas que empiezan por `bien`: sin token, con uno falso
o con el de otro rol, la operación se rechaza; con el que corresponde, se acepta.

**Qué demuestra.** Cada rol solo puede hacer lo suyo (RF-10).

## Al terminar

```sh
./bit down
```

## Si algo no sale

- **`falta el código generado`:** falta un paso de la preparación; el mensaje
  dice cuál.
- **Un puerto está ocupado:** los nodos usan 7101 a 7105 y 9101 a 9105. Puede
  haber otro clúster en marcha en otra copia del repositorio.
- **Un mensaje sale como `sin confirmar`:** el error dice si se sabe que no se
  escribió o si pudo escribirse. Pasa con tres nodos caídos.
- **Ver qué hizo un nodo:** su registro está en `data/dev/cluster/n1.log`.

Las pruebas a mano enseñan el comportamiento. Las que respaldan las conclusiones
del proyecto son los [experimentos](../scripts/experiments/README.md), que se
repiten varias veces y guardan su historial.
