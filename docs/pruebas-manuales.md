# Pruebas manuales

Siete pruebas cortas para ver funcionar Bitácora y comprobar que resiste los
fallos. Entre todas llevan unos quince minutos. Hace falta haber preparado el
entorno una vez ([README](../README.md), «Entorno local»).

Todo se hace con `./bit`, desde la raíz del repositorio:

| Orden | Para qué sirve |
|---|---|
| `./bit up` | Arranca los cinco nodos y crea el tema `pedidos` |
| `./bit status` | Muestra nodos, líderes y retraso del grupo |
| `./bit write` | Escribe mensajes: una línea, un mensaje |
| `./bit read` | Lee mensajes; en varias terminales, se los reparten |
| `./bit kill 2` | Mata un nodo; también `leader` o `controller` |
| `./bit pause 2` | Congela un nodo: sigue vivo, pero no responde |
| `./bit back` | Devuelve los nodos parados o congelados |
| `./bit down` | Para los nodos y conserva los datos |
| `./bit fresh` | Borra los datos y arranca de cero |
| `./bit help` | Explica las órdenes; `./bit help kill`, una sola |

Para empezar:

```sh
./bit up
```

Las pruebas se hacen en orden y con tres terminales: una para leer, otra para
escribir y otra para provocar los fallos.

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

**Qué demuestra.** Leer no borra nada (RF-03) y cada grupo recuerda su
posición (RF-06).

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

Estas pruebas enseñan el comportamiento; no sustituyen a las automáticas, que
repiten los mismos fallos y verifican el historial completo
([experimentos](../scripts/experiments/README.md)).
