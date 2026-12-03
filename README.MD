# Sistema de Memoria Compartida Distribuida (DSM)

> Proyecto programado — Principios de Sistemas Operativos\
> Instituto Tecnológico de Costa Rica

## Descripción

Este repositorio contiene la implementación de un sistema de **Memoria Compartida
Distribuida (DSM)** en espacio de usuario sobre Linux. Su propósito es ofrecer a
procesos locales un espacio de direcciones virtual que representa memoria distribuida
entre varios nodos conectados mediante una red TCP/IP.

El sistema utiliza paginación bajo demanda y un protocolo de coherencia MSI
(*Modified, Shared, Invalid*) para coordinar las copias de páginas entre nodos.

## Alcance funcional

La implementación contempla:

-   Reserva y administración de memoria virtual mediante `mmap`.
-   Protección de páginas mediante `mprotect`.
-   Detección de fallos de acceso con `SIGSEGV` y `sigaction`.
-   Compartir páginas entre nodos mediante sockets TCP.
-   Coherencia de páginas mediante MSI.
-   Concurrencia mediante pthreads y sincronización POSIX.
-   Registro de nodos, disponibilidad mediante heartbeat y consulta del
    estado del sistema.
-   Configuración centralizada de los parámetros de ejecución.
-   API para que aplicaciones cliente utilicen el espacio DSM.
-   Aplicaciones de validación adaptadas al API.

## Tecnologías y requisitos

| Elemento | Requisito |
|-|-|
| Sistema operativo | Linux x86_64 |
| Lenguaje          | C11 (`gcc -std=gnu11`) |
| Comunicación      | Sockets TCP/IP |
| Concurrencia      | Pthreads |
| Sincronización    | Semáforos POSIX y mutexes |
| Memoria virtual   | `mmap`, `mprotect` |
| Manejo de fallos  | `sigaction`, `SIGSEGV` |
| Compilación       | Makefile |
| Red               | Nodos conectados por una red IP |

Se requiere `gcc` con soporte de C11, `make` y glibc 2.30 o superior (por
`sem_clockwait` y `memfd_create`). No se usan bibliotecas externas. Los puertos configurados para los nodos deben de estar abiertos a conexiones entre el rango designado de los nodos que consituyen el sistema DSM.

## Estructura del repositorio

``` text
.
├── apps/
│   ├── heat/             app 1: calor (Jacobi, pthreads)
│   ├── radix_sort/       app 2: Radix Sort
│   ├── dsm_apps.conf     clúster local de 4 nodos de 32 MiB para las apps
├── include/
│   └── dsm.h             API pública (header único para las aplicaciones)
├── src/
│   ├── estructuras.h     estructuras internas compartidas entre módulos
│   ├── config.c          lectura y validación de dsm.conf
│   ├── dsm.c             API: inicio y salida del nodo, hilos, asignación y consultas
│   ├── pager.c           mmap/memfd, mprotect, SIGSEGV, servicio de fallos
│   ├── coherence.c       directorio y transiciones MSI
│   ├── alloc.c           asignación de páginas entre nodos (dsm_alloc, dsm_free, nombres)
│   ├── network.c         sockets, framing, listener y envío
│   ├── node.c            registro de nodos, heartbeat, consultas y estadísticas
│   ├── stats.c           contadores y consultas (procesos, páginas, asignaciones, métricas)
│   ├── report.c          informes de la consola: summary (texto) y html
│   └── main.c            programa dsm_system (nodo y su consola)
├── dsm.conf              configuración compartida por todos los nodos (default)
├── Makefile              compila libdsm.a, dsm_system, las pruebas y las apps
└── README.MD
```
Cada módulo de `src/` tiene su `.h` con las funciones que ofrece a los demás.


## Compilación

``` bash
make            # libdsm.a (biblioteca) y dsm_system (programa del nodo)
make apps       # las dos apps: versión original y versión DSM
make run        # valida dsm.conf (make run CONF=otro.conf)
make clean      # borra objetos y ejecutables
```

## Configuración

Todos los nodos del sistema deben usar el mismo archivo de configuració. Al unirse comparan un hash de su contenido y rechazan al que no coincide. El archivo se valida completo al iniciar; si hay un error, se indica la línea y el nodo no arranca.

- `clave = valor`, en cualquier orden; `#` inicia un comentario.
- Una línea por nodo: `node = id host data_port hb_port [memoria]`. Los `id` son consecutivos desde 0; sin memoria se usa `default_node_memory`.
- Todos los puertos deben estar entre `port_min` y `port_max` y no se repiten entre nodos, aunque estén en máquinas distintas.

| Clave | Por defecto | Descripción |
|---|---|---|
| `page_size` | 4096 | Potencia de 2 y múltiplo de la página del sistema |
| `default_node_memory` | 1048576 | Bytes que aporta un nodo sin valor propio |
| `base_address` | `0x200000000000` | Dirección del espacio DSM, la misma en todos los nodos |
| `port_min`, `port_max` | 27900, 27999 | Rango de puertos permitido |
| `heartbeat_interval_ms`, `heartbeat_timeout_ms` | 1000, 3500 | Frecuencia del latido y tiempo para dar un nodo por caído (debe ser mayor que 3 × intervalo) |
| `request_timeout_ms`, `request_retries` | 2000, 3 | Espera y reintentos de una solicitud |
| `fault_threads`, `service_threads`, `protocol_workers` | 2, 2, 4 | Hilos internos |
| `max_threads` | 64 | Hilos de aplicación que usan el DSM a la vez (máximo 64) |
| `max_pending`, `max_payload` | 128, 65536 | Solicitudes en curso y tamaño máximo de un mensaje |
| `log_level` | `info` | `error`, `warn`, `info` o `debug` |

Antes de ejecutar los nodos:

1.  Configure las direcciones y puertos correspondientes a los equipos.
2.  Verifique que todos los nodos utilicen parámetros compatibles.
3.  Compruebe la conectividad de red entre los equipos (`ping`, `nc -vz <ip> <puerto>`).
4.  Verifique que los puertos de datos y de heartbeat de todos los nodos estén disponibles y permitidos por el firewall de cada dispositivo que haga uso de este sistema, deben estar disponibles en ambos sentidos.

## Compilación

Desde la raíz del repositorio (de momento se tiene):

``` bash
make            # compila libdsm.a (la biblioteca) y dsm_system (el programa del nodo)
make run        # compila y valida dsm.conf (make run CONF=otro.conf)
make apps       # compila las apps de validación: original y versión DSM de cada una
make clean      # borra objetos y ejecutables
```


## Ejecución

Cada nodo es un proceso: uno por terminal en la misma máquina, o uno por computadora usando la IP
de cada equipo en el archivo. Se inician en cualquier orden.

``` bash
./dsm_system dsm.conf            # solo valida e imprime la configuración
./dsm_system dsm.conf 0          # inicia el nodo 0
./dsm_system dsm.conf auto       # el primer nodo de este equipo con los puertos libres
```

Los nodos pueden iniciarse en cualquier orden y se unen solos al clúster. Un nodo configurado que no responde no impide el arranque: se reintenta la unión cada segundo. La memoria disponible es la de los nodos que están en línea. Cada nodo ofrece una consola:

Comandos que se pueden ejecutar en la consola del sistema DSM:

| Orden | Qué hace |
|---|---|
| `nodes` | Tabla de nodos, su estado, sus páginas libres y la memoria disponible y sin asignar. |
| `pages` / `pages global` | Páginas en uso de este nodo / de todo el clúster: estado, copias, dueño y asignación |
| `read <pág>` / `write <pág> <texto>` | Lee o escribe un texto en una página |
| `incr <pág> <n> <veces>` / `get <pág> <n>` | Suma a un contador de la página / lo muestra |
| `alloc <bytes> [nombre]` | Asigna memoria; con nombre, otros procesos pueden adjuntarla (hacer attach) |
| `attach <nombre>` / `detach <pág>` | Adjunta una asignación con nombre / la suelta sin eliminarla del origen |
| `free <página>` | Libera la asignación de este proceso que empieza en esa página, para todos (también para quienes la adjuntaron). |
| `allocs` / `allocs global` | Asignaciones de este proceso y nodo / de todo el clúster |
| `stats [nodo]` | Métricas de este nodo o de otro en línea. |
| `procs` | Procesos del clúster (en ejecución y los que ya salieron) con sus métricas. |
| `summary` | Resumen global: uso de memoria por nodo (%), memoria disponible y libre del clúster, cuántas páginas de cada proceso hay en cada nodo y las métricas sumadas de todos los procesos. |
| `html [archivo]` | Lo mismo que `summary`, `procs`, `allocs global` y la tabla de páginas de cada nodo, en una página HTML para abrir en el navegador (por defecto `dsm_nodo<id>.html`). |
| `quit` | Sale del clúster de forma ordenada (igual que Ctrl+D o Ctrl+C). |

Al salir de forma ordenada, el nodo devuelve a su home las páginas de otros nodos que tenía modificadas. Las páginas que aportaba el nodo que sale dejan de estar disponibles.

Las consultas sirven desde cualquier nodo: `stats`, `pages` y `allocs` muestran lo local, y `procs`, `summary`, `allocs global`, `pages global` y `html` muestran todo el clúster.

## API

Las aplicaciones incluyen solo `include/dsm.h` y se enlazan con `libdsm.a`:

``` bash
gcc -std=gnu11 -Iinclude mi_app.c libdsm.a -pthread -o mi_app
```

El proceso que llama a `dsm_init` pasa a ser un nodo del clúster. Funciones disponibles:

| Función | Qué hace |
|---|---|
| `dsm_init(conf, nodo)` | Une el proceso al clúster. Con `conf` en `NULL` usa la variable `DSM_CONF` o `dsm.conf`; con `DSM_NODE_AUTO`, la variable `DSM_NODE` o el primer nodo libre de este equipo. |
| `dsm_shutdown()` | Sale de forma ordenada y libera las asignaciones sin nombre del proceso. |
| `dsm_alloc(size, tag)` | Reserva `size` bytes (en páginas enteras, empiezan en cero). Usa primero las páginas de este nodo y, si no alcanzan, un tramo contiguo que cruza a otros nodos. |
| `dsm_alloc_named(name, size)` | Igual, con un nombre para otros procesos; no se libera al salir quien la creó. |
| `dsm_attach(name, &size)` | Dirección y tamaño de una asignación con nombre. |
| `dsm_detach(ptr)` | Suelta una asignación adjuntada sin liberarla. |
| `dsm_free(ptr)` | Libera una asignación para todos. |
| `dsm_get_nodes`, `dsm_get_procs`, `dsm_get_stats`, `dsm_get_allocs`, `dsm_get_page_table` | Consultas de un nodo o de todo el clúster (`DSM_ALL_NODES`). |
| `dsm_node_id`, `dsm_thread_register`/`unregister` | Nodo del proceso; registro opcional de hilos (cada hilo toma su lugar solo en su primer fallo). |
| `dsm_last_error`, `dsm_strerror` | Errores. |

Las funciones que devuelven `int` dan `DSM_OK` (0) o un código negativo; las que devuelven puntero dan `NULL` y el motivo se consulta con `dsm_last_error()`.

Ejemplo mínimo:

``` c
#include "dsm.h"

int main(void) {
    if (dsm_init("dsm.conf", DSM_NODE_AUTO) != DSM_OK) return 1;
    double* datos = dsm_alloc(100000 * sizeof(double), "datos");   // en vez de malloc
    if (!datos) return 1;
    datos[99999] = 3.14;       // las páginas de otros nodos llegan solas al usarlas
    dsm_free(datos);           // en vez de free
    return dsm_shutdown() != DSM_OK;
}
```

Sobre las asignaciones:

- Una asignación es un tramo **contiguo** de páginas. Solo cuentan las páginas de los nodos
  en línea, y un tramo no puede saltar sobre un nodo que no está.
- Al terminar un proceso (`dsm_shutdown`, o caída de su nodo) se liberan sus asignaciones sin nombre. Las que tienen nombre siguen hasta que alguien llame a `dsm_free`, siempre que sus páginas estén en nodos que sigan en línea los datos viven en los homes, y como cada proceso es un nodo, una asignación que quedó en las páginas de su creador desaparece con él.
- `dsm_free` de quien adjuntó la libera para todos; para soltarla sin borrarla está `dsm_detach`.
- Si dos nodos piden las mismas páginas a la vez, uno gana y el otro vuelve a buscar.
- Los hilos creados con `pthread_create` usan la memoria DSM sin registrarse, cada uno ocupa uno de los `max_threads` lugares en su primer fallo de página, y el lugar de un hilo que terminó se reutiliza. Puede haber más hilos en total que `max_threads`, pero no más a la vez.


## Aplicaciones de validación

Dos aplicaciones independientes, bajadas de sus repositorios y adaptadas al API con el cambio mínimo: `malloc`/`free` pasan a `dsm_alloc`/`dsm_free`, más `dsm_init` al inicio y `dsm_shutdown` al final.

| App | Origen | Memoria | Validación |
|---|---|---|---|
| Difusión de calor (Laplace por Jacobi, pthreads), `apps/heat/` | [Hugo-Souza/ppd-ep2](https://github.com/Hugo-Souza/ppd-ep2) | dos mallas N × N de `double` (N=2048: 64 MiB) | `grid_pth.txt` idéntico al del original |
| Radix Sort (compara qsort, merge sort, radix y radix paralelo), `apps/radix_sort/` | [983/RadixSort](https://github.com/983/RadixSort) | 4 arreglos de hasta 4M enteros (64 MiB) | los `assert` del original omprueban que los 4 algoritmos coinciden |

Ejecución en una máquina (clúster de `apps/dsm_apps.conf`: 4 nodos de 32 MiB):

``` bash
make && make apps
./dsm_system apps/dsm_apps.conf 0                                  # terminal 1
./dsm_system apps/dsm_apps.conf 1                                  # terminal 2
DSM_CONF=apps/dsm_apps.conf ./apps/heat/laplace_dsm 2048 4         # terminal 3 (toma el nodo 2)
DSM_CONF=apps/dsm_apps.conf ./apps/radix_sort/radix_dsm            # terminal 4 (toma el nodo 3)
```

## Pruebas

Comandos ejecutados desde la raíz del repositorio:
PENDIENTE.

Tabla comparativa con los resultados:
PENDIENMTE.

