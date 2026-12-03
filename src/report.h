// Interfaz de los informes de la consola (report.c): resumen global en texto y página HTML
#ifndef REPORT_H
#define REPORT_H

// Imprime el resumen de uso del clúster: memoria por nodo, reparto de las asignaciones de
// cada proceso entre los nodos y totales de las métricas. 0, o -1 si no se pudo consultar.
int report_summary(void);

// Escribe en path una página HTML con el resumen, los procesos, las asignaciones y una sección
// por nodo con sus métricas y su tabla de páginas. 0, o -1 si no se pudo consultar o escribir.
int report_html(const char* path);

#endif
