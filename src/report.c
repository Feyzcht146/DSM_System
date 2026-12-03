// Informes de la consola (órdenes summary y html). Solo usan la API pública (dsm.h), como lo
// haría cualquier aplicación: cada informe toma primero una snapshot del clúster (nodos, métricas,
// procesos y asignaciones) y después la imprime en texto o la escribe como página HTML.
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "dsm.h"
#include "report.h"

// ----- snapshot del clúster -----

static int self_node;
static dsm_node_info_t* nodes;      // un elemento por nodo de dsm.conf
static int n_nodes;
static dsm_stats_t* node_stats;     // métricas de cada nodo en línea
static int* has_stats;              // 1 si node_stats[i] es válido
static dsm_stats_t* procs;          // procesos en ejecución y terminados
static int n_procs;
static dsm_alloc_info_t* allocs;    // asignaciones de todo el clúster
static int n_allocs;

// Reparto de las páginas asignadas: un grupo por proceso (nodo + pid) y, por cada grupo,
// cuántas de sus páginas aporta cada nodo (group_pages[g * n_nodes + nodo])
static int* group_node;
static int* group_pid;
static uint32_t* group_pages;
static int n_groups;

static void release_snapshot(void) {
    free(nodes);
    free(node_stats);
    free(has_stats);
    free(procs);
    free(allocs);
    free(group_node);
    free(group_pid);
    free(group_pages);
    nodes = NULL; node_stats = NULL; has_stats = NULL; procs = NULL; allocs = NULL;
    group_node = NULL; group_pid = NULL; group_pages = NULL;
    n_nodes = n_procs = n_allocs = n_groups = 0;
}

// Páginas de la asignación a que caen en el rango del nodo n: la intersección de los dos
static uint32_t pages_in_node(const dsm_alloc_info_t* a, const dsm_node_info_t* n) {
    uint32_t begin = a->first_page > n->first_page ? a->first_page : n->first_page;
    uint32_t a_end = a->first_page + a->n_pages, n_end = n->first_page + n->n_pages;
    uint32_t end = a_end < n_end ? a_end : n_end;
    return end > begin ? end - begin : 0;
}

// Agrupa las asignaciones por proceso y cuenta sus páginas en cada nodo
static int build_groups(void) {
    group_node = calloc((size_t)n_allocs + 1, sizeof *group_node);
    group_pid = calloc((size_t)n_allocs + 1, sizeof *group_pid);
    group_pages = calloc(((size_t)n_allocs + 1) * (size_t)n_nodes, sizeof *group_pages);
    if (!group_node || !group_pid || !group_pages) return -1;
    for (int i = 0; i < n_allocs; i++) {
        int g = 0;
        while (g < n_groups && (group_node[g] != allocs[i].node || group_pid[g] != allocs[i].pid)) g++;
        if (g == n_groups) {
            group_node[g] = allocs[i].node;
            group_pid[g] = allocs[i].pid;
            n_groups++;
        }
        for (int id = 0; id < n_nodes; id++)
            group_pages[g * n_nodes + id] += pages_in_node(&allocs[i], &nodes[id]);
    }
    return 0;
}

// Consulta todo lo que muestran los informes. 0, o -1 si el DSM no responde.
static int take_snapshot(void) {
    release_snapshot();
    self_node = dsm_node_id();
    int count = dsm_get_nodes(NULL, 0);
    if (self_node < 0 || count <= 0) return -1;

    n_nodes = count;
    nodes = calloc((size_t)n_nodes, sizeof *nodes);
    node_stats = calloc((size_t)n_nodes, sizeof *node_stats);
    has_stats = calloc((size_t)n_nodes, sizeof *has_stats);
    procs = calloc((size_t)n_nodes, sizeof *procs);
    if (!nodes || !node_stats || !has_stats || !procs) return -1;
    dsm_get_nodes(nodes, n_nodes);

    for (int id = 0; id < n_nodes; id++)
        if (nodes[id].status == DSM_NODE_ONLINE) has_stats[id] = dsm_get_stats(id, &node_stats[id]) == DSM_OK;

    n_procs = dsm_get_procs(procs, n_nodes);
    if (n_procs < 0) n_procs = 0;
    if (n_procs > n_nodes) n_procs = n_nodes;

    // Primero cuántas hay, para reservar; si entre las dos consultas aparece otra, se ignora
    int total = dsm_get_allocs(DSM_ALL_NODES, NULL, 0);
    if (total < 0) total = 0;
    allocs = calloc((size_t)total + 1, sizeof *allocs);
    if (!allocs) return -1;
    n_allocs = dsm_get_allocs(DSM_ALL_NODES, allocs, total);
    if (n_allocs < 0) n_allocs = 0;
    if (n_allocs > total) n_allocs = total;
    return build_groups();
}

// Programa del proceso pid del nodo node, o "?" si ya no está en la lista de procesos
static const char* program_of(int node, int pid) {
    for (int i = 0; i < n_procs; i++)
        if (procs[i].node == node && procs[i].pid == pid) return procs[i].program;
    return "?";
}

// Páginas usadas de un nodo en línea: de sus métricas o, si no respondió, de su último latido
static uint32_t used_pages(int id) {
    if (has_stats[id]) return node_stats[id].used_pages;
    return nodes[id].n_pages - nodes[id].free_pages;
}

// Porcentaje de part sobre total (0 si total es 0)
static double percent(uint64_t part, uint64_t total) {
    return total ? 100.0 * (double)part / (double)total : 0.0;
}

// Métricas sumadas de todos los procesos de la lista (en ejecución y terminados)
static void sum_procs(dsm_stats_t* sum, int* running) {
    memset(sum, 0, sizeof *sum);
    *running = 0;
    for (int i = 0; i < n_procs; i++) {
        const dsm_stats_t* p = &procs[i];
        if (p->state == DSM_PROC_RUNNING) (*running)++;
        sum->read_faults += p->read_faults;
        sum->write_faults += p->write_faults;
        sum->pages_sent += p->pages_sent;
        sum->pages_received += p->pages_received;
        sum->inval_sent += p->inval_sent;
        sum->inval_received += p->inval_received;
        sum->msgs_sent += p->msgs_sent;
        sum->msgs_received += p->msgs_received;
        sum->bytes_sent += p->bytes_sent;
        sum->bytes_received += p->bytes_received;
        sum->fault_ns_total += p->fault_ns_total;
        if (p->fault_ns_max > sum->fault_ns_max) sum->fault_ns_max = p->fault_ns_max;
    }
}

// Latencia media de los fallos en microsegundos
static double mean_fault_us(const dsm_stats_t* s) {
    uint64_t faults = s->read_faults + s->write_faults;
    return faults ? (double)s->fault_ns_total / 1000.0 / (double)faults : 0.0;
}

// ----- resumen en texto -----

int report_summary(void) {
    static const char* status[] = { "desconocido", "en linea", "fuera de linea" };
    if (take_snapshot()) {
        release_snapshot();
        return -1;
    }

    printf("resumen del cluster consultado desde el nodo %d\n", self_node);
    printf("nodo  estado          paginas   usadas   libres     uso  proceso\n");
    uint64_t total_pages = 0, used_total = 0, online_pages = 0;
    int online = 0;
    for (int id = 0; id < n_nodes; id++) {
        const dsm_node_info_t* n = &nodes[id];
        total_pages += n->n_pages;
        if (n->status != DSM_NODE_ONLINE) {
            printf("%-4d  %-14s  %7u        -        -       -\n", id, status[n->status], n->n_pages);
            continue;
        }
        uint32_t used = used_pages(id);
        online++;
        online_pages += n->n_pages;
        used_total += used;
        printf("%-4d  %-14s  %7u  %7u  %7u  %5.1f%%", id, status[n->status], n->n_pages, used,
               n->n_pages - used, percent(used, n->n_pages));
        if (has_stats[id]) printf("  pid=%d %s", node_stats[id].pid, node_stats[id].program);
        printf("\n");
    }
    uint64_t page_bytes = nodes[0].n_pages ? nodes[0].memory_bytes / nodes[0].n_pages : 0;
    printf("memoria: %d de %d nodos en linea, %lu de %lu paginas disponibles (%lu bytes)\n",
           online, n_nodes, (unsigned long)online_pages, (unsigned long)total_pages,
           (unsigned long)(online_pages * page_bytes));
    printf("         %lu paginas usadas (%.1f%%), %lu libres (%lu bytes)\n",
           (unsigned long)used_total, percent(used_total, online_pages),
           (unsigned long)(online_pages - used_total), (unsigned long)((online_pages - used_total) * page_bytes));

    uint64_t alloc_pages = 0;
    for (int i = 0; i < n_allocs; i++) alloc_pages += allocs[i].n_pages;
    printf("asignaciones: %d, %lu paginas, de %d procesos; paginas de cada proceso por nodo:\n",
           n_allocs, (unsigned long)alloc_pages, n_groups);
    for (int g = 0; g < n_groups; g++) {
        printf("  nodo %d pid=%d %s:", group_node[g], group_pid[g], program_of(group_node[g], group_pid[g]));
        for (int id = 0; id < n_nodes; id++)
            if (group_pages[g * n_nodes + id]) printf(" nodo%d=%u", id, group_pages[g * n_nodes + id]);
        printf("\n");
    }

    dsm_stats_t sum;
    int running;
    sum_procs(&sum, &running);
    printf("metricas sumadas de %d procesos (%d en ejecucion, %d terminados):\n", n_procs, running, n_procs - running);
    printf("    fallos: %lu lectura, %lu escritura; latencia media %.1f us, maxima %.1f us\n",
           (unsigned long)sum.read_faults, (unsigned long)sum.write_faults, mean_fault_us(&sum),
           sum.fault_ns_max / 1000.0);
    printf("    paginas: %lu enviadas, %lu recibidas; invalidaciones: %lu enviadas, %lu recibidas\n",
           (unsigned long)sum.pages_sent, (unsigned long)sum.pages_received,
           (unsigned long)sum.inval_sent, (unsigned long)sum.inval_received);
    printf("    mensajes: %lu enviados (%lu bytes), %lu recibidos (%lu bytes)\n",
           (unsigned long)sum.msgs_sent, (unsigned long)sum.bytes_sent,
           (unsigned long)sum.msgs_received, (unsigned long)sum.bytes_received);
    printf("ok resumen de %d nodos\n", n_nodes);
    release_snapshot();
    return 0;
}

// ----- página HTML -----

// Escribe un texto escapando los caracteres especiales de HTML (lee a lo sumo max bytes)
static void html_text(FILE* f, const char* s, size_t max) {
    for (size_t i = 0; i < max && s[i]; i++) {
        if (s[i] == '<') fputs("&lt;", f);
        else if (s[i] == '>') fputs("&gt;", f);
        else if (s[i] == '&') fputs("&amp;", f);
        else if (s[i] == '"') fputs("&quot;", f);
        else fputc(s[i], f);
    }
}

// Celda con una barra horizontal del porcentaje de uso
static void html_bar(FILE* f, double pct) {
    fprintf(f, "<td><div class=\"bar\"><div style=\"width:%.1f%%\"></div></div>%.1f%%</td>", pct, pct);
}

// Fila de la tabla de procesos con todas sus métricas
static void html_proc_row(FILE* f, const dsm_stats_t* s) {
    fprintf(f, "<tr><td>%d</td><td>%d</td><td>", s->node, s->pid);
    html_text(f, s->program, sizeof s->program);
    fprintf(f, "</td><td>%s</td><td>%.1f s</td><td>%u</td><td>%u / %u</td>"
               "<td>%lu</td><td>%lu</td><td>%.1f</td><td>%.1f</td><td>%lu / %lu</td><td>%lu / %lu</td>"
               "<td>%lu / %lu</td><td>%lu / %lu</td></tr>\n",
            s->state == DSM_PROC_RUNNING ? "en ejecución" : "terminado", s->uptime_ms / 1000.0, s->threads,
            s->used_pages, s->total_pages, (unsigned long)s->read_faults, (unsigned long)s->write_faults,
            mean_fault_us(s), s->fault_ns_max / 1000.0,
            (unsigned long)s->pages_sent, (unsigned long)s->pages_received,
            (unsigned long)s->inval_sent, (unsigned long)s->inval_received,
            (unsigned long)s->msgs_sent, (unsigned long)s->msgs_received,
            (unsigned long)s->bytes_sent, (unsigned long)s->bytes_received);
}

static const char* proc_header =
    "<tr><th>nodo</th><th>pid</th><th>programa</th><th>estado</th><th>tiempo</th><th>hilos</th>"
    "<th>páginas usadas / total</th><th>fallos lectura</th><th>fallos escritura</th>"
    "<th>latencia media (us)</th><th>latencia máx. (us)</th><th>páginas env. / rec.</th>"
    "<th>invalidaciones env. / rec.</th><th>mensajes env. / rec.</th><th>bytes env. / rec.</th></tr>\n";

// Sección de un nodo: sus métricas y su tabla de páginas (pages: búfer de max elementos)
static void html_node(FILE* f, int id, dsm_page_info_t* pages, int max) {
    static const char local_names[] = { 'I', 'S', 'M' };
    static const char* dir_names[] = { "UNCACHED", "SHARED", "MODIFIED" };
    const dsm_node_info_t* n = &nodes[id];
    fprintf(f, "<section id=\"nodo-%d\"><h2>Nodo %d</h2>\n<p>", id, id);
    html_text(f, n->host, sizeof n->host);
    fprintf(f, ", puertos %u (datos) y %u (latido), %lu bytes, páginas %u a %u.</p>\n",
            n->data_port, n->hb_port, (unsigned long)n->memory_bytes, n->first_page, n->first_page + n->n_pages - 1);
    if (n->status != DSM_NODE_ONLINE || !has_stats[id]) {
        fprintf(f, "<p class=\"off\">Fuera de línea: no hay datos actuales de este nodo.</p></section>\n");
        return;
    }
    fprintf(f, "<table>%s", proc_header);
    html_proc_row(f, &node_stats[id]);
    fprintf(f, "</table>\n");

    int count = dsm_get_page_table(id, pages, max);
    if (count < 0) count = 0;
    fprintf(f, "<details><summary>Tabla de páginas del nodo %d: %d páginas en uso</summary>\n<table>"
               "<tr><th>página</th><th>home</th><th>copia local</th><th>directorio</th><th>dueño (M)</th>"
               "<th>copias</th><th>asignación</th><th>orden</th><th>pid</th><th>nodo del proceso</th></tr>\n",
            id, count);
    for (int i = 0; i < count && i < max; i++) {
        const dsm_page_info_t* p = &pages[i];
        int is_home = p->home == p->node;
        fprintf(f, "<tr><td>%u</td><td>%d</td><td>%c</td><td>%s</td><td>", p->page, p->home,
                local_names[p->local_state], is_home ? dir_names[p->dir_state] : "-");
        if (is_home && p->dir_state == 2) fprintf(f, "%d", p->owner);
        fprintf(f, "</td><td>");
        for (int c = 0, first = 1; is_home && c < 64; c++)
            if (p->copyset >> c & 1) { fprintf(f, first ? "%d" : ", %d", c); first = 0; }
        if (p->alloc_id) fprintf(f, "</td><td>%08x</td><td>%u</td><td>%d</td><td>%d</td></tr>\n",
                                 p->alloc_id, p->alloc_order, p->alloc_pid, p->alloc_node);
        else fprintf(f, "</td><td>libre</td><td></td><td></td><td></td></tr>\n");
    }
    fprintf(f, "</table></details></section>\n");
}

int report_html(const char* path) {
    static const char* status[] = { "desconocido", "en línea", "fuera de línea" };
    if (take_snapshot()) {
        release_snapshot();
        return -1;
    }
    FILE* f = fopen(path, "w");
    if (!f) {
        release_snapshot();
        return -1;
    }
    char when[64];
    time_t now = time(NULL);
    struct tm tm;
    localtime_r(&now, &tm);
    strftime(when, sizeof when, "%Y-%m-%d %H:%M:%S", &tm);

    fprintf(f, "<!DOCTYPE html>\n<html lang=\"es\"><head><meta charset=\"utf-8\">"
               "<title>DSM - nodo %d</title>\n<style>"
               "body{font-family:sans-serif;margin:16px;color:#222;background:#fff}"
               "table{border-collapse:collapse;margin:8px 0 16px}"
               "th,td{border:1px solid #bbb;padding:3px 7px;text-align:right;font-size:13px}"
               "th{background:#eee}td:first-child,th:first-child{text-align:left}"
               ".bar{display:inline-block;width:90px;height:9px;background:#ddd;margin-right:6px}"
               ".bar div{height:9px;background:#3a7bd5}.off{color:#a33}"
               "section{border-top:2px solid #ccc;margin-top:18px}summary{cursor:pointer;margin:6px 0}"
               "</style></head><body>\n", self_node);
    fprintf(f, "<h1>DSM: estado del clúster</h1>\n<p>Generado por el nodo %d el %s. "
               "Para actualizar, repita la orden <code>html</code> en la consola del nodo.</p>\n<p>Nodos:",
            self_node, when);
    for (int id = 0; id < n_nodes; id++) fprintf(f, " <a href=\"#nodo-%d\">nodo %d</a>", id, id);
    fprintf(f, "</p>\n");

    // Resumen de memoria por nodo
    fprintf(f, "<h2>Memoria por nodo</h2>\n<table><tr><th>nodo</th><th>host</th><th>estado</th>"
               "<th>páginas</th><th>usadas</th><th>libres</th><th>uso</th><th>proceso</th></tr>\n");
    uint64_t online_pages = 0, used_total = 0;
    for (int id = 0; id < n_nodes; id++) {
        const dsm_node_info_t* n = &nodes[id];
        fprintf(f, "<tr><td><a href=\"#nodo-%d\">%d</a></td><td>", id, id);
        html_text(f, n->host, sizeof n->host);
        fprintf(f, "</td><td>%s</td><td>%u</td>", status[n->status], n->n_pages);
        if (n->status != DSM_NODE_ONLINE) {
            fprintf(f, "<td>-</td><td>-</td><td>-</td><td></td></tr>\n");
            continue;
        }
        uint32_t used = used_pages(id);
        online_pages += n->n_pages;
        used_total += used;
        fprintf(f, "<td>%u</td><td>%u</td>", used, n->n_pages - used);
        html_bar(f, percent(used, n->n_pages));
        fprintf(f, "<td>");
        if (has_stats[id]) {
            fprintf(f, "%d ", node_stats[id].pid);
            html_text(f, node_stats[id].program, sizeof node_stats[id].program);
        }
        fprintf(f, "</td></tr>\n");
    }
    fprintf(f, "<tr><th>total en línea</th><th></th><th></th><th>%lu</th><th>%lu</th><th>%lu</th>",
            (unsigned long)online_pages, (unsigned long)used_total, (unsigned long)(online_pages - used_total));
    html_bar(f, percent(used_total, online_pages));
    fprintf(f, "<th></th></tr></table>\n");

    // Reparto de las páginas de cada proceso entre los nodos
    fprintf(f, "<h2>Páginas asignadas de cada proceso, por nodo</h2>\n<table><tr><th>proceso</th>");
    for (int id = 0; id < n_nodes; id++) fprintf(f, "<th>nodo %d</th>", id);
    fprintf(f, "<th>total</th></tr>\n");
    for (int g = 0; g < n_groups; g++) {
        uint32_t total = 0;
        fprintf(f, "<tr><td>nodo %d, pid %d, ", group_node[g], group_pid[g]);
        html_text(f, program_of(group_node[g], group_pid[g]), 32);
        fprintf(f, "</td>");
        for (int id = 0; id < n_nodes; id++) {
            fprintf(f, "<td>%u</td>", group_pages[g * n_nodes + id]);
            total += group_pages[g * n_nodes + id];
        }
        fprintf(f, "<td>%u</td></tr>\n", total);
    }
    fprintf(f, "</table>\n");

    // Procesos y totales
    dsm_stats_t sum;
    int running;
    sum_procs(&sum, &running);
    fprintf(f, "<h2>Procesos (%d en ejecución, %d terminados)</h2>\n<table>%s", running, n_procs - running, proc_header);
    for (int i = 0; i < n_procs; i++) html_proc_row(f, &procs[i]);
    fprintf(f, "<tr><th>total</th><th></th><th></th><th></th><th></th><th></th><th></th><th>%lu</th><th>%lu</th>"
               "<th>%.1f</th><th>%.1f</th><th>%lu / %lu</th><th>%lu / %lu</th><th>%lu / %lu</th><th>%lu / %lu</th></tr>"
               "</table>\n",
            (unsigned long)sum.read_faults, (unsigned long)sum.write_faults, mean_fault_us(&sum),
            sum.fault_ns_max / 1000.0, (unsigned long)sum.pages_sent, (unsigned long)sum.pages_received,
            (unsigned long)sum.inval_sent, (unsigned long)sum.inval_received,
            (unsigned long)sum.msgs_sent, (unsigned long)sum.msgs_received,
            (unsigned long)sum.bytes_sent, (unsigned long)sum.bytes_received);

    // Asignaciones del clúster, en orden de página
    fprintf(f, "<details><summary><b>Asignaciones del clúster: %d</b></summary>\n<table><tr><th>id</th>"
               "<th>páginas</th><th>cantidad</th><th>dirección</th><th>pid</th><th>nodo</th><th>etiqueta o nombre</th>"
               "</tr>\n", n_allocs);
    for (int i = 0; i < n_allocs; i++) {
        const dsm_alloc_info_t* a = &allocs[i];
        fprintf(f, "<tr><td>%08x</td><td>%u - %u</td><td>%u</td><td>%p</td><td>%d</td><td>%d</td><td>",
                a->id, a->first_page, a->first_page + a->n_pages - 1, a->n_pages, a->addr, a->pid, a->node);
        html_text(f, a->tag, sizeof a->tag);
        fprintf(f, "%s</td></tr>\n", a->named ? " (con nombre)" : "");
    }
    fprintf(f, "</table></details>\n");

    // Una sección por nodo, con su tabla de páginas
    uint32_t max = 0;
    for (int id = 0; id < n_nodes; id++) max += nodes[id].n_pages;
    dsm_page_info_t* pages = malloc(((size_t)max + 1) * sizeof *pages);
    for (int id = 0; pages && id < n_nodes; id++) html_node(f, id, pages, (int)max);
    free(pages);

    fprintf(f, "</body></html>\n");
    int rc = fclose(f) == 0 ? 0 : -1;
    release_snapshot();
    return rc;
}
