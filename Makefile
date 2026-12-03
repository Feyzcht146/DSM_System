CC      = gcc
CFLAGS  = -std=gnu11 -Wall -Wextra -g
LDFLAGS = -pthread

# Biblioteca del DSM: todo src/ menos el programa del nodo
LIB_OBJ = src/config.o src/pager.o src/coherence.o src/alloc.o src/stats.o src/node.o src/network.o src/dsm.o
LIB  = libdsm.a
BIN  = dsm_system
CONF = dsm.conf

# Aplicaciones de validación: la original tal cual (para comparar) y la versión DSM
APPS = apps/radix_sort/radix_original apps/radix_sort/radix_dsm \
       apps/heat/laplace_original apps/heat/laplace_dsm

.PHONY: all run clean apps

all: $(LIB) $(BIN)

$(LIB): $(LIB_OBJ)
	ar rcs $@ $^

# report.o (summary y html) solo lo usa la consola: no va en la biblioteca
$(BIN): src/main.o src/report.o $(LIB)
	$(CC) $(CFLAGS) $^ -o $@ $(LDFLAGS)

# recompila si cambia el .c o algún .h
src/%.o: src/%.c src/*.h include/*.h
	$(CC) $(CFLAGS) -Iinclude -c $< -o $@

run: $(BIN)
	./$(BIN) $(CONF)

apps: $(APPS)

apps/radix_sort/radix_original: apps/radix_sort/original/main.c
	$(CC) -O2 $< -o $@ $(LDFLAGS)

apps/radix_sort/radix_dsm: apps/radix_sort/dsm/main.c $(LIB) include/dsm.h
	$(CC) -O2 -Iinclude $< $(LIB) -o $@ $(LDFLAGS)

apps/heat/laplace_original: apps/heat/original/laplace_pth.c
	$(CC) -O2 $< -o $@ $(LDFLAGS) -lm

apps/heat/laplace_dsm: apps/heat/dsm/laplace_pth.c $(LIB) include/dsm.h
	$(CC) -O2 -Iinclude $< $(LIB) -o $@ $(LDFLAGS) -lm

clean:
	rm -f src/*.o $(LIB) $(BIN) $(APPS)
