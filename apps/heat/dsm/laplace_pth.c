/*
    This program solves Laplace's equation on a regular 2D grid using simple Jacobi iteration.

    The stencil calculation stops when  iter > ITER_MAX
*/
#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <sys/time.h>
#include <pthread.h>
#include "dsm.h"

#define ITER_MAX 3000 // number of maximum iterations
#define CONV_THRESHOLD 1.0e-5f // threshold of convergence

// matrix to be solved
double **grid;

// auxiliary matrix
double **new_grid;

// size of each side of the grid
int size;

// number of threads
int num_threads;

// return the maximum value
double max(double a, double b){
    if(a > b)
        return a;
    return b;
}

// return the absolute value of a number
double absolute(double num){
    if(num < 0)
        return -1.0 * num;
    return num;
}

// allocate memory for the grid
void allocate_memory(){
    grid = (double **) dsm_alloc(size * sizeof(double *), "grid");
    new_grid = (double **) dsm_alloc(size * sizeof(double *), "new_grid");
    if (!grid || !new_grid){
        fprintf(stderr, "dsm_alloc: %s\n", dsm_strerror(dsm_last_error()));
        exit(1);
    }

    for(int i = 0; i < size; i++){
        grid[i] = (double *) dsm_alloc(size * sizeof(double), "grid_row");
        new_grid[i] = (double *) dsm_alloc(size * sizeof(double), "new_grid_row");
        if (!grid[i] || !new_grid[i]){
            fprintf(stderr, "dsm_alloc: %s\n", dsm_strerror(dsm_last_error()));
            exit(1);
        }
    }
}

// initialize the grid
void initialize_grid(){
    // seed for random generator
    srand(10);

    int linf = size / 2;
    int lsup = linf + size / 10;
    for (int i = 0; i < size; i++){
        for (int j = 0; j < size; j++){
            // inicializa região de calor no centro do grid
            if ( i>=linf && i < lsup && j>=linf && j<lsup)
                grid[i][j] = 100;
            else
               grid[i][j] = 0;
            new_grid[i][j] = 0.0;
        }
    }
}

// save the grid in a file
void save_grid(){

    char file_name[30];
    sprintf(file_name, "grid_pth.txt");

    // save the result
    FILE *file;
    file = fopen(file_name, "w");

    for(int i = 0; i < size; i++){
        for(int j = 0; j < size; j++){
            fprintf(file, "%lf ", grid[i][j]);
        }
        fprintf(file, "\n");
    }

    fclose(file);
}


// function declaration
pthread_barrier_t barrier;
pthread_barrier_t barrier2;
void *calculate_laplace(void *);


int main(int argc, char *argv[]){

    if(argc != 3){
        printf("Usage: ./laplace_seq N\n");
        printf("N: The size of each side of the domain (grid)\n");
        printf("T: The number of threads\n");
        exit(-1);
    }

    // variables to measure execution time
    struct timeval time_start;
    struct timeval time_end;

    size = atoi(argv[1]);
    num_threads = atoi(argv[2]);

    int rc = dsm_init(NULL, DSM_NODE_AUTO);
    if (rc != DSM_OK){
        fprintf(stderr, "dsm_init: %s\n", dsm_strerror(rc));
        exit(1);
    }

    // allocate memory to the grid (matrix)
    allocate_memory();

    // set grid initial conditions
    initialize_grid();

    // create an array of p_threads 
    pthread_t threads[num_threads];
   
    // store each thread ID
    int t_id[num_threads];

    int iter = 0;

    printf("Jacobi relaxation calculation: %d x %d grid\n", size, size);

    // get the start time
    gettimeofday(&time_start, NULL);

    pthread_barrier_init(&barrier, NULL, num_threads);
    pthread_barrier_init(&barrier2, NULL, num_threads);

    // Jacobi iteration
    // This loop will end if either the maximum change reaches below a set threshold (convergence)
    // or a fixed number of maximum iterations have completed
    
        
    // create the threads
    for(int i = 0; i < num_threads; i++){
        t_id[i] = i;
        pthread_create(&threads[i], NULL, calculate_laplace, (void *) &t_id[i]);
    }

    for(int i = 0; i < num_threads; i++){
        pthread_join(threads[i], NULL);
    }
    

    

    // get the end time
    gettimeofday(&time_end, NULL);

    double exec_time = (double) (time_end.tv_sec - time_start.tv_sec) +
                       (double) (time_end.tv_usec - time_start.tv_usec) / 1000000.0;

    //save the final grid in file
    save_grid();


    printf("Kernel executed in %lf seconds with %d iterations \n", exec_time, iter);

    dsm_shutdown();
    return 0;
}


void *calculate_laplace(void *args){

    // thread id
    int id = *(int *) args;
    // calculate the chunk size
    int chunk = size / num_threads;
    
    // calcute begin and end step of the thread
    int begin = id * chunk;
    int end = begin + chunk;

    int iter = 0;

    // the last thread might have more work
    // if num_steps % num_threads != 0
    if( id == num_threads-1 )
        end = size-2;

    while ( iter <= ITER_MAX ) {
        // calculates the Laplace equation to determine each cell's next value
        // kernel 1

        for( int i = begin+1; i <= end; i++) {
            for(int j = 1; j < size-1; j++) {

                new_grid[i][j] = 0.25 * (grid[i][j+1] + grid[i][j-1] +
                                            grid[i-1][j] + grid[i+1][j]);

            }
        }

        pthread_barrier_wait(&barrier);


        for( int i = begin+1; i <= end; i++) {
            for( int j = 1; j < size-1; j++) {
                grid[i][j] = new_grid[i][j];
            }
        }
        
        pthread_barrier_wait(&barrier2); 
        iter++;
    }

       
    pthread_exit(NULL);
}
