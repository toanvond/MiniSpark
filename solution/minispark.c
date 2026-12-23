#define _GNU_SOURCE
#include "minispark.h"
#include "stdio.h"
#include "stdlib.h"
#include "stdarg.h"
#include "sched.h"
#define MAX_QUEUE_SIZE 1024

typedef struct {
  Task* queue[MAX_QUEUE_SIZE];
  int head, tail, queue_size;

  pthread_mutex_t lock;
  pthread_cond_t not_empty;
  pthread_cond_t not_full;

  pthread_t* threads;
  int numthreads;

  int isTearDown;
} ThreadPool;

ThreadPool pool;
RDD* finalRDD;

typedef struct {
  TaskMetric* queue[MAX_QUEUE_SIZE];
  int head, tail, queue_size;
  
  pthread_mutex_t lock;
  pthread_cond_t not_empty;
  pthread_cond_t not_full;

  pthread_t thread;

  int isTearDown;
} MetricQueue;

MetricQueue metricQ;

// Working with metrics...
// Recording the current time in a `struct timespec`:
//    clock_gettime(CLOCK_MONOTONIC, &metric->created);
// Getting the elapsed time in microseconds between two timespecs:
//    duration = TIME_DIFF_MICROS(metric->created, metric->scheduled);
// Use `print_formatted_metric(...)` to write a metric to the logfile. 
void print_formatted_metric(TaskMetric* metric, FILE* fp) {
  fprintf(fp, "RDD %p Part %d Trans %d -- creation %10jd.%06ld, scheduled %10jd.%06ld, execution (usec) %ld\n",
	  metric->rdd, metric->pnum, metric->rdd->trans,
	  metric->created.tv_sec, metric->created.tv_nsec / 1000,
	  metric->scheduled.tv_sec, metric->scheduled.tv_nsec / 1000,
	  metric->duration);
}

void* monitor_thread(void* arg) {
  FILE* fp = fopen("metrics.log", "w");
  if (!fp) {
    perror("fopen metrics.log");
    return NULL;
  }

  while (1) {
    pthread_mutex_lock(&metricQ.lock);
    //sleep while the monitor queue is empty
    while (metricQ.queue_size == 0 && !metricQ.isTearDown) {
      pthread_cond_wait(&metricQ.not_empty, &metricQ.lock);
    }

    if (metricQ.isTearDown && metricQ.queue_size == 0) {
      pthread_mutex_unlock(&metricQ.lock);
      break;
    }

    TaskMetric* metric = metricQ.queue[metricQ.head];
    metricQ.head = (metricQ.head + 1) % MAX_QUEUE_SIZE;
    metricQ.queue_size--;
    
    pthread_cond_signal(&metricQ.not_full);
    pthread_mutex_unlock(&metricQ.lock);
    print_formatted_metric(metric, fp);
    free(metric);
  }
  fclose(fp);
  return NULL;
}

void metric_queue_init() {
  pthread_mutex_init(&metricQ.lock, NULL);
  pthread_cond_init(&metricQ.not_empty, NULL);
  pthread_cond_init(&metricQ.not_full, NULL);
  metricQ.head = metricQ.tail = metricQ.queue_size = 0;
  metricQ.isTearDown = 0;

  //init monitor thread
  pthread_create(&metricQ.thread, NULL, monitor_thread, NULL);
}

void metric_queue_submit(Task* task) {
  pthread_mutex_lock(&metricQ.lock);

  while (metricQ.queue_size == MAX_QUEUE_SIZE) { //sleep when full
    pthread_cond_wait(&metricQ.not_full, &metricQ.lock);
  }
  metricQ.queue[metricQ.tail] = task->metric;
  metricQ.tail = (metricQ.tail + 1) % MAX_QUEUE_SIZE;
  metricQ.queue_size++;
  pthread_cond_signal(&metricQ.not_empty);
  pthread_mutex_unlock(&metricQ.lock);
}

void metric_queue_destroy() { 
  pthread_mutex_lock(&metricQ.lock); 
  metricQ.isTearDown = 1;
  pthread_cond_broadcast(&metricQ.not_empty); //notify all worker threads to break
  pthread_mutex_unlock(&metricQ.lock);
  pthread_join(metricQ.thread, NULL);
}

int max(int a, int b)
{
  return a > b ? a : b;
}

RDD *create_rdd(int numdeps, Transform t, void *fn, ...)
{
  RDD *rdd = malloc(sizeof(RDD));
  if (rdd == NULL)
  {
    printf("error mallocing new rdd\n");
    exit(1);
  }

  va_list args;
  va_start(args, fn);

  int maxpartitions = 0;
  for (int i = 0; i < numdeps; i++)
  {
    RDD *dep = va_arg(args, RDD *);
    rdd->dependencies[i] = dep;
    maxpartitions = max(maxpartitions, dep->partitions->capacity);
    // Add this RDD to dep's next RDD
    dep->next = rdd;
  }
  va_end(args);

  rdd->numdependencies = numdeps;
  rdd->trans = t;
  rdd->fn = fn;

  if (rdd->trans != PARTITIONBY) // for PARTITIONBY we init partition later
    rdd->partitions = list_init(maxpartitions);

  rdd->next = NULL;
  rdd->partitions_done = 0;
  rdd->deps_completed = 0;
  rdd->is_materialized = 0;
  pthread_mutex_init(&rdd->lock, NULL);
  pthread_cond_init(&rdd->cond, NULL);
  return rdd;
}

/* RDD constructors */
RDD *map(RDD *dep, Mapper fn)
{
  return create_rdd(1, MAP, fn, dep);
}

RDD *filter(RDD *dep, Filter fn, void *ctx)
{
  RDD *rdd = create_rdd(1, FILTER, fn, dep);
  rdd->ctx = ctx;
  return rdd;
}

RDD *partitionBy(RDD *dep, Partitioner fn, int numpartitions, void *ctx)
{
  RDD *rdd = create_rdd(1, PARTITIONBY, fn, dep);
  rdd->partitions = list_init(numpartitions);
  rdd->ctx = ctx;
  return rdd;
}

RDD *join(RDD *dep1, RDD *dep2, Joiner fn, void *ctx)
{
  RDD *rdd = create_rdd(2, JOIN, fn, dep1, dep2);
  rdd->ctx = ctx;
  return rdd;
}

/* A special mapper */
void *identity(void *arg)
{
  return arg;
}

/* Special RDD constructor.
 * By convention, this is how we read from input files. */
RDD *RDDFromFiles(char **filenames, int numfiles)
{
  RDD *rdd = malloc(sizeof(RDD));
  rdd->partitions = list_init(numfiles);

  for (int i = 0; i < numfiles; i++)
  {
    FILE *fp = fopen(filenames[i], "r");
    if (fp == NULL) {
      perror("fopen");
      exit(1);
    }
    list_add_elem(rdd->partitions, fp);
  }

  rdd->numdependencies = 0;
  rdd->trans = FILE_BACKED;
  rdd->fn = (void *)identity;
  rdd->next = NULL;
  rdd->partitions_done = 0;
  rdd->deps_completed = 0;
  rdd->is_materialized = 0;
  pthread_mutex_init(&rdd->lock, NULL);
  pthread_cond_init(&rdd->cond, NULL);
  return rdd;
}

void dfs(RDD* rdd) {
  // base case: file backed RDD 
  if (rdd->trans == FILE_BACKED) {
    for (int i = 0; i < rdd->partitions->size; ++i) {
      Task* task = malloc(sizeof(Task));
      task->rdd = rdd;
      task->pnum = i;
      task->metric = malloc(sizeof(TaskMetric));
      task->metric->rdd = rdd;
      task->metric->pnum = i;
      thread_pool_submit(task); //submit to job queue
    }
  } else {
    //init partitions list   
    if (rdd->partitions->size == 0) {
      int num_partitions = rdd->partitions->capacity;
      for (int i = 0; i < num_partitions; ++i)
        list_add_elem(rdd->partitions, list_init(10)); 
    }
    //traverse dependencies
    for (int i = 0; i < rdd->numdependencies; ++i) {
      RDD* dep = rdd->dependencies[i];
      dfs(dep);
    }
  }
}

void execute(RDD* rdd) {
  if (rdd->is_materialized) //don't do again when materialized already
    return;
  finalRDD = rdd;
  dfs(rdd);
  thread_pool_wait(rdd); //main thread wait for worker threads to finish
}

void materialize_partition(Task* task) {
  clock_gettime(CLOCK_MONOTONIC, &task->metric->scheduled); // record the time a worker thread fetches it from the work queue
  RDD* rdd = task->rdd;
  int pnum = task->pnum;
  Transform t = rdd->trans;
  
  if (t == MAP) {
    RDD* parent = rdd->dependencies[0];
    void* input = list_get(parent->partitions, pnum);
    List* output = list_get(rdd->partitions, pnum);
    Mapper fn = (Mapper)rdd->fn;

    if (parent->trans == FILE_BACKED) {
      while (1) {
        void* line = fn(input);
        if (line == NULL) 
          break; //EOF
        list_add_elem(output, line);
      }
      fclose((FILE*)input); // Close the file after reading
    } else {// not file-backed
      list_seek_to_start((List*)input);
      void* item;
      while ((item = list_next(input)) != NULL) {
        void* mapped = fn(item);
        if (mapped != NULL) 
          list_add_elem(output, mapped);
      }
    }
  } else if (t == FILTER) {
    RDD* parent = rdd->dependencies[0];
    List* input = list_get(parent->partitions, pnum);
    List* output = list_get(rdd->partitions, pnum);
    Filter fn = (Filter)rdd->fn;
    void* ctx = rdd->ctx;

    list_seek_to_start(input);
    void* item;
    while ((item = list_next(input)) != NULL) {
      if (fn(item, ctx))
        list_add_elem(output, item);
    }
  } else if (t == PARTITIONBY) {
    RDD* parent = rdd->dependencies[0];
    Partitioner fn = (Partitioner)rdd->fn;
    void* ctx = rdd->ctx;
    List* output = list_get(rdd->partitions, pnum);
    int num_input_par = parent->partitions->size;
    for (int i = 0; i < num_input_par; ++i) {
      List* part = list_get(parent->partitions, i);
      pthread_mutex_lock(&parent->lock);
      list_seek_to_start(part);
      void* item;
      while ((item = list_next(part)) != NULL) {
        int index = fn(item, rdd->partitions->size, ctx);
        if (index == pnum) {
          list_add_elem(output, item);
        }
      }
      pthread_mutex_unlock(&parent->lock);
    }
  } else if (t == JOIN) {
    RDD* left = rdd->dependencies[0];
    RDD* right = rdd->dependencies[1];
    List* lpart = list_get(left->partitions, pnum);
    List* rpart = list_get(right->partitions, pnum);
    List* out = list_get(rdd->partitions, pnum);
    Joiner fn = (Joiner)rdd->fn;
    void* ctx = rdd->ctx;

    list_seek_to_start(lpart);
    void* li;
    while ((li = list_next(lpart)) != NULL) {
      list_seek_to_start(rpart);
      void* ri;
      while ((ri = list_next(rpart)) != NULL) {
        void* joined = fn(li, ri, ctx);
        if (joined != NULL) 
          list_add_elem(out, joined);
      }
      free(li);
    }

    list_seek_to_start(rpart);
    void* ri;
    while ((ri = list_next(rpart)) != NULL) {
      free(ri);
    }
  }
  update_partition_stat(rdd);  // notify progress
}

void update_partition_stat(RDD* rdd) {
  pthread_mutex_lock(&rdd->lock);
  rdd->partitions_done++;

  if (rdd->partitions_done == rdd->partitions->size) {
    // signal execute() if it's waiting
    rdd->is_materialized = 1;
    pthread_cond_signal(&rdd->cond);

    // notify next RDD if exists
    if (rdd->next != NULL) {
      RDD* nextRDD = rdd->next;
      pthread_mutex_lock(&nextRDD->lock);
      nextRDD->deps_completed++;
      if (nextRDD->deps_completed == nextRDD->numdependencies) { //all dependencies are materialized, can be added to job queue
        int nparts = nextRDD->partitions->size;
        for (int i = 0; i < nparts; ++i) {
          Task* task = malloc(sizeof(Task));
          task->rdd = nextRDD;
          task->pnum = i;
          task->metric = malloc(sizeof(TaskMetric));
          task->metric->rdd = nextRDD;
          task->metric->pnum = i;
          thread_pool_submit(task);
        }
      }
      pthread_mutex_unlock(&nextRDD->lock);
    }
  }

  pthread_mutex_unlock(&rdd->lock);
}

void* worker_thread(void* arg) {
  while (1) {
    pthread_mutex_lock(&pool.lock);
    //sleep while the job queue is empty
    while (pool.queue_size == 0 && !pool.isTearDown) {
      pthread_cond_wait(&pool.not_empty, &pool.lock);
    }

    if (pool.isTearDown && pool.queue_size == 0) {
      pthread_mutex_unlock(&pool.lock);
      break;
    }

    Task* task = pool.queue[pool.head];
    pool.head = (pool.head + 1) % MAX_QUEUE_SIZE;
    pool.queue_size--;
    
    pthread_cond_signal(&pool.not_full);
    pthread_mutex_unlock(&pool.lock);

    //materialization
    materialize_partition(task);
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    task->metric->duration = TIME_DIFF_MICROS(task->metric->scheduled, now); //record the duration of task's execution
    metric_queue_submit(task);
    free(task);

    pthread_mutex_lock(&pool.lock);
    pthread_mutex_unlock(&pool.lock);
  }
  return NULL;
}

void thread_pool_init(int numthreads) {
  pthread_mutex_init(&pool.lock, NULL);
  pthread_cond_init(&pool.not_empty, NULL);
  pthread_cond_init(&pool.not_full, NULL);

  pool.numthreads = numthreads;
  pool.threads = malloc(numthreads * sizeof(pthread_t));

  for (int i = 0; i < numthreads; i++) {
    pthread_create(&pool.threads[i], NULL, worker_thread, NULL);
  }
}

void thread_pool_submit(Task* task) {
  pthread_mutex_lock(&pool.lock); //hold lock

  while (pool.queue_size == MAX_QUEUE_SIZE) {
    pthread_cond_wait(&pool.not_full, &pool.lock);
  }

  pool.queue[pool.tail] = task;
  clock_gettime(CLOCK_MONOTONIC, &task->metric->created); // record the time that a task is created
  pool.tail = (pool.tail + 1) % MAX_QUEUE_SIZE;
  pool.queue_size++;

  pthread_cond_signal(&pool.not_empty);
  pthread_mutex_unlock(&pool.lock);
}

void thread_pool_destroy() { 
  pthread_mutex_lock(&pool.lock); //hold lock
  pool.isTearDown = 1;
  pthread_cond_broadcast(&pool.not_empty);
  pthread_mutex_unlock(&pool.lock);

  for (int i = 0; i < pool.numthreads; ++i)
    pthread_join(pool.threads[i], NULL);
  metric_queue_destroy();

  //free thread pool and all RDDs
  free(pool.threads);
  if (finalRDD != NULL) {
    free_rdd(finalRDD);
    finalRDD = NULL;
  }
}

void thread_pool_wait(RDD* rdd) {
  pthread_mutex_lock(&rdd->lock);
  while (!rdd->is_materialized) {
    pthread_cond_wait(&rdd->cond, &rdd->lock);
  }
  pthread_mutex_unlock(&rdd->lock);
}

void free_rdd(RDD* rdd) {
  if (!rdd || rdd->partitions == NULL) return; // already freed

  //recursively free dependencies
  for (int i = 0; i < rdd->numdependencies; ++i) {
    free_rdd(rdd->dependencies[i]);
  }
  
  //free each partition (non-FILE_BACKED RDD)
  if (rdd->trans != FILE_BACKED) {
    for (int i = 0; i < rdd->partitions->size; ++i) {
      List* partition = list_get(rdd->partitions, i);
      if (partition) 
        list_free(partition);
    }
  }
  list_free(rdd->partitions);
  rdd->partitions = NULL;
  free(rdd);
}

void MS_Run() {
  finalRDD = NULL;
  cpu_set_t set;
  CPU_ZERO(&set);

  if (sched_getaffinity(0, sizeof(set), &set) == -1) {
    perror("sched_getaffinity");
    exit(1);
  }
  thread_pool_init(CPU_COUNT(&set));
  metric_queue_init();
  return;
}

void MS_TearDown() {
  thread_pool_destroy();
  return;
}

int count(RDD *rdd) {
  execute(rdd);
  int total = 0;
  for (int i = 0; i < rdd->partitions->size; ++i) {
    List* partition = list_get(rdd->partitions, i);
    list_seek_to_start(partition);
    while (list_next(partition) != NULL)
      total++;
  }
  return total;
}

void print(RDD *rdd, Printer p) {
  execute(rdd);
  for (int i = 0; i < rdd->partitions->size; ++i) {
    List* partition = list_get(rdd->partitions, i);
    list_seek_to_start(partition);
    void* item;
    while ((item = list_next(partition)) != NULL)
      p(item);
  }
}

////////////////////////////////////////////////    List Data Structure   ////////////////////////////////////////////////
List* list_init(int capacity) { 
  List* list = malloc(sizeof(List));
  list->data = malloc(sizeof(void*) * capacity);
  list->size = 0;
  list->capacity = capacity;
  return list;
}

void list_add_elem(List* list, void* element) {
  if (list->size == list->capacity) { 
    list->capacity *= 2;
    void** new_data = realloc(list->data, sizeof(void*) * list->capacity);
    if (new_data == NULL) {
      perror("realloc");
      exit(1);  
    }
    list->data = new_data;
  }
  list->data[list->size++] = element;
}

void* list_get(List* list, int index) {
  if (index >= list->size || index < 0)
    return NULL;
  return list->data[index];
}

void list_free(List* list) {
  free(list->data);
  free(list);
}

void list_seek_to_start(List* list) {
  list->cur_idx = 0;
}

void* list_next(List* list) {
  if (list->cur_idx >= list->size) 
    return NULL;
  return list->data[list->cur_idx++];
}