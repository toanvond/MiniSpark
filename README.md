# MiniSpark

A lightweight, multithreaded data processing framework in C, inspired by Apache Spark and its Resilient Distributed Dataset (RDD) programming model.

MiniSpark explores how distributed data processing abstractions can be implemented on a single Linux machine. It models data pipelines as directed acyclic graphs (DAGs), defers computation until an action is requested, and uses partition-level parallelism to take advantage of available CPU cores.

## Core Features

- **RDD-based data processing:** Immutable dataset abstractions with partitioned data and composable transformations.
- **Lazy evaluation:** Construct computation graphs without immediately executing transformations.
- **Parallel execution:** Process independent partitions and computation branches using worker threads.
- **Dependency-aware scheduling:** Coordinate tasks according to their upstream data dependencies.
- **Thread pool:** Reuse worker threads through a synchronized work queue.
- **Runtime profiling:** Track task creation, scheduling, and execution times in `metrics.log`.
- **Resource management:** Manage worker lifecycles, intermediate data, and dynamically allocated partitions.

## Architecture

### Execution Model

Each RDD represents a dataset divided into partitions. Transformations create new RDDs and establish dependencies without immediately processing their contents.

When an action is invoked, the execution engine traverses the dependency graph and materializes the required partitions. Independent partitions and branches can execute concurrently, while dependent operations must respect their upstream data requirements.

MiniSpark distinguishes between two types of dependencies:

| Dependency | Operations | Execution requirements |
| --- | --- | --- |
| Narrow | `map`, `filter` | Each output partition depends on a corresponding input partition. |
| Wide | `partitionBy`, `join` | Operations require coordination across input partitions or datasets. |

Hash partitioning places matching keys in corresponding partitions before a join, allowing matching partition pairs to be processed independently.

### Concurrency and Scheduling

The execution design uses a thread pool, a shared work queue, mutexes, and condition variables. Workers consume partition-materialization tasks and return to the queue when their work is complete.

Tasks are eligible for execution once their dependencies are satisfied. This avoids a scheduling pattern in which all workers become blocked waiting for upstream tasks that have not yet executed.

The worker pool is designed to adapt to the CPU cores available to the process using Linux CPU affinity.

### Runtime Metrics

A separate monitoring thread consumes task metrics from a synchronized queue and writes them to `metrics.log`. Recorded information includes:

- Task creation time
- Time a worker retrieves the task
- Task execution duration
- Associated RDD and partition

These metrics support analysis of scheduling overhead and parallel execution performance.

## Supported Operations

| API | Description |
| --- | --- |
| `RDDFromFiles(files, n)` | Create a file-backed RDD with one partition per input file. |
| `map(rdd, fn)` | Apply a user-defined transformation to input elements. |
| `filter(rdd, fn, ctx)` | Retain elements satisfying a predicate. |
| `partitionBy(rdd, fn, n, ctx)` | Redistribute elements into a specified number of partitions. |
| `join(rdd1, rdd2, fn, ctx)` | Perform an inner join on compatible hash-partitioned datasets. |
| `count(rdd)` | Materialize an RDD and return its element count. |
| `print(rdd, printer)` | Materialize an RDD and print its elements. |
| `MS_Run()` | Initialize the execution infrastructure. |
| `MS_TearDown()` | Shut down the infrastructure and release resources. |

## Example: Parallel Line Count

The following application counts the total number of lines across multiple input files.

```c
#include "minispark.h"
#include <stdio.h>
#include <stdlib.h>

void* GetLines(void* arg) {
    FILE* fp = (FILE*)arg;
    char* line = NULL;
    size_t size = 0;

    if (getline(&line, &size, fp) < 0) {
        free(line);
        return NULL;
    }

    return line;
}

int main(int argc, char* argv[]) {
    if (argc < 2) {
        printf("Usage: %s <file1> [file2 ...]\n", argv[0]);
        return 1;
    }

    MS_Run();

    RDD* files = RDDFromFiles(argv + 1, argc - 1);
    RDD* lines = map(files, GetLines);

    printf("Total number of lines: %d\n", count(lines));

    MS_TearDown();
    return 0;
}
```

The file-backed RDD creates one partition per input file. The `map` operation defines how lines are extracted, and `count` triggers execution of the pipeline.

## Getting Started

### Prerequisites

- Linux
- GCC or a compatible C compiler
- POSIX threads (pthreads)
- GNU Make

### Build

From the repository root:

```bash
make
```

The original Makefile builds the example applications and places the executables in `bin/`.

### Run an Example

```bash
./bin/linecount input1.txt input2.txt
```

### Run Tests

```bash
cd tests
./run-tests.sh
```

Use `./run-tests.sh -h` for available test options. Runtime task metrics are written to `metrics.log`.

## Repository Structure

```text
.
├── solution/
│   ├── minispark.c         # Execution engine and runtime implementation
│   └── minispark.h         # Public API and data structures
├── lib/
│   ├── lib.c               # Application helper functions
│   └── lib.h               # Helper function declarations
├── applications/           # Example data processing programs
├── tests/                  # Test suite and test runner
├── Makefile                # Build configuration
└── README.md
```

## Implementation Focus

The core implementation is located in `solution/minispark.c`. The project focuses on partition materialization, transformation execution, dependency-aware scheduling, thread synchronization, runtime metrics, and resource management. The original scaffold supplies the public API, RDD constructors, helper library, example applications, and tests.

## Technical Scope

MiniSpark intentionally simplifies Apache Spark to focus on shared-memory parallelism and runtime design:

- Execution is limited to a single machine; distributed communication and fault recovery are outside the scope.
- RDDs use a simplified dependency model without shared upstream branches.
- Joins assume compatible hash partitioning, unique keys, and inner-join semantics.
- Unsorted input partitions permit a quadratic pairwise join implementation.
- Pipelining chains of narrow transformations without intermediate materialization is a possible optimization, rather than a required feature.

## References and Attribution

This project is based on an educational MiniSpark systems programming project from the University of Wisconsin–Madison. The original project provides the public API, RDD constructors, application helpers, and testing infrastructure.

The design is inspired by:

- [MapReduce: Simplified Data Processing on Large Clusters](https://static.googleusercontent.com/media/research.google.com/en//archive/mapreduce-osdi04.pdf)
- [Resilient Distributed Datasets: A Fault-Tolerant Abstraction for In-Memory Cluster Computing](https://www.usenix.org/system/files/conference/nsdi12/nsdi12-final138.pdf)
- [Operating Systems: Three Easy Pieces — Introduction to Threads](https://pages.cs.wisc.edu/~remzi/OSTEP/threads-intro.pdf)
- [Operating Systems: Three Easy Pieces — Condition Variables](https://pages.cs.wisc.edu/~remzi/OSTEP/threads-cv.pdf)
