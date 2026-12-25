<img src="logo/bustub-whiteborder.svg" alt="BusTub Logo" height="200">

-----------------

A personal implementation of [BusTub](https://github.com/cmu-db/bustub), a relational database management system originally built at Carnegie Mellon University for the Introduction to Database Systems course.

Implemented:

- **Buffer pool**: disk scheduler, LRU-K replacer, buffer pool manager
- **Index**: B+ tree (concurrent, with index iterator)
- **Query execution**: seq scan, index scan, insert, update, delete, filter, projection, nested loop join, hash join, aggregation, sort, limit, top-n
- **Concurrency control**: lock manager (S/X, table/intent locks, 2PL), transaction manager

Not implemented:

- Recovery (log manager, log recovery, checkpoint)
- Extendible hash table

## Build

```
$ sudo build_support/packages.sh   # Linux
$ mkdir build && cd build
$ cmake ..
$ make -j`nproc`
```

Debug mode (enables AddressSanitizer):

```
$ cmake -DCMAKE_BUILD_TYPE=Debug ..
$ make -j`nproc`
```

## Test

```
$ cd build
$ make check-tests
```

## Shell

```
$ ./bin/bustub-shell
```
