# lsmdb

`lsmdb` is a small C++ key-value store built around an LSM-tree style design. The project is focused on learning and implementing the core storage-engine pieces: an in-memory memtable, a write-ahead log for durability, immutable SSTables on disk, recovery on restart, and background compaction.

This is still a work in progress, but the current code already demonstrates the main write and persistence path of an LSM-based database.

## Current Features

- In-memory `Memtable` for sorted key/value storage
- Write-ahead log (WAL) for durable writes
- Flush from memtable to on-disk SSTable files
- Sparse index stored with SSTables for lookups
- Tombstone-based deletes
- WAL replay on restart
- Background SSTable compaction

## Project Layout

```text
include/
  memtable/    Public interfaces for the memtable
  metadata/    Metadata manager for file/id tracking
  store/       Main database/store interface
  wal/         WAL interface

src/
  memtable/    In-memory sorted table implementation
  metadata/    Metadata persistence and ID recovery
  store/       Flush, read path, SSTable handling, compaction
  wal/         WAL append, replay, and sync logic

tests/
  test.cpp     Current driver / manual test entry point

data/
  MDATA.txt    Tracks the latest generated file id
  sstables/    Persisted SSTable files
  wal_files/   WAL segment files created during writes
```

## How It Works

1. Writes go to the active memtable and are appended to the WAL.
2. When the memtable reaches its configured limit, a new memtable/WAL pair is created.
3. Older memtables are flushed to SSTable files in `data/sstables/`.
4. Reads check newer memtables first, then fall back to SSTables.
5. On restart, WAL files are replayed to recover in-memory state.
6. A background compaction thread merges older SSTables over time.

## Build

The current project is set up for `g++` with C++20. A working command based on the local VS Code task configuration is:

```bash
g++ -std=c++20 -Iinclude tests/test.cpp src/store/store.cpp src/wal/wal.cpp src/memtable/memtable.cpp src/metadata/metadata.cpp -o test.exe
```

On your machine, this was configured through MSYS2 MinGW:

```bash
C:/msys64/mingw64/bin/g++.exe -std=c++20 -Iinclude tests/test.cpp src/store/store.cpp src/wal/wal.cpp src/memtable/memtable.cpp src/metadata/metadata.cpp -o test.exe
```

## Run

After building:

```bash
./test.exe
```

The current `tests/test.cpp` acts as a simple driver for exercising the store implementation. More structured tests are planned next.

## Status

This project is currently best described as an educational storage-engine prototype. The implementation already covers the basic LSM storage pipeline, but it is still evolving and not yet packaged as a production-ready database library.

## Roadmap

- Add repeatable automated tests
- Add benchmark / performance reporting
- Improve SSTable lookup and compaction coverage
- Harden error handling and file-format validation
- Add clearer APIs and usage examples

## Notes

- Generated artifacts such as `.exe`, `.o`, editor files, and runtime WAL data should not be committed to Git.
- Formal benchmarks and testing documentation will be added in later revisions.
