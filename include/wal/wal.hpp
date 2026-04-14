/*
1. create / open

Open WAL file for append

Create if not exists

2. append_put(key, value)

Serialize record

Write to file

3. append_delete(key)

Serialize record

Write to file

4. sync()

Call fsync

Ensure durability

5. replay(callback)

Read WAL file from start

For each record:

invoke callback (put / del)

6. close()

Close file descriptor
*/
#pragma once
#include <string>
#include "memtable/memtable.hpp"
#include <mutex>
#include <thread>
#include <fstream>
#include <chrono>
#include <atomic>
#include <fcntl.h>
#include <unistd.h> // Required for fsync and fileno (on POSIX)
namespace kv{
    class wal
    {
    private:
        int pending;
        std::mutex mtx;
        std::thread sleeper;
        std::string currentid;
        int file_descriptor;
        std::atomic<bool> running{false};
    public:
        wal();
       ~wal();
       void createfile(std::string id);
       void appendkv(std::string key,std::string value);
       void deletekv(std::string key);
       void callfsync();
       void replay(std::string id,Memtable&memtable);
       void shutdown_writer();
    }; 
}
