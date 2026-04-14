// functions -- 
// add memtable - make a memtable with an id, make a wal file
//  put - check full or not -- if full (add memtable) then put in wal
// delete - check full or not -- if full (add memtable) then put in wal
// get - check on the order of recency -- first active memtable , then non active ones , then on sstables
// later - dump memtables in sstables and delete specific wal ids.
// flush to sstables after all memtables are filled
// fsync wals

// functionality -- thread for making sstables functionality, using conditional variable
#pragma once
#include <string>
#include <vector>
#include <deque>
#include <cstdint>
#include <memtable/memtable.hpp>
#include <metadata/metadata.hpp>
#include <wal/wal.hpp>
#include <condition_variable>
#include <mutex>
#include <thread>
#include <queue>
namespace kv{
    class store
    {
        public:
            store(int size);
            ~store();
            int add();
            bool put(std::string key,std::string value);
            Memtable::structure_with_lookup get(std::string key);
            bool deletekey(std::string key);
            void replay();
            void make_sstable();
            bool sstable_form(int id);
            void mergeSStables();
            void make_compaction();
        private:
          bool load_sstable_metadata(const std::string& filepath, bool push_front_entry=true);
          int current,limit;
          // memtable,id
          std::deque<std::pair<Memtable,int>>Memtables;
          kv::metadata md;
          kv::wal wal;
          std::mutex flush_mutex;
          std::mutex sstable_mutex;
          std::mutex compaction_mutex;
          std::condition_variable flush_cv;
          std::condition_variable compaction_cv;
          bool shutdown;
          std::thread flush_thread;
          std::thread compaction_thread;
            struct SStableMeta
            {
                int id;
                int fd;
                uint64_t index_start;
                std::vector<std::pair<std::string, uint64_t>> sparse_index;
                std::string filename;
            };
          std::deque<SStableMeta>sstables;
    };
}