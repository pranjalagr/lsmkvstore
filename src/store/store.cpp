#include "memtable/memtable.hpp"
#include "wal/wal.hpp"
#include "store/store.hpp"
#include "metadata/metadata.hpp"
#include <filesystem>
#include <vector>
#include <map>
#include <algorithm>
#include <filesystem>
#include <cstdint>
#include <fcntl.h>
#include <unistd.h>
#include <iostream>
// things to do -- compaction , sstables merge so metadata can be changed
namespace {
    struct SStableRecord{
        std::string key;
        std::string value;
        bool tombstone;
    };

    int parse_sstable_id(const std::filesystem::path& filepath) {
        try{
            return std::stoi(filepath.stem().string());
        }
        catch(...){
            return -1;
        }
    }

    int parse_wal_id(const std::filesystem::path& filepath) {
        try{
            return std::stoi(filepath.stem().string());
        }
        catch(...){
            return -1;
        }
    }

    bool read_sstable_record(int fd, uint64_t index_start, SStableRecord& record){
        off_t current_pos = lseek(fd, 0, SEEK_CUR);
        if(current_pos==-1 || static_cast<uint64_t>(current_pos) >= index_start){
            return false;
        }

        uint32_t tombstone = 0;
        if(read(fd, &tombstone, sizeof(tombstone)) != sizeof(tombstone)){
            return false;
        }

        uint32_t key_size = 0;
        if(read(fd, &key_size, sizeof(key_size)) != sizeof(key_size)){
            return false;
        }

        std::string key(key_size, '\0');
        if(read(fd, key.data(), key_size) != static_cast<ssize_t>(key_size)){
            return false;
        }

        std::string value;
        if(tombstone == 0){
            uint32_t value_size = 0;
            if(read(fd, &value_size, sizeof(value_size)) != sizeof(value_size)){
                return false;
            }
            value.resize(value_size);
            if(read(fd, value.data(), value_size) != static_cast<ssize_t>(value_size)){
                return false;
            }
        }

        record.key = std::move(key);
        record.value = std::move(value);
        record.tombstone = (tombstone != 0);
        return true;
    }
}

namespace kv{

    // caching for current sstable
    bool store::load_sstable_metadata(const std::string& filepath, bool push_front_entry){
        std::filesystem::path path(filepath);
        int fd = open(filepath.c_str(), O_RDONLY);
        if(fd==-1){
            return false;
        }

        off_t file_size = lseek(fd, 0, SEEK_END);
        if(file_size < static_cast<off_t>(sizeof(uint64_t) * 2)){
            close(fd);
            return false;
        }

        off_t footer_pos = file_size - static_cast<off_t>(sizeof(uint64_t) * 2);
        if(lseek(fd, footer_pos, SEEK_SET)==-1){
            close(fd);
            return false;
        }

        uint64_t index_start = 0;
        uint64_t index_size = 0;
        if(read(fd, &index_start, sizeof(index_start)) != sizeof(index_start) ||
           read(fd, &index_size, sizeof(index_size)) != sizeof(index_size)){
            close(fd);
            return false;
        }

        if(index_start >= static_cast<uint64_t>(file_size)){
            close(fd);
            return false;
        }

        if(lseek(fd, static_cast<off_t>(index_start), SEEK_SET)==-1){
            close(fd);
            return false;
        }

        uint64_t index_count = 0;
        if(read(fd, &index_count, sizeof(index_count)) != sizeof(index_count)){
            close(fd);
            return false;
        }

        std::vector<std::pair<std::string, uint64_t>> sparse_index;
        sparse_index.reserve(index_count);
        for(uint64_t index = 0; index < index_count; index++){
            uint32_t key_size = 0;
            if(read(fd, &key_size, sizeof(key_size)) != sizeof(key_size)){
                close(fd);
                return false;
            }

            std::string block_key(key_size, '\0');
            if(read(fd, block_key.data(), key_size) != static_cast<ssize_t>(key_size)){
                close(fd);
                return false;
            }

            uint64_t block_offset = 0;
            if(read(fd, &block_offset, sizeof(block_offset)) != sizeof(block_offset)){
                close(fd);
                return false;
            }

            sparse_index.push_back({block_key, block_offset});
        }

        SStableMeta meta;
        meta.id = parse_sstable_id(path);
        meta.fd = fd;
        meta.index_start = index_start;
        meta.filename = filepath;
        meta.sparse_index = std::move(sparse_index);
        if(push_front_entry){
            sstables.push_front(std::move(meta));
        }
        else{
            sstables.push_back(std::move(meta));
        }
        return true;
    }

    store::store(int size)
    :current(-1),limit(size),shutdown(true),
     flush_thread(std::thread(&store::make_sstable,this)),
     compaction_thread(std::thread(&store::make_compaction,this))
    {
        namespace fs = std::filesystem;
        fs::path path = "data/sstables";
        if(fs::exists(path)){
            for(const auto& entry : fs::directory_iterator(path)){
                if(!entry.is_regular_file()){
                    continue;
                }

                load_sstable_metadata(entry.path().string());
            }
        }

        // std::sort(sstables.begin(), sstables.end(), [](const SStableMeta& left, const SStableMeta& right){
        //     return left.id > right.id;
        // });

        replay();
        compaction_cv.notify_one();
    }
    store::~store(){
        wal.shutdown_writer();
        {
            std::lock_guard<std::mutex> lock(flush_mutex);
            shutdown = false;
        }
        flush_cv.notify_one();
        compaction_cv.notify_one();
        if(flush_thread.joinable()){
            flush_thread.join();
        }
        if(compaction_thread.joinable()){
            compaction_thread.join();
        }
        for(auto& sstable : sstables){
            if(sstable.fd!=-1){
                close(sstable.fd);
            }
        }
    }
    int store::add(){
        int current_wal_id=md.update();
        // add wal
        wal.createfile(std::to_string(current_wal_id));
        // add memtable
        {
            std::lock_guard<std::mutex> lock(flush_mutex);
            current=current_wal_id;
            Memtable newMemtable(limit);
            Memtables.push_front({newMemtable,current});
        }
        flush_cv.notify_one();
        return (current_wal_id);
    }
    bool store::put(std::string key,std::string value){
        if(current==-1){
            add();
        }
        Memtable::structure_with_lookup checker=Memtables.front().first.get(key);
        if(checker.present==false &&Memtables.front().first.current_size()==limit){add();}
        // add in wal
        std::string current_wal_id=std::to_string(md.load());
        wal.appendkv(key,value);
        // add in memtable
        Memtables.front().first.put(key,value);
        return 1;
    }
    Memtable::structure_with_lookup store::get(std::string key){
        // on the basis of recency -- (memtables newer to older) -> (sstables)
        Memtable::structure_with_lookup check;
        check.present=false;
        for(auto& table:Memtables){
            check=table.first.get(key);
            if(check.present==true){
                return check;
            }  
        }
        // sstables iteration
        // iterating in sstables
        std::lock_guard<std::mutex> sstable_lock(sstable_mutex);
        for(const auto& sstable : sstables){
            int fd = sstable.fd;
            if(fd==-1 || sstable.sparse_index.empty()){
                continue;
            }

            // checking which block to go to find our key
            int candidate_index = -1;
            for(int index = 0; index < static_cast<int>(sstable.sparse_index.size()); index++){
                if(sstable.sparse_index[index].first <= key){
                    candidate_index = index;
                }
                else{
                    break;
                }
            }

            if(candidate_index == -1){
                continue;
            }

            // go to that block
            uint64_t block_start = sstable.sparse_index[candidate_index].second;
            uint64_t block_end = (candidate_index + 1 < static_cast<int>(sstable.sparse_index.size()))
                ? sstable.sparse_index[candidate_index + 1].second
                : sstable.index_start;

            if(lseek(fd, static_cast<off_t>(block_start), SEEK_SET)==-1){
                continue;
            }

            // iterating in the block and finding the key
            while(static_cast<uint64_t>(lseek(fd, 0, SEEK_CUR)) < block_end){
                uint32_t tombstone = 0;
                if(read(fd, &tombstone, sizeof(tombstone)) != sizeof(tombstone)){
                    break;
                }

                uint32_t key_size = 0;
                if(read(fd, &key_size, sizeof(key_size)) != sizeof(key_size)){
                    break;
                }

                std::string record_key(key_size, '\0');
                if(read(fd, record_key.data(), key_size) != static_cast<ssize_t>(key_size)){
                    break;
                }

                std::string value;
                if(tombstone == 0){
                    uint32_t value_size = 0;
                    if(read(fd, &value_size, sizeof(value_size)) != sizeof(value_size)){
                        break;
                    }
                    value.resize(value_size);
                    if(read(fd, value.data(), value_size) != static_cast<ssize_t>(value_size)){
                        break;
                    }
                }

                if(record_key == key){
                    check.present = true;
                    check.tombstone = (tombstone != 0);
                    check.value = value;
                    return check;
                }

                if(record_key > key){
                    break;
                }
            }

        }

        check.present = false;
        return check;
    }
    bool store::deletekey(std::string key){
        // checking if key exists
        Memtable::structure_with_lookup check=get(key);
        if(check.present==false){return false;}
        if(current==-1||Memtables.front().first.current_size()==limit){
            add();
        }
        // add in wal
        std::string current_wal_id=std::to_string(md.load());
        wal.deletekv(key);
        // add in memtable
        Memtables.front().first.deletekey(key);
        return true;
    }
    void store::replay(){
        // replaying the wals to memtables after crash
        namespace fs = std::filesystem;
        fs::path path = "data/wal_files";
        if(!fs::exists(path)){
            return;
        }

        std::vector<fs::path> wal_paths;
        for(const auto& entry : fs::directory_iterator(path)){
            if(!entry.is_regular_file()){
                continue;
            }

            wal_paths.push_back(entry.path());
        }

        std::sort(wal_paths.begin(), wal_paths.end(), [](const fs::path& left, const fs::path& right){
            return parse_wal_id(left) < parse_wal_id(right);
        });

        std::lock_guard<std::mutex> lock(flush_mutex);
        for(const auto& filepath : wal_paths){
            kv::Memtable memtable(limit);
            wal.replay(filepath.string(),memtable);
            int id = parse_wal_id(filepath);
            if(id==-1){
                continue;
            }
            Memtables.push_front({memtable,id});
        }
    }
    bool store::sstable_form(int id){
        // sstable form
        std::string sstable_filepath="data/sstables/"+std::to_string(id)+".db";
        // opening file
        int fd = open(sstable_filepath.c_str(),O_WRONLY | O_CREAT | O_TRUNC ,0644);
        if(fd==-1){return false;}

        // blocks storing to add later in sparse index
        uint64_t block_offset=0;
        uint64_t block_size=0;
        auto begin=Memtables.back().first.begin();
        auto end=Memtables.back().first.end();
        std::vector<std::pair<std::string,uint64_t>>blocks;

        // first key for adding in sparse index
        std::string firstkey;

        // memtable iteration
        for(auto iterator=begin;iterator!=end;iterator++){

            // storing key ,value and tombstone
            std::string key=(*iterator).first;
            if(firstkey.length()==0){firstkey=key;}
            std::string value=(*iterator).second.value;
            bool tombstone_flag=(*iterator).second.tombstone;

            // writing values in sstable
            uint32_t ksize=key.length();
            uint32_t vsize = value.length();
            uint32_t tombstone=tombstone_flag;

            // calculating size of current iterator
            uint64_t cur_size;
            // put
            if(tombstone==0){
                cur_size=sizeof(tombstone)+sizeof(ksize)+ksize+sizeof(vsize)+vsize;
            }
            // delete
            else{
                cur_size=sizeof(tombstone)+sizeof(ksize)+ksize;
            }
            // checking condition for block to break, if block size + current key size > 4096 , break before current key.
            if(block_size>0&&block_size+cur_size>4096){
                blocks.push_back({firstkey,block_offset});
                block_offset+=block_size;
                block_size=cur_size;
                firstkey=key;
            }
            else{block_size+=cur_size;}

            // writing in sstable
            if(tombstone==0){
                write(fd, &tombstone, sizeof(tombstone));
                write(fd, &ksize, sizeof(ksize));
                write(fd,key.c_str(), key.length());
                write(fd, &vsize, sizeof(vsize));
                write(fd,value.c_str(),value.length());
            }
            else{
                write(fd, &tombstone, sizeof(tombstone));
                write(fd, &ksize, sizeof(ksize));
                write(fd,key.c_str(), key.length());
            }
        }
        // pushing last remaining block
        blocks.push_back({firstkey,block_offset});
        block_offset+=block_size;

        uint64_t index_start=block_offset;
        uint64_t index_count=blocks.size();

        // writing sparse index
        write(fd,&index_count,sizeof(index_count));
        uint64_t index_size=sizeof(index_count);
        for(int block=0;block<blocks.size();block++){
            uint64_t offset=blocks[block].second;
            std::string key=blocks[block].first;
            uint32_t ksize=key.size();
            write(fd, &ksize, sizeof(ksize));
            write(fd, key.data(),ksize);
            write(fd, &offset,sizeof(offset));
           index_size+=sizeof(ksize)+ksize+sizeof(offset);
        }

        // footer 
        write(fd,&index_start,sizeof(index_start));
        write(fd,&index_size,sizeof(index_size));
        _commit(fd);
        close(fd);

        // caching for current sstable
        {
            std::lock_guard<std::mutex> sstable_lock(sstable_mutex);
            load_sstable_metadata(sstable_filepath);
        }
        compaction_cv.notify_one();
        // std::sort(sstables.begin(), sstables.end(), [](const SStableMeta& left, const SStableMeta& right){
        //     return left.id > right.id;
        // });
        return true;
    }
    void store::make_sstable(){
        while(true){
            std::unique_lock<std::mutex> lock(flush_mutex);
            flush_cv.wait(lock, [&] 
               {
                  return (Memtables.size()>1||!shutdown);
               }
            );
            if(!shutdown&&Memtables.empty()){
                break;
            }
            if(shutdown&&Memtables.size()<=1){
                continue;
            }
            int id=Memtables.back().second;
            lock.unlock();
            std::cout<<id<<" "<<Memtables.size()<<std::endl;
            bool success=sstable_form(id);
            lock.lock();
            if(success){
                // remove memtable
                Memtables.pop_back();
                if(Memtables.empty()){
                    current=-1;
                }
                else{
                    current=Memtables.front().second;
                }
                // remove wal
                std::string filepath="data/wal_files/"+std::to_string(id)+".txt";
                std::error_code ec;
                std::filesystem::remove(filepath, ec);
            }
        }
    }

    // compaction
    void store::mergeSStables(){
        std::lock_guard<std::mutex> sstable_lock(sstable_mutex);
        if(sstables.size() < 2){
            return;
        }

        SStableMeta oldest = sstables.back();
        sstables.pop_back();
        SStableMeta second_oldest = sstables.back();
        sstables.pop_back();

        std::map<std::string, Memtable::structure> merged_records;

        if(lseek(oldest.fd, 0, SEEK_SET) != -1){
            while(true){
                SStableRecord record;
                if(!read_sstable_record(oldest.fd, oldest.index_start, record)){
                    break;
                }
                merged_records[record.key] = {record.value, record.tombstone};
            }
        }

        if(lseek(second_oldest.fd, 0, SEEK_SET) != -1){
            while(true){
                SStableRecord record;
                if(!read_sstable_record(second_oldest.fd, second_oldest.index_start, record)){
                    break;
                }
                merged_records[record.key] = {record.value, record.tombstone};
            }
        }

        int merged_id = md.update();
        std::string merged_filepath = "data/sstables/" + std::to_string(merged_id) + ".db";
        int fd = open(merged_filepath.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if(fd==-1){
            sstables.push_back(second_oldest);
            sstables.push_back(oldest);
            return;
        }

        uint64_t block_offset = 0;
        uint64_t block_size = 0;
        std::vector<std::pair<std::string,uint64_t>> blocks;
        std::string firstkey;

        for(const auto& entry : merged_records){
            const std::string& key = entry.first;
            const std::string& value = entry.second.value;
            uint32_t tombstone = entry.second.tombstone ? 1u : 0u;
            uint32_t ksize = static_cast<uint32_t>(key.length());
            uint32_t vsize = static_cast<uint32_t>(value.length());

            if(firstkey.empty()){
                firstkey = key;
            }

            uint64_t cur_size = (tombstone==0)
                ? sizeof(tombstone)+sizeof(ksize)+ksize+sizeof(vsize)+vsize
                : sizeof(tombstone)+sizeof(ksize)+ksize;

            if(block_size>0 && block_size+cur_size>4096){
                blocks.push_back({firstkey,block_offset});
                block_offset+=block_size;
                block_size=cur_size;
                firstkey=key;
            }
            else{
                block_size+=cur_size;
            }

            write(fd, &tombstone, sizeof(tombstone));
            write(fd, &ksize, sizeof(ksize));
            write(fd, key.c_str(), key.length());
            if(tombstone==0){
                write(fd, &vsize, sizeof(vsize));
                write(fd, value.c_str(), value.length());
            }
        }

        if(!firstkey.empty()){
            blocks.push_back({firstkey,block_offset});
            block_offset+=block_size;
        }

        uint64_t index_start=block_offset;
        uint64_t index_count=blocks.size();
        write(fd,&index_count,sizeof(index_count));
        uint64_t index_size=sizeof(index_count);
        for(const auto& block : blocks){
            uint64_t offset=block.second;
            uint32_t ksize=static_cast<uint32_t>(block.first.size());
            write(fd, &ksize, sizeof(ksize));
            write(fd, block.first.data(),ksize);
            write(fd, &offset,sizeof(offset));
            index_size+=sizeof(ksize)+ksize+sizeof(offset);
        }

        write(fd,&index_start,sizeof(index_start));
        write(fd,&index_size,sizeof(index_size));
        _commit(fd);
        close(fd);

        if(oldest.fd!=-1){
            close(oldest.fd);
        }
        if(second_oldest.fd!=-1){
            close(second_oldest.fd);
        }

        std::error_code ec1;
        std::error_code ec2;
        std::filesystem::remove(oldest.filename, ec1);
        std::filesystem::remove(second_oldest.filename, ec2);
        load_sstable_metadata(merged_filepath, false);
    }

    void store::make_compaction(){
        while(true){
            std::unique_lock<std::mutex> lock(compaction_mutex);
            compaction_cv.wait(lock, [&] {
                if(!shutdown){
                    return true;
                }
                std::lock_guard<std::mutex> sstable_lock(sstable_mutex);
                return sstables.size() > 1;
            });

            if(!shutdown){
                break;
            }
            lock.unlock();
            mergeSStables();
        }
    }
}