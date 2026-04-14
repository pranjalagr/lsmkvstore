// make a file 
// log into it
// if sstable then delete the file

#include "wal/wal.hpp"
#include <fstream>
#include <fcntl.h>
#include <unistd.h>
#include <cstdio>
#include <sstream>
#include <chrono>
using namespace std::chrono_literals;
namespace kv{
    wal::wal()
    :pending(0),running(true),file_descriptor(-1),sleeper(std::thread(&wal::callfsync,this))
    {}
    wal::~wal(){
        shutdown_writer();
    }
    void wal::shutdown_writer(){
        {
            std::lock_guard<std::mutex> lock(mtx);
            running=false;
        }
        if(sleeper.joinable()){
            sleeper.join();
        }
        std::lock_guard<std::mutex> lock(mtx);
        if(file_descriptor!=-1){
            _commit(file_descriptor);
            pending=0;
            close(file_descriptor);
            file_descriptor=-1;
        }
    }
    void wal::createfile(std::string id){
        // std::this_thread::sleep_for(5000ms);
        std::lock_guard<std::mutex> lock(mtx);
        if(file_descriptor!=-1){ _commit(file_descriptor);pending=0;}
        currentid=id;
        if(file_descriptor!=-1){
            close(file_descriptor);
        }
        std::string wal_filepath="data/wal_files/"+id+".txt";
        int fd = open(wal_filepath.c_str(),O_WRONLY | O_CREAT | O_APPEND,0644);
        file_descriptor=fd;
    }
    void wal::appendkv(std::string key,std::string value){
       std::lock_guard<std::mutex> lock(mtx);
        int bts=0; // 0 for put
        int bts1=key.length();
        int bts2=value.length();
        write(file_descriptor, &bts, sizeof(bts));
        write(file_descriptor, &bts1, sizeof(bts1));
        write(file_descriptor,key.c_str(), key.length());
        write(file_descriptor, &bts2, sizeof(bts2));
        write(file_descriptor,value.c_str(),value.length());
        pending++;
    }
    void wal::deletekv(std::string key){
        std::lock_guard<std::mutex> lock(mtx);
        int bts=1; // 1 for delete
        int bts1=(key.length());
        write(file_descriptor, &bts, sizeof(bts));
        write(file_descriptor, &bts1, sizeof(bts1));
        write(file_descriptor,key.c_str(), key.length());
        pending++;
    }
    void wal::callfsync(){
        while(running){
            std::this_thread::sleep_for(std::chrono::milliseconds(5000));
            {
                std::lock_guard<std::mutex> lock(mtx);
                if(pending>0){
                    _commit(file_descriptor);
                    pending=0;
                }
            }
        }
    }
    void wal::replay(std:: string filepath,Memtable&memtable){
        std::string wal_filepath=filepath;
        int fd = open(wal_filepath.c_str(), O_RDONLY);
        if(fd==-1){
            return;
        }

        while(true){
            int op_type;
            ssize_t bytes_read = read(fd, &op_type, sizeof(op_type));
            if(bytes_read==0){
                break;
            }
            if(bytes_read!=sizeof(op_type)){
                break;
            }
            int key_size;
            bytes_read = read(fd, &key_size, sizeof(key_size));
            if(bytes_read!=sizeof(key_size)){
                break;
            }

            std::string key(key_size, '\0');
            bytes_read = read(fd, key.data(), key_size);
            if(bytes_read!=key_size){
                break;
            }

            if(op_type==1){
                memtable.deletekey(key);
                continue;
            }
            int value_size;
            bytes_read = read(fd, &value_size, sizeof(value_size));
            if(bytes_read!=sizeof(value_size)){
                break;
            }

            std::string value(value_size, '\0');
            bytes_read = read(fd, value.data(), value_size);
            if(bytes_read!=value_size){
                break;
            }

            memtable.put(key, value);
        }

        close(fd);
    }
}