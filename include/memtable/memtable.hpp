#pragma once
#include<map>
#include <string>
namespace kv{
    class Memtable{
        public:
            Memtable(int size);
            int capacity;
            int current_size();
            struct structure{
                std::string value;
                bool tombstone;
            };
            struct structure_with_lookup{
                std::string value;
                bool tombstone;
                bool present;
            };
            // put
            bool put(std::string key,std::string value);
            //get
            structure_with_lookup get(std::string key);
            // delete
            bool deletekey(std::string key);
            //iterators
            using iterator=std::map<std::string,structure>::iterator;
            iterator begin();
            iterator end();
        private:
            std::map<std::string,Memtable::structure>mp;
    };
}