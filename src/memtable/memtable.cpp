/*
In memory structure sorted to store key value pairs till a fixed size.
Using sorted map to store 
Implementing - put , get functions
*/

// put , get , flush , count
#include "memtable/memtable.hpp"
namespace kv{
    Memtable::Memtable(int size)
    :capacity(size)
    {
    }
    // value - string , tombstone flag , present
    // put function

    bool Memtable::put(std::string key,std::string value){
        if(key==""){return false;}
        if((mp.find(key)==mp.end())&&
        (mp.size()==Memtable::capacity)){
            return false;
        }
        mp[key].value=value;mp[key].tombstone=false;
        return true;
    }
    // get function
    Memtable::structure_with_lookup Memtable::get(std::string key){
        auto it=mp.lower_bound(key);
        Memtable::structure_with_lookup returnval;
        if(it==mp.end()||(*it).first!=key){
            returnval.present=false;
            return returnval;
        }
        returnval.present=true;
        returnval.tombstone=(*it).second.tombstone;
        returnval.value=(*it).second.value;
        return returnval;
    }
    bool Memtable::deletekey(std::string key){
        if((mp.find(key)==mp.end())&&
        (mp.size()==Memtable::capacity)){
            return false;
        }
        mp[key].tombstone=true;
        return true;
    }
    int Memtable::current_size(){
        return (mp.size());
    }
    Memtable::iterator Memtable::begin(){
        return mp.begin();
    }
    Memtable::iterator Memtable::end(){
        return mp.end();
    }
}