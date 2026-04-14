// load - load files and get current file id
// update current file id in data memory
// current id -- gives current file id
// add id -- increase id in memory

#pragma once
namespace kv{
    class metadata{
        public:
          int load();
          int update();
        //   int currentid();
        //   int addid();
    };
}