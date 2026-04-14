#include "store/store.hpp"
#include <iostream>
int main() {
    kv::store st(50);
    // std::cout<<st.get("fn6").value<<std::endl;
    // std::cout<<st.get("fn7").value<<std::endl;
    // std::cout<<st.get("fn8").value<<std::endl;
    // std::cout<<st.get("fn9").value<<std::endl;
    // std::cout<<st.get("fn10").value<<std::endl;
    // std::cout<<st.get("fn11").value<<std::endl;
    // st.put("fn6","2");
    // std::cout<<st.get("fn6").value<<std::endl;
    // st.put("fn7","1");
    // st.put("fn8","1");
    // st.put("fn6","8");
    // std::cout<<st.get("fn6").value<<std::endl;
    // st.put("fn10","1");
    // st.deletekey("fn6");
    // std::cout<<st.get("fn6").tombstone<<std::endl;
    for(int i=7;i<=1000;i++){
        st.put(std::to_string(i),"1");
    }
    // kv::Memtable mem(5);
    // kv::wal w;
    // w.createfile("test");
    // w.appendkv("tst", "a", "1");mem.put("a","1");
    // w.appendkv("tst", "b", "2");mem.put("b","2");
    // w.replay("test", mem);
    return 0;
}