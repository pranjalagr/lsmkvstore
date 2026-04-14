#include <string>
#include <filesystem>
#include <fstream>
#include <algorithm>
#include <cstdio>
#include "metadata/metadata.hpp"
#include <fcntl.h>
#include <unistd.h>

namespace {
    int walfile = -1;
    namespace fs = std::filesystem;

    int extract_id(const fs::path& filepath) {
        std::string stem = filepath.stem().string();
        if (stem.empty()) {
            return -1;
        }

        try {
            return std::stoi(stem);
        } catch (...) {
            return -1;
        }
    }

    int recover_latest_id() {
        int latest_id = 0;
        const fs::path wal_dir = "data/wal_files";
        const fs::path sstable_dir = "data/sstables";

        if (fs::exists(wal_dir)) {
            for (const auto& entry : fs::directory_iterator(wal_dir)) {
                if (!entry.is_regular_file()) {
                    continue;
                }
                latest_id = std::max(latest_id, extract_id(entry.path()));
            }
        }

        if (fs::exists(sstable_dir)) {
            for (const auto& entry : fs::directory_iterator(sstable_dir)) {
                if (!entry.is_regular_file()) {
                    continue;
                }
                latest_id = std::max(latest_id, extract_id(entry.path()));
            }
        }

        return latest_id;
    }
}

namespace kv
{
    int metadata::load(){
        if (walfile != -1) {
            return walfile;
        }

        std::ifstream read("data/MDATA.txt");
        if (!read.is_open()) {
            walfile = recover_latest_id();
            std::ofstream metadatafile("data/MDATA.txt");
            metadatafile << walfile;
            return walfile;
        }

        std::string mdata;
        std::getline(read, mdata);
        if (mdata.empty()) {
            walfile = recover_latest_id();
            return walfile;
        }

        try {
            walfile = std::stoi(mdata);
        } catch (...) {
            walfile = recover_latest_id();
        }

        return walfile;
    }

    int metadata::update(){
        if (walfile == -1) {
            load();
        }

        int next_id = walfile + 1;
        int fd = open("data/MDATA_temp.txt", O_WRONLY | O_CREAT | O_TRUNC, 0644);
        std::string wri = std::to_string(next_id);
        write(fd, wri.data(), wri.size());
        _commit(fd);
        close(fd);
        std::rename("data/MDATA_temp.txt", "data/MDATA.txt");
        walfile = next_id;
        return walfile;
    }
}