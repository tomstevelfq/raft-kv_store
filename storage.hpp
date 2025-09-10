#pragma once
#include "types.hpp"
#include <utility>
#include <fstream>
#include <iostream>
#include <memory>
#include <vector>
#include <string>
#include <stdexcept>
#include <sstream>

class ILog{
public:
    virtual~ILog()=default;
    virtual uint64_t FirstIndex() const =0;
    virtual uint64_t LastIndex() const=0;
    virtual uint64_t Term(uint64_t index) const=0;
    virtual std::vector<LogEntry> Slice(uint64_t lo,uint64_t hi)=0;
    virtual void Append(std::vector<LogEntry>&& entries)=0;
    virtual void TruncateSuffix(uint64_t from)=0;
};

class ISnapshotStore{
public:
    virtual ~ISnapshotStore()=default;
    struct Meta{
        uint64_t lastIncludedIndex{0};
        uint64_t lastIncludedTerm{0};
    };
    struct Data{
        Meta meta;
        std::string blob;
    };
    virtual void Save(const Data& snap)=0;
    virtual Data LoadLatest()=0;
};

class IRaftStorage{
public:
    virtual ~IRaftStorage()=default;
    virtual void PersistHardState(uint64_t currentTerm,int voteFor)=0;
    virtual void PersistEntries(const std::vector<LogEntry>& entries)=0;
    virtual void CompactTo(uint64_t snapshotIndex,uint64_t snapshotTerm)=0;

    virtual std::unique_ptr<ILog> OpenLog()=0;
    virtual std::unique_ptr<ISnapshotStore> OpenSnapshot()=0;
};

class FileRaftStorage : public IRaftStorage {
public:
    // 构造函数，初始化文件路径
    FileRaftStorage(const std::string& path)
        : logFilePath_(path + "/raft.log"), 
          hardStateFilePath_(path + "/raft.hardstate"),
          snapshotFilePath_(path + "/raft.snapshot") {}

    virtual ~FileRaftStorage() = default;

    // Persist current term and votedFor to file
    void PersistHardState(uint64_t currentTerm, int voteFor) override {
        std::ofstream ofs(hardStateFilePath_, std::ios::binary);
        if (!ofs) {
            throw std::runtime_error("Failed to open hard state file for writing");
        }

        // 写入当前任期和投票信息
        ofs.write(reinterpret_cast<const char*>(&currentTerm), sizeof(currentTerm));
        ofs.write(reinterpret_cast<const char*>(&voteFor), sizeof(voteFor));
    }

    // Persist log entries to file
    void PersistEntries(const std::vector<LogEntry>& entries) override {
        std::ofstream ofs(logFilePath_, std::ios::binary | std::ios::app); // 追加模式
        if (!ofs) {
            throw std::runtime_error("Failed to open log file for writing");
        }

        for (const auto& entry : entries) {
            ofs.write(reinterpret_cast<const char*>(&entry.index), sizeof(entry.index));
            ofs.write(reinterpret_cast<const char*>(&entry.term), sizeof(entry.term));
            size_t commandLen = entry.command.size();
            ofs.write(reinterpret_cast<const char*>(&commandLen), sizeof(commandLen));
            ofs.write(entry.command.c_str(), commandLen);
        }
    }

    // Compact logs and snapshots. Remove logs before snapshotIndex.
    void CompactTo(uint64_t snapshotIndex, uint64_t snapshotTerm) override {
        std::ofstream ofs(logFilePath_, std::ios::binary);
        if (!ofs) {
            throw std::runtime_error("Failed to open log file for compaction");
        }

        // 这里只是删除了日志文件，实际情况可能需要处理更复杂的日志管理。
        // 例如：将日志条目移到一个备份文件中，或者仅保留从 snapshotIndex 开始的日志条目。

        // 以实际情况为基础更新存储逻辑
        std::cout << "Compacting logs to snapshot index " << snapshotIndex << std::endl;
    }

    // Open a log file and return a log interface
    std::unique_ptr<ILog> OpenLog() override {
        return std::make_unique<FileLog>(logFilePath_);
    }

    // Open a snapshot store and return a snapshot interface
    std::unique_ptr<ISnapshotStore> OpenSnapshot() override {
        return std::make_unique<FileSnapshotStore>(snapshotFilePath_);
    }

private:
    std::string logFilePath_;
    std::string hardStateFilePath_;
    std::string snapshotFilePath_;
};

// FileLog 实现类：处理日志的读取和写入
class FileLog : public ILog {
public:
    explicit FileLog(const std::string& path)
        : filePath_(path) {}

    uint64_t FirstIndex() const override {
        std::ifstream ifs(filePath_, std::ios::binary);
        if (!ifs) {
            throw std::runtime_error("Failed to open log file");
        }
        uint64_t firstIndex;
        ifs.read(reinterpret_cast<char*>(&firstIndex), sizeof(firstIndex));
        return firstIndex;
    }

    uint64_t LastIndex() const override {
        std::ifstream ifs(filePath_, std::ios::binary | std::ios::ate); // 将文件指针移动到文件末尾
        if (!ifs) {
            throw std::runtime_error("Failed to open log file");
        }
        return ifs.tellg();
    }

    uint64_t Term(uint64_t index) const override {
        std::ifstream ifs(filePath_, std::ios::binary);
        if (!ifs) {
            throw std::runtime_error("Failed to open log file");
        }

        uint64_t idx, term;
        while (ifs.read(reinterpret_cast<char*>(&idx), sizeof(idx))) {
            if (idx == index) {
                ifs.read(reinterpret_cast<char*>(&term), sizeof(term));
                return term;
            }
            ifs.seekg(sizeof(term), std::ios::cur);  // Skip term and command
            size_t commandLen;
            ifs.read(reinterpret_cast<char*>(&commandLen), sizeof(commandLen));
            ifs.seekg(commandLen, std::ios::cur);  // Skip command
        }

        throw std::runtime_error("Log entry not found");
    }

    std::vector<LogEntry> Slice(uint64_t lo, uint64_t hi) override {
        std::vector<LogEntry> entries;
        std::ifstream ifs(filePath_, std::ios::binary);
        if (!ifs) {
            throw std::runtime_error("Failed to open log file");
        }

        uint64_t index, term;
        size_t commandLen;
        while (ifs.read(reinterpret_cast<char*>(&index), sizeof(index))) {
            if (index >= lo && index <= hi) {
                ifs.read(reinterpret_cast<char*>(&term), sizeof(term));
                ifs.read(reinterpret_cast<char*>(&commandLen), sizeof(commandLen));
                std::string command(commandLen, '\0');
                ifs.read(&command[0], commandLen);
                entries.push_back({index, term, command});
            } else {
                ifs.seekg(sizeof(term) + sizeof(commandLen) + commandLen, std::ios::cur);
            }
        }

        return entries;
    }

    void Append(std::vector<LogEntry>&& entries) override {
        std::ofstream ofs(filePath_, std::ios::binary | std::ios::app);
        if (!ofs) {
            throw std::runtime_error("Failed to open log file for appending");
        }

        for (const auto& entry : entries) {
            ofs.write(reinterpret_cast<const char*>(&entry.index), sizeof(entry.index));
            ofs.write(reinterpret_cast<const char*>(&entry.term), sizeof(entry.term));
            size_t commandLen = entry.command.size();
            ofs.write(reinterpret_cast<const char*>(&commandLen), sizeof(commandLen));
            ofs.write(entry.command.c_str(), commandLen);
        }
    }

    void TruncateSuffix(uint64_t from) override {
        // This would normally involve truncating the log file
        std::cout << "Truncating log file after index " << from << std::endl;
    }

private:
    std::string filePath_;
};

// FileSnapshotStore 实现类：处理快照的读取和保存
class FileSnapshotStore : public ISnapshotStore {
public:
    explicit FileSnapshotStore(const std::string& path) : filePath_(path) {}

    void Save(const Data& snap) override {
        std::ofstream ofs(filePath_, std::ios::binary);
        if (!ofs) {
            throw std::runtime_error("Failed to open snapshot file for saving");
        }

        // 保存快照元数据
        ofs.write(reinterpret_cast<const char*>(&snap.meta.lastIncludedIndex), sizeof(snap.meta.lastIncludedIndex));
        ofs.write(reinterpret_cast<const char*>(&snap.meta.lastIncludedTerm), sizeof(snap.meta.lastIncludedTerm));

        // 保存快照数据
        size_t blobSize = snap.blob.size();
        ofs.write(reinterpret_cast<const char*>(&blobSize), sizeof(blobSize));
        ofs.write(snap.blob.c_str(), blobSize);
    }

    Data LoadLatest() override {
        std::ifstream ifs(filePath_, std::ios::binary);
        if (!ifs) {
            throw std::runtime_error("Failed to open snapshot file for reading");
        }

        Data data;
        ifs.read(reinterpret_cast<char*>(&data.meta.lastIncludedIndex), sizeof(data.meta.lastIncludedIndex));
        ifs.read(reinterpret_cast<char*>(&data.meta.lastIncludedTerm), sizeof(data.meta.lastIncludedTerm));

        size_t blobSize;
        ifs.read(reinterpret_cast<char*>(&blobSize), sizeof(blobSize));
        data.blob.resize(blobSize);
        ifs.read(&data.blob[0], blobSize);

        return data;
    }

private:
    std::string filePath_;
};