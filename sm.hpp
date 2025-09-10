#pragma once
#include "types.hpp"
#include<unordered_map>
#include<mutex>

class IStateMachine{
public:
    virtual ~IStateMachine()=default;
    virtual Status Apply(uint64_t index,const std::string& command)=0;
    virtual std::string TakeSnapshot(uint64_t lastIncludeIndex, uint64_t lastIncludeTerm)=0;
    virtual void RestoreSnapshot(const std::string& blob)=0;
};

class KvStateMachine:public IStateMachine{
public:
    Status Apply(uint64_t index, const std::string& command) override {
        // 假设命令格式是 "PUT key value"
        std::istringstream ss(command);
        std::string op, key, value;
        ss >> op >> key >> value;

        std::lock_guard<std::mutex> lock(mtx_);
        if (op == "PUT") {
            map_[key] = value;  // 执行键值对的插入或更新操作
        } else if (op == "GET") {
            if (map_.find(key) != map_.end()) {
                return {true, map_[key]};  // 返回值
            } else {
                return {false, "Key not found"};
            }
        }
        return {true, {}};
    }

    std::string TakeSnapshot(uint64_t,uint64_t)override{
        return {};
    }

    void RestoreSnapshot(const std::string& blob)override{
        (void)blob;
    }

private:
    std::unordered_map<std::string,std::string> map_;
    std::mutex mtx_;
};