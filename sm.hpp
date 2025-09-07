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
    Status Apply(uint64_t,const std::string& command)override{
        (void)command;
        return{true,{}};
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