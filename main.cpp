#include"raft.hpp"
#include"sm.hpp"
#include"storage.hpp"
#include<iostream>

using namespace std;

class MemLog:public ILog{
public:
    uint64_t FirstIndex() const override{
        return firstIdx_;
    }

    uint64_t LastIndex() const override{
        return firstIdx_+entries_.size();
    }

    uint64_t Term(uint64_t index)const override{
        if(index==0){
            return 0;
        }
        if(index<firstIdx_){
            return snapTerm_;
        }
        return entries_.at(index-firstIdx_).term;
    }

    std::vector<LogEntry> Slice(uint64_t lo,uint64_t hi)override{
        std::vector<LogEntry> out;
        for(uint64_t i=lo;i<hi&&i>=firstIdx_&&i<=LastIndex();++i){
            out.push_back(entries_[i-firstIdx_]);
        }
        return out;
    }

    void Append(std::vector<LogEntry>&& e)override{
        for(auto& x:e){
            entries_.push_back(std::move(x));
        }
    }

    void TruncateSuffix(uint64_t from) override {
        if (from <= LastIndex()+1 && from >= firstIdx_) entries_.resize(from - firstIdx_);
    }

private:
    uint64_t firstIdx_{1};
    uint64_t snapTerm_{0};
    std::vector<LogEntry> entries_;
};

class MemSnap : public ISnapshotStore {
public:
    void Save(const Data& d) override { data_ = d; }
    Data LoadLatest() override { return data_; }
    Data data_{};
};
class MemStorage : public IRaftStorage {
public:
    void PersistHardState(uint64_t t, int v) override { term=t; voted=v; }
    void PersistEntries(const std::vector<LogEntry>&) override {}
    void CompactTo(uint64_t idx, uint64_t term) override {
        (void)idx; (void)term; /* no-op in memory */
    }
    std::unique_ptr<ILog> OpenLog() override { return std::make_unique<MemLog>(); }
    std::unique_ptr<ISnapshotStore> OpenSnapshot() override { return std::make_unique<MemSnap>(); }
    uint64_t term{0}; int voted{kNilNode};
};
class SimpleTimer : public ITimer {
public:
    SimpleTimer()=default;
    ~SimpleTimer(){
        stopAll();
    }
    void stopAll(){
        running_=false;
    }
    void After(std::chrono::milliseconds delay, std::function<void()> fn) override {
        std::thread([this,delay,fn]{
            std::this_thread::sleep_for(delay);
            if(running_){
                fn();
            }
        }).detach();
    }
    void Every(std::chrono::milliseconds interval, std::function<void()> fn) override {
        std::thread([this,interval,fn]{
            while(running_){
                std::this_thread::sleep_for(interval);
                if(running_) fn();
            }
        }).detach();
    }
private:
    std::atomic<bool> running_{true};
};

int main(int argc, char** argv) {
    (void)argc; (void)argv;
    int my_id = 1;
    std::vector<int> peers = {2,3};

    auto storage = std::make_shared<MemStorage>();
    auto rpc = MakeRpcAdapter(my_id, peers, "0.0.0.0:7001");
    auto sm = std::make_shared<KvStateMachine>();
    auto timer = std::make_shared<SimpleTimer>();

    RaftNode node(my_id, peers, storage, rpc, sm, timer);
    node.Start();

    std::cout << "Raft node started (skeleton).\n";
    // Keep running...
    std::this_thread::sleep_for(std::chrono::hours(24));
    return 0;
}