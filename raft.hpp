#pragma once
#include"types.hpp"
#include"storage.hpp"
#include"sm.hpp"
#include"timer.hpp"
#include"rpc.hpp"
#include"common.h"
#include<atomic>
#include<mutex>
#include<condition_variable>

class IRpcAdapter;
class RaftNode{
public:
    RaftNode(int my_id,std::vector<int>peers,std::shared_ptr<IRaftStorage> storage,
            std::shared_ptr<IRpcAdapter> rpc,std::shared_ptr<IStateMachine> sm,std::shared_ptr<ITimer> timer);
    
    std::future<Status> Propose(const std::string& cmd);
    std::future<ReadResult> ReadIndex(const std::string& ctx);

    void Start();
    void Stop();

    RequestVoteResp HandleRequestVote(const RequestVoteReq& req);
    AppendEntriesResp HandleAppendEntries(const AppendEntriesReq& req);
    // InstallSnapshotResp HandleInstallSnapshot(const InstallSnapshotReq& req);
    
    void RequestVote(int peer,const RequestVoteReq& req,RequestVoteResp& resp);
    void AppendEntries(int peer,const AppendEntriesReq& req,AppendEntriesResp& resp);
    // void InstallSnapshot(int peer,const InstallSnapshotReq& req,InstallSnapshotResp& resp);
    void resetElectionTimer();

private:
    int logIndex();
    int logTerm(int index);
    void becomeFollower(uint64_t newTerm,int leader=kNilNode);
    void becomeCandidate();
    void becomeLeader();

    void electionTick();
    void heartbeatTick();
    uint_64 m_heartbeat=0;


    // void replicateTo(int peer);
    // void onAppendResp(int peert,const AppendEntriesResp& r);

    void applyLoop();

    const LogEntry* entry(uint64_t idx) const;
    bool logUpToDate(uint64_t lastLogIndex,uint64_t lastLogTerm) const;

    const int id_;
    const std::vector<int> peers_;
    std::shared_ptr<IRaftStorage> storage_;
    std::unique_ptr<ILog> log_;
    std::unique_ptr<ISnapshotStore> snaps_;
    std::shared_ptr<IRpcAdapter> rpc_;
    std::shared_ptr<IStateMachine> sm_;
    std::shared_ptr<ITimer> timer_;

    std::atomic<Role> role_{Role::Follower};
    std::atomic<uint64_t> currentTerm_{0};
    std::atomic<int> votedFor_{kNilNode};

    std::atomic<uint64_t> commitIndex_{0};
    std::atomic<uint64_t> lastApplied_{0};
    std::vector<uint64_t> nextIndex_;
    std::vector<uint64_t> matchIndex_;

    std::atomic<int> leaderId_{kNilNode};

    std::mutex mtx_;
    std::condition_variable applyCv_;
    std::atomic<bool> running_{false};
    std::shared_ptr<RPCServer> rpcServer;
};

std::shared_ptr<IRpcAdapter> MakeRpcAdapter(int my_id,const std::vector<int>& peers, const std::string& listen_addr);

RaftNode::RaftNode(int my_id,std::vector<int> peers,std::shared_ptr<IRaftStorage> storage,std::shared_ptr<IRpcAdapter> rpc,
                   std::shared_ptr<IStateMachine> sm,std::shared_ptr<ITimer> timer):id_(my_id),peers_(std::move(peers)),storage_(std::move(storage)),rpc_(std::move(rpc)),sm_(std::move(sm)),timer_(std::move(timer)){
        log_=storage_->OpenLog();
        snaps_=storage_->OpenSnapshot();
        nextIndex_.resize(peers_.size(),log_->LastIndex()+1);
        matchIndex_.resize(peers_.size(),0);
        rpcServer=std::make_shared<RPCServer>();
}

void RaftNode::Start(){
    running_=true;

    //注册各种rpc
    rpcServer->register_function("RequestVote",this,&RaftNode::HandleRequestVote);
    rpcServer->register_function("AppendEntries",this,&RaftNode::HandleAppendEntries);
    rpcServer->register_function("InstallSnapshot",this,&RaftNode::HandleInstallSnapshot);

    //启动RaftLoop
    std::thread([this]{RaftLoop();}).detach();

    //启动状态机应用线程
    std::thread([this]{applyLoop();}).detach();

    std::cout<<"raft node "<<id_<<" started"<<std::endl;
}

void RaftNode::RaftLoop(){
    while (true)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(150));

        std::unique_lock<std::mutex> _(m_mutex);
        if (!running_)
            break;

        switch (m_state)
        {
        case Role::Leader:
        {
            //发送心跳给所有的对等节点
            AppendEntriesReq heartbeatReq;
            heartbeatReq.term = currentTerm_;   // 当前任期
            heartbeatReq.leaderId = id_;        // 领导者 ID
            heartbeatReq.prevLogIndex = LogIndex();      // 空日志条目，没有日志
            heartbeatReq.prevLogTerm = LogTerm(LogIndex());       // 空日志条目
            heartbeatReq.leaderCommit = commitIndex_;  // 领导者的提交索引

            // 向每个对等节点发送心跳（除去自己）
            for (int i = 0; i < peers_.size(); ++i) {
                heartbeatReq.entries = {};          // 如果日志空，是心跳，否则是普通日志
                if (i == id_) continue;  // 不向自己发送心跳
                auto& entries=heartbeatReq.entries;
                for(int i=nextIndex[i];i<log_.size();i++){
                    entries.push_back(log_[i]);
                }
                AppendEntriesResp resp;
                try {
                    // 发送心跳请求给对等节点
                    AppendEntries(i, heartbeatReq, resp);
                    // 如果心跳失败，可以选择重新尝试或者记录错误
                    if (!resp.success) {
                        std::cerr << "Failed to send heartbeat to peer " << i << std::endl;
                    } else{
                        nextIndex[i] += LogIndex();
                        matchIndex[i] = nextIndex[i] - 1;
                        //advanceCommitIndex(); //尝试更新commitIndex
                    }
                } catch (const std::exception& e) {
                    std::cerr << "Error while sending heartbeat to peer " << i << ": " << e.what() << std::endl;
                }
            }
        }
        break;
        case Role::Candidate:
            break;
        case Role::Folower:
        {
            // 心跳计数，超时则触发选举
            if (++m_heartbeat == 6)
            {
                m_heartbeat=0;
                becomeCandidate();
            }
        }
        break;
        default:
            return;
        }

        // 保存日志
        if (role_ == Role::Leader && !matchIndex.empty())
        {
            // 不负责为之前的领导留下的过半复制日志专门进行提交，只提交自己任期内的日志
            auto match_vec = matchIndex_;
            std::sort(match_vec.begin(), match_vec.end());
            const auto &mid_index = match_vec[(int)match_vec.size() / 2]; // 超过半数提交
            if (log_[mid_index].term == currentTerm)
            {
                // 提交自己任期日志时能够自动把之前的都提交
                commitIndex_ = std::max(mid_index, commitIndex_);
            }
        }

        applyCommittedLogs(); //应用到状态机
    }
}

void RaftNode::Stop(){
    running_=false;
    applyCv_.notify_all();
}

RequestVoteResp RaftNode::HandleRequestVote(const RequestVoteReq& req){
    RequestVoteResp resp;
    resp.term=currentTerm_;
    resp.voteGranted=false;
    if(req.term<currentTerm_) return resp;
    if(req.term>currentTerm_){
        becomeFollower(req.term,kNilNode);
    }

    if(votedFor_!=kNilNode&&voteFor_!=req.candidateId){
        resp.voteGranted=false;
        return resp;
    }

    if(logUpToDate(req.lastLogIndex,req.lastLogTerm)){
        votedFor_=req.candidate;
        resp.voteGranted=true;

        //持久化投票信息
        //persistVote();
    }
    return resp;
}

void RaftNode::RequestVote(int peer,const RequestVoteReq& req,RequestVoteResp& resp){
    auto sock=peer;
    auto[ok,j]=request(sock,"RequestVote",req);
    if(!ok){
        throw std::runtime_error("RequestVote failed to connect");
    }
    resp=j["result"].get<RequestVoteResp>();
}

// 在 HandleAppendEntries 函数中，实际上 没有明确区分普通日志和心跳日志，这是因为在 Raft 协议中，心跳是通过发送一个 空的日志条目（即没有日志条目或 entries 为空）来实现的。
AppendEntriesResp RaftNode::HandleAppendEntries(const AppendEntriesReq& req){
    AppendEntriesResp resp;
    resp.term=currentTerm_;
    resp.success=false;
    if(req.term<currentTerm_){
        return resp;
    }

    becomeFollower(req.term,req.leaderId);

    //检查日志一致性
    if(req.prevLogIndex>logIndex()||logTerm(req.prevLogIndex)!=req.prevLogTerm){
        resp.success=false;
        return resp;
    }

    //日志一致，截断并追加新日志条目
    int startIdx=req.prevLogIndex+1;
    if(startIdx<logIndex()){
        log_.resize(startIdx);
    }

    //追加日志条目
    for(int i=0;i<req.entries.size();i++){
        log_.push_back(req.entries[i]);
    }

    //更新提交索引
    if(req.leaderCommit>commitIndex_){
        commitIndex_=std::min(req.leaderCommit,logIndex());
        applyCommittedLogs();
    }
    resp.success=true;
    return resp;
}

//当前日志最后位置索引
int RaftNode::logIndex(){
    return log_.size()-1;
}

//返回对应日志条目的任期
int RaftNode::logTerm(int index){
    if(index<0||index>=log_.size()){
        return -1;
    }
    return log_[index].term;
}

void RaftNode::AppendEntries(int peer,const AppendEntriesReq& req,AppendEntriesResp& resp){
    auto sock=peer;
    auto [ok,j]=request(sock,"AppendEntries",req);
    if(!ok){
        throw std::runtime_error("AppendEntries failed to connect");
    }
    resp=j["result"].get<AppendEntriesResp>();
}

// InstallSnapshotResp RaftNode::HandleInstallSnapshot(const InstallSnapshotReq& req){
//     InstallSnapshotResp resp;
//     resp.term=currentTerm_;
//     if(req.term<currentTerm_){
//         return resp;
//     }
//     if(req.term>currentTerm_){
//         becomeFollower(req.term,req.leaderId);
//     }
    

//     leaderId_=req.leaderId;//更新领导者id
//     if(req.lastIncludeIndex>=logIndex()){

//     }
//     return resp;
// }

// void RaftNode::InstallSnapshot(int peer,const InstallSnapshotReq& req,InstallSnapshotResp& resp){
//     auto sock=peer;
//     auto [ok,j]=request(sock,"InstallSnapshot",req);
//     if(!ok){
//         throw std::runtime_error("AppendEntries failed to connect");
//     }
//     resp=j["result"].get<InstallSnapshotResp>();
// }

void RaftNode::becomeFollower(uint64_t newTerm,int leader){
    m_heartbeat=0;
    currentTerm_=newTerm;
    votedFor_=kNilNode;
    role_=Role::Follower;
    leaderId_=leader;
    // 持久化硬状态信息
    storage_->PersistHardState(currentTerm_,votedFor_);//使用持久化存储接口保存硬状态
}

void RaftNode::becomeCandidate(){
    m_heartbeat = 0;
    role_ = Role::Candidate;
    electionLoop();
}

void RaftNode::becomeLeader(){
    role_=Role::Leader;
    m_heartbeat = 0;
    std::fill(nextIndex_.begin(),nextIndex_.end(),log_->LastIndex()+1);
    std::fill(matchIndex_.begin(),matchIndex_.end(),0);
}

void RaftNode::electionLoop(){
    while (true)
    {
        // 随机计时器
        std::random_device rd;
        std::default_random_engine eng(rd());
        std::uniform_int_distribution<int> dist(100, 300);
        const auto &sleep = dist(eng);
        PRINT("sleep:", sleep);
        std::this_thread::sleep_for(std::chrono::milliseconds(sleep));

        std::unique_lock<std::mutex> _(mtx_);
        if (!running_ || role_ != Role::Candidate) // 计时期间可能不是候选人了
            break;

        // 任期+1，并投自己一票
        int votesReceived = 1;
        ++currentTerm;
        votedFor_ = m_id;
        PRINT("vote self");

        RequestVoteReq req;
        req.term=currentTerm_;
        req.candidateId=id_;

        req.lastLogIndex=logIndex();
        req.lastLogTerm=logTerm(logIndex());

        for(auot peer:peers_){
            RequestVoteResp resp;
            try {
                // 使用已有的 RequestVote 函数向对等节点发送投票请求
                RequestVote(peer, req, resp);

                if (resp.voteGranted) {
                    votesReceived++;
                }

                // 如果获得超过半数的投票，成为领导者
                if (votesReceived > peers_.size() / 2) {
                    becomeLeader();  // 成为领导者
                    return;  // 成为领导者后不再继续
                }
            } catch (const std::exception& e) {
                std::cerr << "Failed to request vote from peer " << peer << ": " << e.what() << std::endl;
                // 发送投票请求失败，忽略
            }
        }
    }
}

// void RaftNode::replicateTo(int peer){

// }

// void RaftNode::onAppendResp(int peer,const AppendEntriesResp& resp){

// }


void RaftNode::applyCommittedLogs() {
    // 将已提交的日志应用到状态机
    while (lastApplied_ < commitIndex_) {
        lastApplied_++;
        applyLogToStateMachine(log_->GetEntry(lastApplied_));
    }
}

void RaftNode::applyLogToStateMachine(const LogEntry& entry) {
    // 根据日志条目的命令类型来应用到状态机
    std::string command = entry.command;

    // 假设状态机是 KvStateMachine
    // 将命令应用到状态机
    Status status = stateMachine_->Apply(entry.index, command);

    // 检查应用是否成功
    if (status.success) {
        std::cout << "Applied log " << entry.index << " to state machine with command: " << command << std::endl;
    } else {
        std::cerr << "Failed to apply log " << entry.index << " to state machine: " << status.message << std::endl;
    }
}

void RaftNode::applyLoop(){
    while(running_){
        std::unique_lock lk(mtx_);
        applyCv_.wait(lk,[this]{return !running_||lastApplied_<commitIndex_;});
        if(!running_) break;
        //
    }
}

const LogEntry* RaftNode::entry(uint64_t idx)const{
    return nullptr;
}

bool RaftNode::logUpToDate(uint64_t lastLogIndex,uint64_t lastLogTerm)const{
    const auto myLastIdx=log_->LastIndex();
    const auto myLastTerm=log_->Term(myLastIdx);
    if(lastLogTerm!=myLastTerm) return lastLogTerm>myLastTerm;
    return lastLogIndex>=myLastIdx;
}