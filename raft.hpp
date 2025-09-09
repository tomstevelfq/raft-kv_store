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
    InstallSnapshotResp HandleInstallSnapshot(const InstallSnapshotReq& req);
    
    void RequestVote(int peer,const RequestVoteReq& req,RequestVoteResp& resp);
    void AppendEntries(int peer,const AppendEntriesReq& req,AppendEntriesResp& resp);
    void InstallSnapshot(int peer,const InstallSnapshotReq& req,InstallSnapshotResp& resp);
    void resetElectionTimer();

private:
    int logIndex();
    int logTerm(int index);
    void becomeFollower(uint64_t newTerm,int leader=kNilNode);
    void becomeCandidate();
    void becomeLeader();

    void electionTick();
    void heartbeatTick();


    void replicateTo(int peer);
    void onAppendResp(int peert,const AppendEntriesResp& r);

    void advanceCommitIndex();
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

std::future<Status> RaftNode::Propose(const std::string& cmd){
    std::promise<Status> p;
    p.set_value(Status{false,"TODO: Propose not implemented"});
    return p.get_future();
}

std::future<ReadResult> RaftNode::ReadIndex(const std::string& ctx){
    std::promise<ReadResult> p;
    p.set_value(ReadResult{false,"TODO: ReadIndex not implemented"});
    return p.get_future();
}

void RaftNode::Start(){
    running_=true;

    //注册各种rpc
    rpcServer->register_function("RequestVote",this,&RaftNode::HandleRequestVote);
    rpcServer->register_function("AppendEntries",this,&RaftNode::HandleAppendEntries);
    rpcServer->register_function("InstallSnapshot",this,&RaftNode::HandleInstallSnapshot);

    //周期心跳
    timer_->Every(std::chrono::milliseconds(150),[this]{
        heartbeatTick();
    });

    //随机选举超时，随机区间触发，避免选举冲突
    resetElectionTimer();

    //启动状态机应用线程
    std::thread([this]{applyLoop();}).detach();

    std::cout<<"raft node "<<id_<<" started"<<std::endl;
}

void RaftNode::resetElectionTimer(){
    int timeout=150+(rand()%150);
    timer_->After(std::chrono::milliseconds(timeout),[this]{
        electionTick();
        resetElectionTimer();
    });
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

AppendEntriesResp RaftNode::HandleAppendEntries(const AppendEntriesReq& req){
    AppendEntriesResp resp;
    resp.term=currentTerm_;
    resp.success=false;
    if(req.term<currentTerm_){
        return resp;
    }

    if(req.term>currentTerm_){
        becomeFollower(req.term,req.leaderId);
    }

    leaderId_=req.leaderId;
    
    //检查日志一致性
    if(req.prevLogIndex>logIndex()||logTerm(req.prevLogIndex)!=req.prevLogTerm){
        resp.success=false;
        return resp;
    }

    //日志一致，截断并追加新日志条目
    int startIdx=req.prevLogIndex+1;
    if(startIdx<logIndex()){
        log_=std::vector<LogEntry>(log_.begin(),log_begin()+startIdx);
    }

    //追加日志条目
    for(int i=0;i<req.entries.size();i++){
        log_.push_back(entry);
    }

    //更新提交索引
    if(req.leaderCommit>commitIndex_){
        commitIndex_=std::min(req.leaderCommit,logIndex());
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

InstallSnapshotResp RaftNode::HandleInstallSnapshot(const InstallSnapshotReq& req){
    InstallSnapshotResp resp;
    resp.term=currentTerm_;
    if(req.term<currentTerm_){
        return resp;
    }
    if(req.term>currentTerm_){
        becomeFollower(req.term,req.leaderId);
    }
    

    leaderId_=req.leaderId;//更新领导者id
    if(req.lastIncludeIndex>=logIndex()){
        
    }
    return resp;
}

void RaftNode::InstallSnapshot(int peer,const InstallSnapshotReq& req,InstallSnapshotResp& resp){
    auto sock=peer;
    auto [ok,j]=request(sock,"InstallSnapshot",req);
    if(!ok){
        throw std::runtime_error("AppendEntries failed to connect");
    }
    resp=j["result"].get<InstallSnapshotResp>();
}

void RaftNode::becomeFollower(uint64_t newTerm,int leader){
    currentTerm_=newTerm;
    votedFor_=kNilNode;
    role_=Role::Follower;
    leaderId_=leader;
    //
}

void RaftNode::becomeCandidate(){
    role_=Role::Candidate;
    currentTerm_=currentTerm_+1;
    votedFor_=id_;
    //
}

void RaftNode::becomeLeader(){
    role_=Role::Leader;
    
    std::fill(nextIndex_.begin(),nextIndex_.end(),log_->LastIndex()+1);
    std::fill(matchIndex_.begin(),matchIndex_.end(),0);
    //
}

void RaftNode::electionTick(){

}

void RaftNode::heartbeatTick(){

}

void RaftNode::replicateTo(int peer){

}

void RaftNode::onAppendResp(int peer,const AppendEntriesResp& resp){

}

void RaftNode::advanceCommitIndex(){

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