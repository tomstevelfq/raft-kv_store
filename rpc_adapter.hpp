#pragma once
#include"types.hpp"
#include<functional>
#include<string>
#include<future>
#include<unordered_map>
#include<memory>
#include"rpc.hpp"
#include"common.h"

class IRpcAdapter{
public:
    virtual ~IRpcAdapter()=default;
    virtual void BindHandlers(
        std::function<void(const RequestVoteReq&,RequestVoteResp&)> onVote,
        std::function<void(const AppendEntriesReq&,AppendEntriesResp&)> onAppend,
        std::function<void(const InstallSnapshotReq&,InstallSnapshotResp&)> onInstall
    )=0;

    virtual std::future<RequestVoteResp> RequestVote(int peer,const RequestVoteReq& req)=0;
    virtual std::future<AppendEntriesResp> AppendEntries(int peer,const AppendEntriesReq& req)=0;
    virtual std::future<InstallSnapshotResp> InstallSnapshot(int peer,const InstallSnapshotReq& req)=0;
};

class RpcAdapter:public IRpcAdapter{
private:
    int self_;
    std::string listen_;
    std::vector<int> peers_;
    std::shared_ptr<RPCServer> server_;
    std::function<void(const RequestVoteReq&,RequestVoteResp&)> onVote_;
    std::function<void(const AppendEntriesReq&,AppendEntriesResp&)> onAppend_;
    std::function<void(const InstallSnapshotReq&,InstallSnapshotResp&)> onInstall_;

    std::pair<bool,RequestVoteResp> RpcHandleRequestVote(RequestVoteReq req){
        RequestVoteResp resp{};
        if(onVote_){
            onVote_(req,resp);
        }
        return {true,resp};
    }

    std::pair<bool,AppendEntriesResp> RpcHandleAppendEntries(AppendEntriesReq req){
        AppendEntriesResp resp{};
        if(onAppend_){
            onAppend_(req,resp);
        }
        return {true,resp};
    }

    std::pair<bool,InstallSnapshotResp> RpcHandleInstallSnapshot(InstallSnapshotReq req){
        InstallSnapshotResp resp{};
        if(onInstall_){
            onInstall_(req,resp);
        }
        return {true,resp};
    }

public:
    RpcAdapter(int self,const std::vector<int>& peers,std::string listen):self_(self),peers_(peers),listen_(std::move(listen)){
        server_=std::make_shared<RPCServer>();
    }

    void BindHandlers(
        std::function<void(const RequestVoteReq&,RequestVoteResp&)> onVote,
        std::function<void(const AppendEntriesReq&,AppendEntriesResp&)> onAppend,
        std::function<void(const InstallSnapshotReq&,InstallSnapshotResp&)> onInstall) override{
            onVote_=std::move(onVote);
            onAppend_=std::move(onAppend);
            onInstall_=std::move(onInstall);

            server_->register_function("RequestVote",this,&RpcAdapter::RpcHandleRequestVote);
            server_->register_function("AppendEntries",this,&RpcAdapter::RpcHandleAppendEntries);
            server_->register_function("InstallSnapshot",this,&RpcAdapter::RpcHandleInstallSnapshot);
            //
    }

    std::future<RequestVoteResp> RequestVote(int peer,const RequestVoteReq& req) override{
        return std::async(std::launch::async,[this,peer,req]{
            auto sock=peer;
            auto[ok,j]=request(sock,"RequestVote",req);
            if(!ok){
                throw std::runtime_error("RequestVote failed to connect");
            }
            return j["result"].get<RequestVoteResp>();
        });
    }

    std::future<AppendEntriesResp> AppendEntries(int peer,const AppendEntriesReq& req)override{
        return std::async(std::launch::async,[this,peer,req]{
            auto sock=peer;
            auto [ok,j]=request(sock,"AppendEntries",req);
            if(!ok){
                throw std::runtime_error("AppendEntries failed to connect");
            }
            return j["result"].get<AppendEntriesResp>();
        });
    }

    std::future<InstallSnapshotResp> InstallSnapshot(int peer,const InstallSnapshotReq& req)override{
        return std::async(std::launch::async,[this,peer,req]{
            auto sock=peer;
            auto [ok,j]=request(sock,"InstallSnapshot",req);
            if(!ok){
                throw std::runtime_error("AppendEntries failed to connect");
            }
            return j["result"].get<InstallSnapshotResp>();
        });
    }
};

std::shared_ptr<IRpcAdapter> MakeRpcAdapter(int my_id,const std::vector<int>& peers,const std::string& listen_addr){
    return std::make_shared<RpcAdapter>(my_id,peers,listen_addr);
}