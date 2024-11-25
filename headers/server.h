#pragma once
#include <mongocxx/instance.hpp>
#include <mongocxx/client.hpp>
#include <mongocxx/uri.hpp>
#include <bsoncxx/builder/basic/kvp.hpp>
#include <bsoncxx/builder/basic/document.hpp>
#include <grpcpp/grpcpp.h>
#include "2pc.grpc.pb.h"
#include "database.h"
#include <memory>
#include "paxos.h"
#include <string>
#include <mutex>
#include <shared_mutex>

using bsoncxx::builder::basic::make_document;
using bsoncxx::builder::basic::kvp;

struct WALEntry {
    int account_id;
    int original_balance;
    int amount;
    bool is_sender;
    int sequence_number;
    bool is_prepared;
    std::string sender;
    std::string receiver;
};



class Server final : public twopc::TwoPCService::Service {
public:
    Server(std::shared_ptr<Database> db, const std::string& server_id, const std::string& cluster_id);
    grpc::Status ProcessTxnIntra(grpc::ServerContext* context, const twopc::IntraTxnRequest* request, twopc::IntraTxnResponse* response) override;
    grpc::Status IntraPrepare(grpc::ServerContext* context, const twopc::IntraPrepareRequest* request, twopc::IntraPrepareResponse* response) override;
    grpc::Status IntraAccept(grpc::ServerContext* context, const twopc::IntraAcceptRequest* request, twopc::IntraAcceptResponse* response) override;
    grpc::Status IntraDecide(grpc::ServerContext* context, const twopc::IntraDecideRequest* request, twopc::IntraDecideResponse* response) override;
    
    grpc::Status Connect(grpc::ServerContext* context, const twopc::ConnectRequest* request, twopc::ConnectResponse* response) override;
    grpc::Status Catchup(grpc::ServerContext* context, const twopc::CatchupRequest* request, twopc::CatchupResponse* response) override;
    grpc::Status PrintDatastore(grpc::ServerContext* context, const twopc::PrintDbRequest* request, twopc::PrintDbResponse* response) override;

    grpc::Status PrepareTxn(grpc::ServerContext* context, const twopc::CrossShardPrepareRequest* request, twopc::CrossShardPrepareResponse* response) override;
    grpc::Status CommitTxn(grpc::ServerContext* context, const twopc::CrossShardCommitRequest* request, twopc::CrossShardCommitResponse* response) override;


    void initLockManager();
    std::string getServerId() const { return server_id_; }
    std::string getClusterId() const { return cluster_id_; }
    std::map<int, int> lock_manager_;
    mutable int accepted_server_count_;
    std::shared_ptr<Database> db_;
    std::string server_id_;
    std::string cluster_id_;
    Paxos paxos_;
    Ballot ballotNum, acceptNum, lastCommitedBallotNum;
    std::mutex txn_mutex_;
    bool is_alive_ = true;
    std::vector<WALEntry> write_ahead_log_;
    std::mutex lock_mutex_, intra_shard_mutex_, db_mutex_;
    std::shared_mutex cross_shard_mutex_;
    // Helper methods
    void logToWAL(int account_id, int original_balance, int amount, bool is_sender, const std::string& sender, const std::string& receiver);
    bool acquireLocks(const std::vector<int>& account_ids);
    void releaseLocks(const std::vector<int>& account_ids);
};
void RunServer(const std::string& server_address, std::shared_ptr<Database> db);
