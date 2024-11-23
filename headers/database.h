#pragma once

#include <mongocxx/client.hpp>
#include <mongocxx/pool.hpp>
#include <bsoncxx/builder/stream/document.hpp>
#include <string>
#include <memory>
#include <map>
#include <list>
#include <set>
#include <bsoncxx/builder/basic/document.hpp>
#include <bsoncxx/builder/basic/kvp.hpp>
#include <bsoncxx/json.hpp>
#include "config.h"
#include <bsoncxx/types.hpp>
using bsoncxx::builder::basic::kvp;

struct Transaction{
    std::string sender;
    std::string receiver;
    int amount;
    std::string txn_id;
    std::chrono::system_clock::time_point creation_time;
    std::chrono::system_clock::time_point commit_time;
    int64_t start_time;

    Transaction(const std::string& sender_name, const std::string& receiver_name, int amt, const std::string& transaction_id = "");
    void setCommitTime() {
        commit_time = std::chrono::system_clock::now();
    }
    std::string generate_uuid();
};

class Database {
public:
    Database(std::shared_ptr<mongocxx::pool> pool, const std::string& db_name, int cluster_id, int server_id, int num_clusters, int servers_per_cluster, bool init_mappings);

    std::list<Transaction> transactionBlocks;

    void createDatabaseIfNotExists();
    void createCollectionIfNotExists();
    //void insertData(const std::map<std::string, bsoncxx::document::value>& data);
    void fetchAllData();
    std::string getCollectionName() const { return collection_name_; }
    int getClusterId() const { 
        return cluster_id_; 
    }
    void updateBalances(const std::string& sender_id, const std::string& receiver_id, int amount);
    void initializeClusterData();
    void initClientShardMapping();
    void persistClientShardMapping();
    void loadClientShardMapping();
    void initServerPortMapping();
    void loadServerPortMapping();
    std::shared_ptr<mongocxx::pool> pool_;
    std::string db_name_;
    std::string collection_name_;
    int cluster_id_;
    int server_id_;
    int num_clusters_;
    int servers_per_cluster_;
    
    std::string generateCollectionName();
};
