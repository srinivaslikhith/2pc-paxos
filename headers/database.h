#pragma once

#include <mongocxx/client.hpp>
#include <mongocxx/pool.hpp>
#include <bsoncxx/builder/stream/document.hpp>
#include <string>
#include <memory>
#include <map>
#include <list>
#include <set>
#include <sstream>      // For stringstream
#include <iomanip>
#include <bsoncxx/builder/basic/document.hpp>
#include <bsoncxx/builder/basic/kvp.hpp>
#include <bsoncxx/json.hpp>
#include "config.h"
#include <bsoncxx/types.hpp>
#include <iostream>
#include <shared_mutex>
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

    mutable std::shared_mutex txn_mutex;

    void addTransaction(const Transaction& txn) {
        std::unique_lock<std::shared_mutex> lock(txn_mutex);
        transactionBlocks.push_back(txn);
    }
    std::string getTransactionHistory() const {
        std::shared_lock<std::shared_mutex> lock(txn_mutex);
        std::stringstream ss;
        ss << std::setw(8) << "Sender" 
           << std::setw(8) << "Recv" 
           << std::setw(8) << "Amount" << "\n";
        ss << std::string(24, '-') << "\n";

        for (const auto& txn : transactionBlocks) {
            ss << std::setw(8) << txn.sender 
               << std::setw(8) << txn.receiver 
               << std::setw(8) << txn.amount << "\n";
        }
        return ss.str();
    }
    void removeTransaction(const std::string& sender, const std::string& receiver, int amount) {
        std::unique_lock<std::shared_mutex> lock(txn_mutex);
        
        auto it = std::find_if(transactionBlocks.begin(), 
                            transactionBlocks.end(),
                            [&](const Transaction& txn) {
                                return txn.sender == sender &&
                                        txn.receiver == receiver &&
                                        txn.amount == amount;
                            });
        
        if (it != transactionBlocks.end()) {
            transactionBlocks.erase(it);
        }
    }
    
    std::string generateCollectionName();
};
