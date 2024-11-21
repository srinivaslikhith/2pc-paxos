#pragma once

#include <mongocxx/client.hpp>
#include <mongocxx/pool.hpp>
#include <bsoncxx/builder/stream/document.hpp>
#include <string>
#include <memory>
#include <map>
#include <bsoncxx/builder/basic/document.hpp>
#include <bsoncxx/builder/basic/kvp.hpp>
#include <bsoncxx/json.hpp>
#include "config.h"
using bsoncxx::builder::basic::kvp;

class Database {
public:
    Database(std::shared_ptr<mongocxx::pool> pool, const std::string& db_name, int cluster_id, int server_id, int num_clusters, int servers_per_cluster);

    void createDatabaseIfNotExists();
    void createCollectionIfNotExists();
    //void insertData(const std::map<std::string, bsoncxx::document::value>& data);
    void fetchAllData();
    std::string getCollectionName() const { return collection_name_; }
    int getClusterId() const { 
        return cluster_id_; 
    }
    void initializeClusterData();
    void initClientShardMapping();

private:
    std::shared_ptr<mongocxx::pool> pool_;
    std::string db_name_;
    std::string collection_name_;
    int cluster_id_;
    int server_id_;
    int num_clusters_;
    int servers_per_cluster_;
    
    std::string generateCollectionName();
};