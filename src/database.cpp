#include "database.h"
#include <iostream>
#include <algorithm>

Database::Database(std::shared_ptr<mongocxx::pool> pool, 
                  const std::string& db_name, 
                  int cluster_id,
                  int server_id,
                  int num_clusters, 
                  int servers_per_cluster)
    : pool_(pool)
    , db_name_(db_name)
    , cluster_id_(cluster_id)
    , server_id_(server_id)
    , num_clusters_(num_clusters)
    , servers_per_cluster_(servers_per_cluster)
{
    // Generate collection name using server and cluster IDs
    collection_name_ = "S" + std::to_string(server_id) + "C" + std::to_string(cluster_id);
    
    std::cout << "Initializing database for Server S" << server_id 
              << " in Cluster C" << cluster_id 
              << " with collection: " << collection_name_ << std::endl;
              
    createDatabaseIfNotExists();
    createCollectionIfNotExists();
    initClientShardMapping();
}

void Database::initClientShardMapping() {
    int start_id = 1;
    int start_server = 1, cluster_count = 1, entrys_per_shard = (TOTAL_ENTRIES/num_clusters_);
    while(cluster_count++ <= num_clusters_) {
        std::vector<std::string> shard_key;
        for(int i = 0; i < num_clusters_; i++) {
            std::string server_name = "S" + std::to_string(start_server++);
            shard_key.push_back(server_name);
        }
        std::vector<int> shard_value;
        shard_value.push_back(start_id);
        int end_id = start_id + entrys_per_shard - 1;
        shard_value.push_back(end_id);
        CLIENT_SHARD_MAPPING[shard_key] = shard_value;
        start_id = end_id + 1; 
    }
}

void Database::createDatabaseIfNotExists() {
    try {
        auto client = pool_->acquire();
        auto admin_db = (*client)["admin"];
        auto command = bsoncxx::builder::stream::document{} << "listDatabases" << 1 << bsoncxx::builder::stream::finalize;
        auto result = admin_db.run_command(command.view());
        auto databases = result.view()["databases"].get_array().value;

        bool db_exists = false;
        for (auto&& db : databases) {
            std::string name = db["name"].get_string().value.to_string();
            if (name == db_name_) {
                db_exists = true;
                break;
            }
        }

        if (!db_exists) {
            auto db = (*client)[db_name_];
            // Create a temporary collection to ensure database exists
            bsoncxx::builder::stream::document create_cmd;
            create_cmd << "create" << "temp";
            db.run_command(create_cmd.view());
            
            // Drop the temporary collection
            bsoncxx::builder::stream::document drop_cmd;
            drop_cmd << "drop" << "temp";
            db.run_command(drop_cmd.view());
            
            std::cout << "Database " << db_name_ << " created successfully!" << std::endl;
        }
    } catch (const std::exception& e) {
        std::cerr << "Error in creating database: " << e.what() << std::endl;
    }
}

void Database::createCollectionIfNotExists() {
    try {
        auto client = pool_->acquire();
        auto db = (*client)[db_name_];
        
        // Check if collection exists
        auto collections = db.list_collection_names();
        bool exists = false;
        for (auto& name : collections) {
            if (name == collection_name_) {
                exists = true;
                break;
            }
        }
        
        if (!exists) {
            // Use run_command instead of deprecated create_collection
            bsoncxx::builder::stream::document create_cmd;
            create_cmd << "create" << collection_name_;
            db.run_command(create_cmd.view());
            std::cout << "Collection " << collection_name_ << " created successfully!" << std::endl;
        }
        else {
            std::cout << "Collection " << collection_name_ << "already exists.\n";
        }
    } catch (const std::exception& e) {
        std::cerr << "Error in creating collection: " << e.what() << std::endl;
    }
}

// void Database::insertData(const std::map<std::string, bsoncxx::document::value>& data) {
//     try {
//         auto client = pool_->acquire();
//         auto collection = (*client)[db_name_][collection_name_];
        
//         for (const auto& [key, doc] : data) {
//             auto result = collection.insert_one(doc.view());
//             if (!result) {
//                 std::cerr << "Failed to insert document with key: " << key << std::endl;
//             }
//         }
//         std::cout << "Successfully inserted " << data.size() << " documents" << std::endl;
//     } catch (const std::exception& e) {
//         std::cerr << "Error in inserting data: " << e.what() << std::endl;
//         throw;
//     }
// }

void Database::fetchAllData() {
    try {
        auto client = pool_->acquire();
        auto collection = (*client)[db_name_][collection_name_];
        auto cursor = collection.find({});
        
        for (auto&& doc : cursor) {
            std::cout << bsoncxx::to_json(doc) << std::endl;
        }
    } catch (const std::exception& e) {
        std::cerr << "Error in fetching data: " << e.what() << std::endl;
    }
}

std::string Database::generateCollectionName() {
    // Generate collection name with new format
    return std::string("S") + std::to_string(server_id_) + 
           "C" + std::to_string(cluster_id_);
}

void Database::initializeClusterData() {
    
    const int entries_per_cluster = TOTAL_ENTRIES / num_clusters_;
    
    try {
        int start_id = ((cluster_id_ - 1) * entries_per_cluster) + 1;
        int end_id = (cluster_id_) * entries_per_cluster;

        std::cout << "Initializing data for cluster " << cluster_id_ 
                 << " with ID range " << start_id << " to " << end_id << std::endl;

        auto client = pool_->acquire();
        auto collection = (*client)[db_name_][collection_name_];

        for(int id = start_id; id <= end_id; id++) {
            bsoncxx::builder::basic::document doc;
            doc.append(kvp("id", id));
            doc.append(kvp("balance", 10));
            doc.append(kvp("cluster_id", cluster_id_));
            
            auto result = collection.insert_one(doc.view());
            if (!result) {
                std::cerr << "Failed to insert document with id: " << id << std::endl;
            }
        }
        
        std::cout << "Data initialization complete for cluster " << cluster_id_ << std::endl;
                  
    } catch (const std::exception& e) {
        std::cerr << "Error initializing cluster data: " << e.what() << std::endl;
        throw;
    }
}