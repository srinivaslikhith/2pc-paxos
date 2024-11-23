#include "database.h"
#include <iostream>
#include <algorithm>
#include <uuid/uuid.h>

std::string Transaction::generate_uuid() {
    uuid_t uuid;
    uuid_generate_time(uuid);
    char uuid_str[37];
    uuid_unparse(uuid, uuid_str);
    return std::string(uuid_str);
}

// Transaction COnstructor
Transaction::Transaction(const std::string& sender_name, const std::string& receiver_name, int amt, const std::string& transaction_id)
    : sender(sender_name),
      receiver(receiver_name),
      amount(amt),
      txn_id(transaction_id.empty() ? generate_uuid() : transaction_id),
      creation_time(std::chrono::system_clock::now())
{}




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
    collection_name_ = "S" + std::to_string(server_id) + "C" + std::to_string(cluster_id);
    std::cout << "Initializing database for Server S" << server_id
              << " in Cluster C" << cluster_id
              << " with collection: " << collection_name_ << std::endl;

    createDatabaseIfNotExists();
    createCollectionIfNotExists();

    auto client = pool_->acquire();
    auto collection = (*client)[db_name_]["client_shard_mapping"];
    auto count = collection.count_documents({});

    if (count == 0) {
        std::cout << "No shard mapping found in MongoDB. Initializing new mapping..." << std::endl;
        initClientShardMapping();
        persistClientShardMapping();
        // Initialize server port mapping after client shard mapping
        initServerPortMapping();
    } else {
        std::cout << "Found existing shard mapping in MongoDB. Loading..." << std::endl;
        loadClientShardMapping();
        // Load existing server port mapping
        loadServerPortMapping();
    }
}

void Database::loadServerPortMapping() {
    std::cout << "Loading SERVER_PORT_MAPPING from MongoDB..." << std::endl;
    auto client = pool_->acquire();
    auto collection = (*client)[db_name_]["server_port_mapping"];
    
    SERVER_PORT_MAPPING.clear();
    auto cursor = collection.find({});
    
    for (const auto& doc : cursor) {
        std::string server_id = doc["server_id"].get_string().value.data();
        std::string address = doc["address"].get_string().value.data();
        SERVER_PORT_MAPPING[server_id] = address;
        std::cout << "Loaded mapping: " << server_id << " -> " << address << std::endl;
    }
}

void Database::initServerPortMapping() {
    int port_start = 8000;
    std::cout << "\nInitializing SERVER_PORT_MAPPING..." << std::endl;
    
    // Create set to track unique server IDs
    std::set<std::string> unique_servers;
    
    // Collect all unique server IDs from CLIENT_SHARD_MAPPING
    for (const auto& [servers, range] : CLIENT_SHARD_MAPPING) {
        for (const auto& server : servers) {
            unique_servers.insert(server);
        }
    }
    
    // Create port mapping for each server
    SERVER_PORT_MAPPING.clear();
    for (const auto& server : unique_servers) {
        std::string address = "localhost:" + std::to_string(port_start);
        SERVER_PORT_MAPPING[server] = address;
        std::cout << "Mapped " << server << " to " << address << std::endl;
        port_start++;
    }

    // Persist to MongoDB
    auto client = pool_->acquire();
    auto collection = (*client)[db_name_]["server_port_mapping"];
    
    // Check if mapping already exists
    if (collection.count_documents({}) == 0) {
        std::cout << "Persisting SERVER_PORT_MAPPING to MongoDB..." << std::endl;
        using bsoncxx::builder::basic::document;
        using bsoncxx::builder::basic::kvp;
        
        for (const auto& [server_id, address] : SERVER_PORT_MAPPING) {
            document doc;
            doc.append(kvp("server_id", server_id));
            doc.append(kvp("address", address));
            collection.insert_one(doc.view());
        }
    } else {
        std::cout << "SERVER_PORT_MAPPING already exists in MongoDB, skipping persistence." << std::endl;
    }
}


void Database::persistClientShardMapping() {
    auto client = pool_->acquire();
    auto collection = (*client)[db_name_]["client_shard_mapping"];
    
    using bsoncxx::builder::basic::array;
    using bsoncxx::builder::basic::document;
    using bsoncxx::builder::basic::kvp;

    for (const auto& [key, value] : CLIENT_SHARD_MAPPING) {
        // Create the servers array
        array servers_builder;
        for (const auto& server : key) {
            servers_builder.append(server);
        }

        // Create the values array
        array values_builder;
        values_builder.append(value[0]);
        values_builder.append(value[1]);

        // Build the complete document
        document doc;
        doc.append(kvp("shard_key", servers_builder.view()));
        doc.append(kvp("shard_value", values_builder.view()));

        // Insert the document
        collection.insert_one(doc.view());
    }
}

void Database::loadClientShardMapping() {
    auto client = pool_->acquire();
    auto collection = (*client)[db_name_]["client_shard_mapping"];
    auto cursor = collection.find({});
    
    for (const auto& doc : cursor) {
        std::vector<std::string> shard_key;
        std::vector<int> shard_value;
        
        // Extract shard_key from document using modern API
        auto key_array = doc["shard_key"].get_array().value;
        for (const auto& element : key_array) {
            // Use get_string() instead of deprecated get_utf8()
            shard_key.push_back(element.get_string().value.data());
        }
        
        // Extract shard_value from document
        auto value_array = doc["shard_value"].get_array().value;
        for (const auto& element : value_array) {
            shard_value.push_back(element.get_int32().value);
        }
        
        CLIENT_SHARD_MAPPING[shard_key] = shard_value;
    }
}

void Database::initClientShardMapping() {
    int start_id = 1;
    int cluster_count = 1;
    int entries_per_shard = TOTAL_ENTRIES / num_clusters_;
    int start_server = 1;
    
    while (cluster_count <= num_clusters_) {
        std::vector<std::string> shard_key;
        for (int i = 0; i < servers_per_cluster_; i++) {
            std::string server_name = "S" + std::to_string(start_server++);
            shard_key.push_back(server_name);
            std::cout << "pushing " << server_name << " to shard key\n";
        }
        
        std::vector<int> shard_value;
        shard_value.push_back(start_id);
        int end_id = start_id + entries_per_shard - 1;
        shard_value.push_back(end_id);
        
        CLIENT_SHARD_MAPPING[shard_key] = shard_value;
        start_id = end_id + 1;
        cluster_count++;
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

void Database::updateBalances(const std::string& sender_id, const std::string& receiver_id, int amount) {
    using bsoncxx::builder::basic::document;
    using bsoncxx::builder::basic::kvp;
    using bsoncxx::builder::basic::make_document;

    auto client = pool_->acquire();
    auto collection = (*client)[db_name_][collection_name_];

    try {
        // Get sender's balance
        auto filter_sender = make_document(kvp("id", std::stoi(sender_id)));
        auto sender_doc = collection.find_one(filter_sender.view());

        // Get receiver's balance
        auto filter_receiver = make_document(kvp("id", std::stoi(receiver_id)));
        auto receiver_doc = collection.find_one(filter_receiver.view());

        if (sender_doc && receiver_doc) {
            int sender_balance = (*sender_doc)["balance"].get_int32();
            int receiver_balance = (*receiver_doc)["balance"].get_int32();

            // Update sender
            auto update_sender = make_document(
                kvp("$set", make_document(
                    kvp("balance", sender_balance - amount)
                ))
            );
            collection.update_one(filter_sender.view(), update_sender.view());

            // Update receiver
            auto update_receiver = make_document(
                kvp("$set", make_document(
                    kvp("balance", receiver_balance + amount)
                ))
            );
            collection.update_one(filter_receiver.view(), update_receiver.view());
        }
    } catch (const std::exception& e) {
        throw std::runtime_error("Error updating balances: " + std::string(e.what()));
    }
}