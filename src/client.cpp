#include "client.h"
#include <iostream>

Client::Client(const std::string& address) : address_(address) {
    // Initialize MongoDB driver and pool
    static mongocxx::instance instance{};
    mongocxx::uri uri("mongodb://localhost:27017");
    pool_ = std::make_shared<mongocxx::pool>(uri);
    
    auto client = pool_->acquire();
    auto db = (*client)["distributed_db"];
    
    std::cout << "Loading mappings from MongoDB..." << std::endl;
    
    // Load CLIENT_SHARD_MAPPING
    auto shard_collection = db["client_shard_mapping"];
    auto cursor = shard_collection.find({});

    for (const auto& doc : cursor) {
        std::vector<std::string> shard_key;
        std::vector<int> shard_value;
        
        auto key_array = doc["shard_key"].get_array().value;
        for (const auto& element : key_array) {
            shard_key.push_back(element.get_string().value.data());
        }
        
        auto value_array = doc["shard_value"].get_array().value;
        for (const auto& element : value_array) {
            shard_value.push_back(element.get_int32().value);
        }
        
        CLIENT_SHARD_MAPPING[shard_key] = shard_value;
    }

    // Print CLIENT_SHARD_MAPPING
    std::cout << "CLIENT_SHARD_MAPPING:" << std::endl;
    for (const auto& [servers, range] : CLIENT_SHARD_MAPPING) {
        std::cout << "Servers: ";
        for (const auto& server : servers) {
            std::cout << server << " ";
        }
        std::cout << "Range: [" << range[0] << ", " << range[1] << "]" << std::endl;
    }

    // Load SERVER_PORT_MAPPING
    auto port_collection = db["server_port_mapping"];
    auto port_cursor = port_collection.find({});
    
    SERVER_PORT_MAPPING.clear();
    for (const auto& doc : port_cursor) {
        std::string server_id = doc["server_id"].get_string().value.data();
        std::string address = doc["address"].get_string().value.data();
        SERVER_PORT_MAPPING[server_id] = address;
    }

    std::cout << "Server port mappings loaded." << std::endl;
}

void Client::StartServer(const std::string& address) {
    server_thread_ = std::thread([this, address]() {
        std::string server_address(address);
        grpc::ServerBuilder builder;
        builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
        builder.RegisterService(this);
        std::unique_ptr<grpc::Server> server(builder.BuildAndStart());
        std::cout << "Client listening on " << server_address << std::endl;
        server->Wait();
    });
    server_thread_.detach();
}

void Client::InitializeStubs() {
    for (const auto& [server_id, address] : SERVER_PORT_MAPPING) {
        auto channel = grpc::CreateChannel(address, grpc::InsecureChannelCredentials());
        stubs_[server_id] = twopc::TwoPCService::NewStub(channel);
    }
    std::cout << "Initialized stubs for all servers" << std::endl;
}

void Client::ConnectToServer(const std::string& server_id, bool is_alive) {
    if (stubs_.find(server_id) == stubs_.end()) {
        std::cerr << "No stub found for server: " << server_id << std::endl;
        return;
    }

    grpc::ClientContext context;
    twopc::ConnectRequest request;
    twopc::ConnectResponse response;
    request.set_is_alive(is_alive);
    grpc::Status status = stubs_[server_id]->Connect(&context, request, &response);

    if (!status.ok()) {
        std::cerr << "Failed to connect to server " << server_id 
                  << ". Error: " << status.error_message() << std::endl;
    }
}

std::shared_ptr<twopc::TwoPCService::Stub> Client::GetStub(const std::string& server_id) {
    if (stubs_.find(server_id) == stubs_.end()) {
        throw std::runtime_error("No stub found for server: " + server_id);
    }
    return stubs_[server_id];
}

std::tuple<bool, std::vector<std::string>, std::vector<std::string>> Client::isIntraShard(int& sender, int& receiver) {
    std::vector<std::string> sender_cluster, receiver_cluster;
    
    for (const auto& [servers, range] : CLIENT_SHARD_MAPPING) {
        int start = range[0];
        int end = range[1];
        
        if (sender >= start && sender <= end) {
            sender_cluster = servers;
        }
        if (receiver >= start && receiver <= end) {
            receiver_cluster = servers;
        }
        
        if (sender >= start && sender <= end && receiver >= start && receiver <= end) {
            return std::make_tuple(true, servers, std::vector<std::string>());
        }
    }
    
    return std::make_tuple(false, sender_cluster, receiver_cluster);
}

std::string Client::findContactServer(const std::vector<std::string>& cluster_servers, 
                                    const std::set<std::string>& contact_servers) {
    for (const auto& server : cluster_servers) {
        if (contact_servers.find(server) != contact_servers.end()) {
            return server;
        }
    }
    return "";
}

void Client::ProcessTransaction(const std::string& from_account, 
                              const std::string& to_account,
                              int amount, 
                              std::set<std::string>& contact_servers) {
    std::cout << "\nProcessing transaction: " << from_account << " -> "
              << to_account << " amount: " << amount << std::endl;

    int sender = std::stoi(from_account);
    int receiver = std::stoi(to_account);
    auto [is_intra, cluster1_servers, cluster2_servers] = isIntraShard(sender, receiver);

    if (is_intra) {
        std::string contact_server = findContactServer(cluster1_servers, contact_servers);
        if (contact_server.empty()) {
            std::cerr << "Error: No valid contact server found in the cluster servers!" << std::endl;
            return;
        }
        
        std::cout << "Intra-shard transaction using contact server: " << contact_server << std::endl;

        if (stubs_.find(contact_server) == stubs_.end()) {
            std::cerr << "Error: No stub found for contact server: " << contact_server << std::endl;
            return;
        }

        std::shared_ptr<twopc::TwoPCService::Stub> stub_ = stubs_[contact_server];
        grpc::ClientContext context;
        twopc::IntraTxnRequest request;
        request.set_sender(from_account);
        request.set_receiver(to_account);
        request.set_amount(amount);
        twopc::IntraTxnResponse response;
        
        try {
            grpc::Status status = stub_->ProcessTxnIntra(&context, request, &response);
            if (status.ok()) {
                std::cout << "Transaction processed successfully" << std::endl;
            } else {
                std::cerr << "Transaction failed: " << status.error_message() << std::endl;
            }
        } catch (const std::exception& e) {
            std::cerr << "Exception during transaction: " << e.what() << std::endl;
        }

    } else {
        std::string contact_server1 = findContactServer(cluster1_servers, contact_servers);
        std::string contact_server2 = findContactServer(cluster2_servers, contact_servers);

        if (contact_server1.empty() || contact_server2.empty()) {
            std::cerr << "Error: Could not find valid contact servers for cross-shard transaction!" << std::endl;
            return;
        }

        std::cout << "Cross-shard transaction using contact servers: " 
                  << contact_server1 << " and " << contact_server2 << std::endl;

         // Phase 1: Prepare (this will trigger Paxos in each cluster)
        bool prepared1 = false, prepared2 = false;
        
        // Send prepare to both clusters with timeout
        auto start_time = std::chrono::steady_clock::now();
        const int TIMEOUT_SECONDS = 1;

        std::future<bool> prepare1 = std::async(std::launch::async, [&]() {
            grpc::ClientContext context;
            twopc::CrossShardPrepareRequest request;
            twopc::CrossShardPrepareResponse response;

            request.set_sender(from_account);
            request.set_receiver(to_account);
            request.set_amount(amount);

            auto status = stubs_[contact_server1]->PrepareTxn(&context, request, &response);
            return status.ok() && response.prepared();
        });

        std::future<bool> prepare2 = std::async(std::launch::async, [&]() {
            grpc::ClientContext context;
            twopc::CrossShardPrepareRequest request;
            twopc::CrossShardPrepareResponse response;

            request.set_sender(from_account);
            request.set_receiver(to_account);
            request.set_amount(amount);

            auto status = stubs_[contact_server2]->PrepareTxn(&context, request, &response);
            return status.ok() && response.prepared();
        });

        // Wait for responses or timeout
        bool timeout = false;
        while (std::chrono::steady_clock::now() - start_time < std::chrono::seconds(TIMEOUT_SECONDS)) {
            if (prepare1.wait_for(std::chrono::milliseconds(0)) == std::future_status::ready &&
                prepare2.wait_for(std::chrono::milliseconds(0)) == std::future_status::ready) {
                prepared1 = prepare1.get();
                prepared2 = prepare2.get();
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        if (std::chrono::steady_clock::now() - start_time >= std::chrono::seconds(TIMEOUT_SECONDS)) {
            timeout = true;
        }
        bool should_commit = !timeout && prepared1 && prepared2;
        if (should_commit) {
            std::cout << "commited in both the clusters.\n";
        }
         // Broadcast commit/abort to all servers in both clusters
        auto broadcast_decision = [this](const std::string& server_id, bool commit_decision,
                                    const std::string& from_account, const std::string& to_account,
                                    int amount) {
            grpc::ClientContext context;
            twopc::CrossShardCommitRequest request;
            twopc::CrossShardCommitResponse response;

            request.set_is_commit(commit_decision);
            request.set_sender(from_account);
            request.set_receiver(to_account);
            request.set_amount(amount);

            auto status = stubs_[server_id]->CommitTxn(&context, request, &response);
            return status.ok() && response.success();
        };

        // Get all servers from both clusters
        std::set<std::string> all_servers;
        for (const auto& server : cluster1_servers) {
            all_servers.insert(server);
        }
        for (const auto& server : cluster2_servers) {
            all_servers.insert(server);
        }
        // Broadcast decision to all servers in parallel
        std::vector<std::future<bool>> broadcast_futures;
        for (const auto& server : all_servers) {
            if (stubs_.find(server) != stubs_.end()) {
                broadcast_futures.push_back(
                    std::async(std::launch::async,
                        broadcast_decision,
                        server,
                        should_commit,
                        from_account,
                        to_account,
                        amount
                    )
                );
            }
        }
        // Wait for all broadcasts to complete
        bool all_broadcasts_successful = true;
        for (auto& future : broadcast_futures) {
            if (!future.get()) {
                all_broadcasts_successful = false;
                break;
            }
        }
        if (should_commit) {
        if (all_broadcasts_successful) {
            std::cout << "Transaction committed successfully across all servers" << std::endl;
        } else {
            std::cout << "Warning: Some servers failed to acknowledge commit" << std::endl;
        }
        } else {
            std::cout << "Transaction aborted. Reason: " 
                    << (timeout ? "Timeout during prepare phase" 
                                : "One or more servers failed to prepare") << std::endl;
            if (!all_broadcasts_successful) {
                std::cout << "Warning: Some servers failed to acknowledge abort" << std::endl;
            }
        }
    }
}

void Client::printBalance(int account_id) {
    auto client = pool_->acquire();
    auto db = (*client)["distributed_db"];

    std::cout << "\nPrinting balance for account " << account_id << " across all servers:\n" << std::endl;

    // Track which cluster we're in (1, 2, 3 etc.)
    int current_cluster = 1;

    for (const auto& [servers, range] : CLIENT_SHARD_MAPPING) {
        std::cout << "Cluster C" << current_cluster << ":" << std::endl;
        
        for (const auto& server : servers) {
            // Form collection name by combining server ID and cluster number
            std::string collection_name = server + "C" + std::to_string(current_cluster);
            try {
                auto collection = db[collection_name];
                
                using bsoncxx::builder::basic::document;
                using bsoncxx::builder::basic::kvp;
                
                document filter;
                filter.append(kvp("id", account_id));
                
                auto doc = collection.find_one(filter.view());
                
                if (doc) {
                    int balance = (*doc)["balance"].get_int32();
                    std::cout << collection_name << ": " << balance << std::endl;
                } else {
                    std::cout << collection_name << ": Account not found" << std::endl;
                }
            } catch (const std::exception& e) {
                std::cerr << "Error querying " << collection_name << ": " << e.what() << std::endl;
            }
        }
        std::cout << std::endl;
        current_cluster++;
    }
}

void Client::printAllDatastores() {
    std::cout << "\nPrinting all server datastores:" << std::endl;
    std::cout << std::string(50, '=') << std::endl;

    for (const auto& [server_id, stub] : stubs_) {
        grpc::ClientContext context;
        twopc::PrintDbRequest request;
        twopc::PrintDbResponse response;

        auto status = stub->PrintDatastore(&context, request, &response);
        if (status.ok()) {
            std::cout << "Server " << server_id << ":" << std::endl;
            std::cout << response.data();
            std::cout << std::string(50, '-') << std::endl;
        } else {
            std::cerr << "Failed to get datastore from server " << server_id 
                      << ": " << status.error_message() << std::endl;
        }
    }
}