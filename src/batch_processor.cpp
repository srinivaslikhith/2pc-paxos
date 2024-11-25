#include "batch_processor.h"

const int BatchProcessor::TIMEOUT_MS = 1000;
BatchProcessor::BatchProcessor(Client* client) : client_(client) {}

std::tuple<std::string, std::string, int> BatchProcessor::parseTransaction(const std::string& txn) {
    try {
        std::cout << "Parsing transaction string: " << txn << std::endl;
        
        // Clean the string of any parentheses or extra spaces
        std::string cleaned = std::regex_replace(txn, std::regex("[\\(\\)]"), "");
        cleaned = std::regex_replace(cleaned, std::regex("^\\s+|\\s+$"), "");
        
        std::cout << "Cleaned transaction string: " << cleaned << std::endl;
        
        std::stringstream ss(cleaned);
        std::string sender, receiver, amount_str;
        
        // Get each part
        if (!std::getline(ss, sender, ',')) {
            throw std::runtime_error("Failed to parse sender");
        }
        if (!std::getline(ss, receiver, ',')) {
            throw std::runtime_error("Failed to parse receiver");
        }
        if (!std::getline(ss, amount_str, ',')) {
            throw std::runtime_error("Failed to parse amount");
        }
        
        // Trim whitespace
        sender = std::regex_replace(sender, std::regex("^\\s+|\\s+$"), "");
        receiver = std::regex_replace(receiver, std::regex("^\\s+|\\s+$"), "");
        amount_str = std::regex_replace(amount_str, std::regex("^\\s+|\\s+$"), "");
        
        std::cout << "Parsed values - Sender: '" << sender 
                  << "', Receiver: '" << receiver 
                  << "', Amount: '" << amount_str << "'" << std::endl;
        
        // Verify we have valid numbers
        if (sender.empty() || receiver.empty() || amount_str.empty()) {
            throw std::runtime_error("Empty values not allowed");
        }
        
        int amount = std::stoi(amount_str);
        return std::make_tuple(sender, receiver, amount);
    } catch (const std::exception& e) {
        std::cerr << "Error parsing transaction: " << e.what() << "\n"
                  << "Original transaction string: " << txn << std::endl;
        throw;
    }
}
bool BatchProcessor::processCrossShardTransaction(const std::string& txn_id,
                                                const std::string& sender,
                                                const std::string& receiver,
                                                int amount,
                                                const std::vector<std::string>& sender_cluster,
                                                const std::vector<std::string>& receiver_cluster,
                                                const std::set<std::string>& contact_servers) {
    // Find contact servers for both clusters
    std::string contact_server1 = client_->findContactServer(sender_cluster, contact_servers);
    std::string contact_server2 = client_->findContactServer(receiver_cluster, contact_servers);

    if (contact_server1.empty() || contact_server2.empty()) {
        std::cerr << "Could not find valid contact servers for cross-shard transaction" << std::endl;
        return false;
    }

    // Create transaction record
    auto txn = std::make_shared<CrossShardTransaction>();
    txn->txn_id = txn_id;
    txn->sender = sender;
    txn->receiver = receiver;
    txn->amount = amount;
    txn->start_time = std::chrono::steady_clock::now();
    txn->sender_cluster = sender_cluster;
    txn->receiver_cluster = receiver_cluster;

    {
        std::lock_guard<std::mutex> lock(txn_mutex_);
        active_txns_[txn_id] = txn;
    }

    // Send prepare requests asynchronously
    auto prepare1_future = sendPrepareRequest(contact_server1, sender, receiver, amount);
    auto prepare2_future = sendPrepareRequest(contact_server2, sender, receiver, amount);

    // Wait for responses or timeout
    bool timeout = false;
    bool prepared1 = false;
    bool prepared2 = false;

    auto start_time = std::chrono::steady_clock::now();
    while (std::chrono::steady_clock::now() - start_time < std::chrono::milliseconds(TIMEOUT_MS)) {
        if (prepare1_future.wait_for(std::chrono::milliseconds(0)) == std::future_status::ready &&
            prepare2_future.wait_for(std::chrono::milliseconds(0)) == std::future_status::ready) {
            prepared1 = prepare1_future.get();
            prepared2 = prepare2_future.get();
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }

    if (std::chrono::steady_clock::now() - start_time >= std::chrono::milliseconds(TIMEOUT_MS)) {
        timeout = true;
    }

    bool should_commit = !timeout && prepared1 && prepared2;

    // Combine all servers for broadcasting
    std::set<std::string> all_servers;
    all_servers.insert(sender_cluster.begin(), sender_cluster.end());
    all_servers.insert(receiver_cluster.begin(), receiver_cluster.end());

    // create a delay for decisions broadcast
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    // Broadcast decision
    broadcastDecision(std::vector<std::string>(all_servers.begin(), all_servers.end()),
                     should_commit, sender, receiver, amount);

    // Cleanup
    {
        std::lock_guard<std::mutex> lock(txn_mutex_);
        active_txns_.erase(txn_id);
    }

    return should_commit;
}

void BatchProcessor::processBatch(const std::vector<std::string>& transactions,
                                std::set<std::string>& contact_servers) {
    std::cout << "Starting to process batch of " << transactions.size() << " transactions" << std::endl;
    
    // Separate transactions into intra-shard and cross-shard
    std::vector<std::string> intra_shard_txns;
    std::vector<std::tuple<std::string, std::vector<std::string>, std::vector<std::string>>> cross_shard_txns;

    for (const auto& txn : transactions) {
        try {
            std::cout << "\nProcessing transaction: " << txn << std::endl;
            
            // Parse transaction before structured binding to avoid capture issues
            std::string sender, receiver;
            int amount;
            std::tie(sender, receiver, amount) = parseTransaction(txn);
            
            std::cout << "Successfully parsed transaction - Sender: " << sender 
                      << ", Receiver: " << receiver 
                      << ", Amount: " << amount << std::endl;
            
            int sender_id = std::stoi(sender);
            int receiver_id = std::stoi(receiver);

            auto shard_info = client_->isIntraShard(sender_id, receiver_id);
            bool is_intra = std::get<0>(shard_info);
            auto& cluster1 = std::get<1>(shard_info);
            auto& cluster2 = std::get<2>(shard_info);

            if (is_intra) {
                std::cout << "Adding intra-shard transaction" << std::endl;
                intra_shard_txns.push_back(txn);
            } else {
                std::cout << "Adding cross-shard transaction" << std::endl;
                cross_shard_txns.emplace_back(txn, cluster1, cluster2);
            }
        } catch (const std::exception& e) {
            std::cerr << "Error processing transaction: " << e.what() << std::endl;
            continue; // Skip this transaction and continue with the next one
        }
    }

    std::cout << "\nProcessing " << intra_shard_txns.size() << " intra-shard transactions" << std::endl;
    // Process intra-shard transactions sequentially
    for (const auto& txn : intra_shard_txns) {
        try {
            std::string sender, receiver;
            int amount;
            std::tie(sender, receiver, amount) = parseTransaction(txn);
            client_->ProcessTransaction(sender, receiver, amount, contact_servers);
        } catch (const std::exception& e) {
            std::cerr << "Error during intra-shard transaction: " << e.what() << std::endl;
            continue;
        }
    }

    std::cout << "\nProcessing " << cross_shard_txns.size() << " cross-shard transactions" << std::endl;
    // Process cross-shard transactions concurrently
    std::vector<std::future<bool>> cross_shard_futures;
    for (size_t i = 0; i < cross_shard_txns.size(); i++) {
        try {
            const auto& txn_data = cross_shard_txns[i];
            const auto& txn = std::get<0>(txn_data);
            const auto& cluster1 = std::get<1>(txn_data);
            const auto& cluster2 = std::get<2>(txn_data);
            
            std::string sender, receiver;
            int amount;
            std::tie(sender, receiver, amount) = parseTransaction(txn);
            std::string txn_id = "txn_" + std::to_string(i);

            cross_shard_futures.push_back(
                std::async(std::launch::async,
                    [this, txn_id, sender, receiver, amount, cluster1, cluster2, &contact_servers]() {
                        return processCrossShardTransaction(
                            txn_id, sender, receiver, amount, cluster1, cluster2, contact_servers);
                    }
                )
            );
        } catch (const std::exception& e) {
            std::cerr << "Error setting up cross-shard transaction: " << e.what() << std::endl;
            continue;
        }
    }

    // Wait for all cross-shard transactions to complete
    for (auto& future : cross_shard_futures) {
        try {
            future.wait();
        } catch (const std::exception& e) {
            std::cerr << "Error during cross-shard transaction: " << e.what() << std::endl;
        }
    }
}

void BatchProcessor::broadcastDecision(const std::vector<std::string>& servers,
                                     bool commit_decision,
                                     const std::string& sender,
                                     const std::string& receiver,
                                     int amount) {
    std::vector<std::future<void>> futures;
    
    for (const auto& server : servers) {
        futures.push_back(std::async(std::launch::async, [&]() {
            grpc::ClientContext context;
            twopc::CrossShardCommitRequest request;
            twopc::CrossShardCommitResponse response;

            request.set_is_commit(commit_decision);
            request.set_sender(sender);
            request.set_receiver(receiver);
            request.set_amount(amount);

            auto status = client_->GetStub(server)->CommitTxn(&context, request, &response);
            if (!status.ok()) {
                std::cerr << "Failed to broadcast decision to server " << server << std::endl;
            }
        }));
    }

    for (auto& future : futures) {
        future.wait();
    }
}

std::future<bool> BatchProcessor::sendPrepareRequest(const std::string& contact_server,
                                                   const std::string& sender,
                                                   const std::string& receiver,
                                                   int amount) {
    return std::async(std::launch::async, [this, contact_server, sender, receiver, amount]() {
        grpc::ClientContext context;
        twopc::CrossShardPrepareRequest request;
        twopc::CrossShardPrepareResponse response;

        request.set_sender(sender);
        request.set_receiver(receiver);
        request.set_amount(amount);

        auto status = client_->GetStub(contact_server)->PrepareTxn(&context, request, &response);
        return status.ok() && response.prepared();
    });
}
