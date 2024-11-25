#pragma once

#include "client.h"
#include <future>
#include <chrono>
#include <queue>
#include <mutex>
#include <condition_variable>
#include <regex>

class BatchProcessor {
private:
    struct CrossShardTransaction {
        std::string txn_id;
        std::string sender;
        std::string receiver;
        int amount;
        std::chrono::steady_clock::time_point start_time;
        std::vector<std::string> sender_cluster;
        std::vector<std::string> receiver_cluster;
        std::atomic<bool> sender_prepared{false};
        std::atomic<bool> receiver_prepared{false};
    };

    static const int TIMEOUT_MS;
    Client* client_;
    std::map<std::string, std::shared_ptr<CrossShardTransaction>> active_txns_;
    std::mutex txn_mutex_;
    std::condition_variable txn_cv_;

    bool processCrossShardTransaction(const std::string& txn_id,
                                    const std::string& sender,
                                    const std::string& receiver,
                                    int amount,
                                    const std::vector<std::string>& sender_cluster,
                                    const std::vector<std::string>& receiver_cluster,
                                    const std::set<std::string>& contact_servers);

    void broadcastDecision(const std::vector<std::string>& servers,
                          bool commit_decision,
                          const std::string& sender,
                          const std::string& receiver,
                          int amount);

    std::future<bool> sendPrepareRequest(const std::string& contact_server,
                                        const std::string& sender,
                                        const std::string& receiver,
                                        int amount);

public:
    explicit BatchProcessor(Client* client);
    
    // Main method to process a batch of transactions
    void processBatch(const std::vector<std::string>& transactions,
                     std::set<std::string>& contact_servers);
                     
    // Helper method to parse transaction string
    static std::tuple<std::string, std::string, int> parseTransaction(const std::string& txn);
};
