#include "server.h"
#include <iostream>
#include <mongocxx/instance.hpp>
#include <mongocxx/client.hpp>
#include <mongocxx/uri.hpp>
#include <signal.h>

// Global variables for cleanup
std::string g_db_name;
std::string g_collection_name;
std::shared_ptr<mongocxx::pool> g_pool;

void Server::initLockManager() {
    for (const auto& [servers, range] : CLIENT_SHARD_MAPPING) {
        if (std::find(servers.begin(), servers.end(), server_id_) != servers.end()) {
            int low = range[0];
            int high = range[1];
            for(int account = low; account <= high; account++) {
                lock_manager_[account] = false;
            }
            break;
        }
    }
}

bool Server::acquireLocks(const std::vector<int>& account_ids) {
    std::lock_guard<std::mutex> guard(lock_mutex_);
    
    // First check if any account is locked by another transaction
    for (int account_id : account_ids) {
        if (lock_manager_[account_id] != 0) {
            std::cout << "Account " << account_id << " is locked by ballot number " 
                      << lock_manager_[account_id] << std::endl;
            return false;
        }
    }

    // If we get here, we can acquire all locks
    for (int account_id : account_ids) {
        lock_manager_[account_id] = ballotNum.sequence_number;
        std::cout << "Acquired lock for account " << account_id 
                  << " with ballot number " << ballotNum.sequence_number << std::endl;
    }
    return true;
}

void Server::releaseLocks(const std::vector<int>& account_ids) {
    std::lock_guard<std::mutex> guard(lock_mutex_);
    
    for (int account_id : account_ids) {
  
        lock_manager_[account_id] = 0;
        std::cout << "Released lock for account " << account_id 
                    << " held by ballot number " << ballotNum.sequence_number << std::endl;
    }
}

void Server::logToWAL(int account_id, int original_balance, int amount, bool is_sender, 
                     const std::string& sender, const std::string& receiver) {
    WALEntry entry;
    entry.account_id = account_id;
    entry.original_balance = original_balance;
    entry.amount = amount;
    entry.is_sender = is_sender;
    entry.is_prepared = true;
    entry.sequence_number = ballotNum.sequence_number;
    entry.sender = sender;
    entry.receiver = receiver;

    write_ahead_log_.push_back(entry);
}

Server::Server(std::shared_ptr<Database> db, const std::string& server_id, const std::string& cluster_id) 
    : db_(db), server_id_(server_id), cluster_id_(cluster_id), ballotNum(server_id), acceptNum(), lastCommitedBallotNum(server_id), paxos_(server_id_), accepted_server_count_(0) {
        initLockManager();
    }

grpc::Status Server::ProcessTxnIntra(grpc::ServerContext* context, 
                                   const twopc::IntraTxnRequest* request, 
                                   twopc::IntraTxnResponse* response) {
    bool is_cross_shard = request->is_cross_shard();
    bool have_sender = request->have_sender();

    // Use appropriate lock based on transaction type
    std::unique_ptr<std::shared_lock<std::shared_mutex>> cross_lock;
    std::unique_ptr<std::lock_guard<std::mutex>> intra_lock;

    if (is_cross_shard) {
        cross_lock = std::make_unique<std::shared_lock<std::shared_mutex>>(cross_shard_mutex_);
    } else {
        intra_lock = std::make_unique<std::lock_guard<std::mutex>>(intra_shard_mutex_);
    }

    int promise_count = 0;
    int quorom_size = 0;
    
    // Construct transaction string based on type
    std::string txn = "";
    if (!is_cross_shard) {
        txn = request->sender() + "," + request->receiver() + "," + std::to_string(request->amount());
    } else {
        if (have_sender) {
            txn = request->sender() + "," + "," + std::to_string(request->amount());
        } else {
            txn = "," + request->receiver() + "," + std::to_string(request->amount());
        }
    }

    // Run Paxos prepare phase
    bool catch_up = true;
    int paxos_count = 0;
    while(catch_up) {
        if (paxos_count > 2)
            break;
        catch_up = paxos_.InitiatePaxos(server_id_, ballotNum, lastCommitedBallotNum, 
                                       &quorom_size, &promise_count, db_);
        paxos_count++;
    }
    
    std::cout << "promise received from " << promise_count << std::endl;

    int account = 0;
    if (have_sender) {
        account = std::stoi(request->sender());
    } else {
        account = std::stoi(request->receiver());
    }

    if (promise_count >= (quorom_size + 1)/2) {
        std::cout << "received majority ready to send accept.\n";
        
        auto client = db_->pool_->acquire();
        auto collection = (*client)[db_->db_name_][db_->getCollectionName()];
        auto sender_doc = collection.find_one(
            bsoncxx::builder::stream::document{} << "id" << std::stoi(request->sender())
            << bsoncxx::builder::stream::finalize
        );

        // Check balance
        if (!is_cross_shard || (is_cross_shard && have_sender)) {
            if (sender_doc->view()["balance"].get_int32() < request->amount()) {
                std::cout << "Insufficient balance. ABORT!!!\n";
                ballotNum.sequence_number--;
                return grpc::Status(grpc::StatusCode::UNKNOWN, "ABORT!!!");
            }
        }

        // Determine accounts to lock
        std::vector<int> accounts_to_lock;
        if (!is_cross_shard) {
            accounts_to_lock = {std::stoi(request->sender()), std::stoi(request->receiver())};
        } else {
            accounts_to_lock = {have_sender ? std::stoi(request->sender()) 
                                          : std::stoi(request->receiver())};
        }

        // Try to acquire locks
        if (!acquireLocks(accounts_to_lock)) {
            std::cout << "Failed to acquire locks. ABORT!" << std::endl;
            return grpc::Status(grpc::StatusCode::UNKNOWN, "ABORT!!!");
        }

        // Propagate accept
        accepted_server_count_++; // not sending it to itself
        paxos_.PropogateAccept(ballotNum, &accepted_server_count_, request->sender(), 
                              request->receiver(), is_cross_shard, have_sender);
        

        std::cout << "accepted count is " << accepted_server_count_ << std::endl;
        std::string sender = request->sender();
        std::string receiver = request->receiver();
        if (accepted_server_count_ >= quorom_size/2) {
            paxos_.PropogateDecide(ballotNum, txn, sender, receiver);
        } else {
            // Only release locks if we're not going to decide
            releaseLocks(accounts_to_lock);
        }
        accepted_server_count_ = 0;
    } else {
        std::cout << "ABORT!! No Majority\n";
        ballotNum.sequence_number--;
    }

    return grpc::Status::OK;
}
grpc::Status Server::IntraPrepare(grpc::ServerContext* context, const twopc::IntraPrepareRequest* request, twopc::IntraPrepareResponse* response) {
    // handle thereceived prepare
    if (!is_alive_){
        return grpc::Status(grpc::StatusCode::UNAVAILABLE, "Server is disconnected.");
    }
    int proposer_last_commited_seq_number = std::stoi(request->lastcommitedballotnum().sequencenumber());
    if (lastCommitedBallotNum.sequence_number > proposer_last_commited_seq_number ) {
        std::cout<<ballotNum.server_id << " is more updated than proposer " << request->ballotnum().serverid() << " sending catchup" << std::endl;
        std::cout << "received last commited number is " << proposer_last_commited_seq_number << "My last commited number is " << lastCommitedBallotNum.sequence_number <<std::endl;
        std::cout << "size of txns is " << db_->transactionBlocks.size() << std::endl;
        response->set_shouldcatchup(true);
        response->set_server_id(server_id_);
        auto it = std::next(db_->transactionBlocks.begin(), proposer_last_commited_seq_number);
        for (; it != db_->transactionBlocks.end(); ++it) {
            twopc::Transaction* txn = response->mutable_catchupblocks()->add_transactions();
            const Transaction& current_txn = *it;
            
            txn->set_sender(current_txn.sender);
            txn->set_receiver(current_txn.receiver);
            txn->set_amount(current_txn.amount);
            txn->set_txnid(current_txn.txn_id);
            std::cout << "added txn of txn id: " << current_txn.txn_id << "Catchup blocks\n";
        }
        return grpc::Status::OK;
    }
    else if (lastCommitedBallotNum.sequence_number < proposer_last_commited_seq_number) {
        paxos_.Synchronise(lastCommitedBallotNum, ballotNum,  db_, request->ballotnum().serverid());
    }

    // set current ballotnum
    twopc::BallotG* n = response->mutable_ballotnum();
    n->set_sequencenumber(std::to_string(ballotNum.sequence_number));
    n->set_serverid(ballotNum.server_id);

    // set lasat commited ballot num
    twopc::BallotG* ln = response->mutable_lastcommitedballotnum();
    n->set_sequencenumber(std::to_string(lastCommitedBallotNum.sequence_number));
    n->set_serverid(lastCommitedBallotNum.server_id);

    response->set_server_id(server_id_);
    return grpc::Status::OK;

}

grpc::Status Server::IntraAccept(grpc::ServerContext* context, const twopc::IntraAcceptRequest* request, twopc::IntraAcceptResponse* response) {
    //handle accept
    if (!is_alive_){
        return grpc::Status(grpc::StatusCode::UNAVAILABLE, "Server is disconnected.");
    }
    int account_id = 0;
    if (!request->sender().empty() && !request->receiver().empty()){
        auto is_locked = [this](int lock) { return lock != 0 && lock != ballotNum.sequence_number; };

        if (is_locked(lock_manager_[std::stoi(request->sender())]) && 
            is_locked(lock_manager_[std::stoi(request->receiver())])) {
            std::cout << "sender and receiver are locked. Accept ABORT!!!\n";
            return grpc::Status(grpc::StatusCode::UNAVAILABLE, "Accept ABORT!!!");
        }
    }
    else {
        if (!request->sender().empty()) {
            account_id = std::stoi(request->sender());
        }
        else{
            account_id = std::stoi(request->receiver());
        }
        auto is_locked = [this](int lock) { return lock != 0 && lock != ballotNum.sequence_number; };
        if(is_locked(lock_manager_[account_id])) {
            std::cout << "sender cross shard locked. Accept ABORT!!!\n";
            return grpc::Status(grpc::StatusCode::UNAVAILABLE, "Accept ABORT!!!");
        }
    }
    // update my ballot
    ballotNum.sequence_number = std::stoi(request->ballotnum().sequencenumber());
    std::cout<<"ballot updated to < " << std::to_string(ballotNum.sequence_number) << ", " << ballotNum.server_id << ">" << std::endl;
    
    // acquire locks
    if (account_id != 0){
        lock_manager_[account_id] = ballotNum.sequence_number;
    }
    else {
        lock_manager_[std::stoi(request->sender())] = ballotNum.sequence_number;
        lock_manager_[std::stoi(request->receiver())] = ballotNum.sequence_number;
    }
    
    return grpc::Status::OK;
}

grpc::Status Server::IntraDecide(grpc::ServerContext* context,
                                const twopc::IntraDecideRequest* request,
                                twopc::IntraDecideResponse* response) {
    if (!is_alive_) {
        return grpc::Status(grpc::StatusCode::UNAVAILABLE, "Server is disconnected.");
    }

    std::string txn = request->txn();
    std::stringstream ss(txn);
    std::string temp;
    std::vector<std::string> parts;
    while (getline(ss, temp, ',')) {
        parts.push_back(temp);
    }

    try {
        auto client = db_->pool_->acquire();
        auto collection = (*client)[db_->db_name_][db_->getCollectionName()];
        std::cout <<  "Collection namee: " << db_->getCollectionName() << std::endl;
        std::cout<< "Parts " << parts[0] << parts[1] << parts[2] << std::endl;

        // Check if this is cross-shard (one empty part) or intra-shard
        if (parts[0].empty() || parts[1].empty()) {
            // Cross-shard case
            std::cout << "Entered cross shard checkpoint.\n";
            std::string account_id;
            bool is_sender;
            
            if (!parts[0].empty()) {
                account_id = parts[0];
                is_sender = true;
            } else {
                account_id = parts[1];
                is_sender = false;
            }

            // Get original balance before update
            auto filter_doc = make_document(kvp("id", std::stoi(account_id)));
            auto doc = collection.find_one(filter_doc.view());

            if (!doc) {
                std::cout << "doc not found \n";
            }

            

            if (doc) {
                int original_balance = (*doc)["balance"].get_int32();
                std::cout << "found doc with " << account_id << std::endl;
                // Log to WAL with full transaction details
                logToWAL(std::stoi(account_id), 
                        original_balance, 
                        std::stoi(parts[2]), 
                        is_sender,
                        parts[0],
                        parts[1]);
                std::cout << "created a log entry ---" << original_balance << ", " << std::stoi(parts[2]) << ", " << is_sender
                << ", " << parts[0] << "," << parts[1] << std::endl;
            }

            // Update the balance
            if (is_sender) {
                db_->updateBalances(account_id, "", std::stoi(parts[2]));
            } else {
                db_->updateBalances("", account_id, std::stoi(parts[2]));
            }
            
            // Don't release locks for cross-shard - will be done in commit/abort
            
        } else {
            // Intra-shard case - both accounts present
            db_->updateBalances(parts[0], parts[1], std::stoi(parts[2]));
            
            // Release locks only for intra-shard since we're done with changes
            std::vector<int> accounts_to_unlock = {std::stoi(parts[0]), std::stoi(parts[1])};
            releaseLocks(accounts_to_unlock);
        }
        db_->transactionBlocks.push_back(Transaction(parts[0], parts[1], std::stoi(parts[2])));
        lastCommitedBallotNum.sequence_number = ballotNum.sequence_number;
        
        return grpc::Status::OK;

    } catch (const std::exception& e) {
        return grpc::Status(grpc::StatusCode::INTERNAL, e.what());
    }
}
grpc::Status Server::Connect(grpc::ServerContext* context, const twopc::ConnectRequest* request, twopc::ConnectResponse* response) {
    is_alive_ = request->is_alive();
    std::cout << "Received Connect request. Setting server state to: " 
              << (is_alive_ ? "alive" : "inactive") << std::endl;
    
    response->set_success(true);
    return grpc::Status::OK;
}

grpc::Status Server::Catchup(grpc::ServerContext* context, const twopc::CatchupRequest* request, twopc::CatchupResponse* response) {
    if (!is_alive_){
        return grpc::Status(grpc::StatusCode::UNAVAILABLE, "Server is disconnected.");
    }
    int proposer_last_commited_seq_number = std::stoi(request->lastcommitedballotnum().sequencenumber());
    if (lastCommitedBallotNum.sequence_number > proposer_last_commited_seq_number ) {
        auto it = std::next(db_->transactionBlocks.begin(), proposer_last_commited_seq_number);
        for (; it != db_->transactionBlocks.end(); ++it) {
            twopc::Transaction* txn = response->mutable_catchupblocks()->add_transactions();
            const Transaction& current_txn = *it;
            
            txn->set_sender(current_txn.sender);
            txn->set_receiver(current_txn.receiver);
            txn->set_amount(current_txn.amount);
            txn->set_txnid(current_txn.txn_id);
            std::cout << "added txn of txn id: " << current_txn.txn_id << "Catchup blocks\n";
        }
    }
    return grpc::Status::OK;
}

grpc::Status Server::PrepareTxn(grpc::ServerContext* context,
                               const twopc::CrossShardPrepareRequest* request,
                               twopc::CrossShardPrepareResponse* response) {
    if (!is_alive_) {
        return grpc::Status(grpc::StatusCode::UNAVAILABLE, "Server is disconnected.");
    }

    int sender = std::stoi(request->sender());
    int receiver = std::stoi(request->receiver());

    // Check which account belongs to this shard
    auto client = db_->pool_->acquire();
    auto collection = (*client)[db_->db_name_][db_->getCollectionName()];
    
    bool have_sender = false;
    int account_id;
    
    auto sender_doc = collection.find_one(
        bsoncxx::builder::basic::make_document(
            bsoncxx::builder::basic::kvp("id", sender)));
            
    if (sender_doc) {
        have_sender = true;
        account_id = sender;
    } else {
        account_id = receiver;
        auto receiver_doc = collection.find_one(
            bsoncxx::builder::basic::make_document(
                bsoncxx::builder::basic::kvp("id", receiver)));
        if (receiver_doc) {
            have_sender = false;
        }
    }

    // Use existing ProcessTxnIntra
    grpc::ServerContext intra_ctx;
    twopc::IntraTxnRequest intra_req;
    twopc::IntraTxnResponse intra_resp;

    intra_req.set_sender(request->sender());
    intra_req.set_receiver(request->receiver());
    intra_req.set_amount(request->amount());
    intra_req.set_is_cross_shard(true);
    intra_req.set_have_sender(have_sender);

    auto status = ProcessTxnIntra(&intra_ctx, &intra_req, &intra_resp);
    
    if (!status.ok()) {
        response->set_prepared(false);
        response->set_error_message(status.error_message());
        return grpc::Status::OK;
    }

    response->set_prepared(true);
    return grpc::Status::OK;
}

grpc::Status Server::CommitTxn(grpc::ServerContext* context, const twopc::CrossShardCommitRequest* request, twopc::CrossShardCommitResponse* response) {
    if (!is_alive_) {
        return grpc::Status(grpc::StatusCode::UNAVAILABLE, "Server is disconnected.");
    }

    bool is_commit = request->is_commit();
    std::string sender = request->sender();
    std::string receiver = request->receiver();
    int amount = request->amount();
    // Determine if we're handling sender or receiver
    auto client = db_->pool_->acquire();
    auto collection = (*client)[db_->db_name_][db_->getCollectionName()];
    
    bool have_sender = false;
    int account_id;
    
    auto sender_doc = collection.find_one(
        bsoncxx::builder::basic::make_document(
            bsoncxx::builder::basic::kvp("id", std::stoi(sender))));
    
    std::string search_sender = "", search_receiver = "";

    if (sender_doc) {
        have_sender = true;
        account_id = std::stoi(sender);
        search_sender = std::to_string(account_id);
    } else {
        account_id = std::stoi(receiver);
        search_receiver = std::to_string(account_id);
    }
    

    try {
        if (!is_commit) {
            // First find the WAL entry before removing it
            auto it = std::find_if(write_ahead_log_.begin(), write_ahead_log_.end(),
                [&](const WALEntry& entry) {
                    return entry.sender == search_sender &&
                        entry.receiver == search_receiver &&
                        entry.amount == amount;
                });
                
            if (it != write_ahead_log_.end()) {
                // Restore original balance
                std::cout << "found the WAL log.\n";
                auto client = db_->pool_->acquire();
                auto collection = (*client)[db_->db_name_][db_->getCollectionName()];

                bsoncxx::builder::basic::document update_doc;
                update_doc.append(
                    bsoncxx::builder::basic::kvp("$set", 
                        bsoncxx::builder::basic::make_document(
                            bsoncxx::builder::basic::kvp("balance", it->original_balance)
                        )
                    )
                );

                collection.update_one(
                    bsoncxx::builder::basic::make_document(
                        bsoncxx::builder::basic::kvp("id", it->account_id)
                    ),
                    update_doc.view()
                );

                std::cout << "Rolled back account " << it->account_id 
                        << " to original balance " << it->original_balance << std::endl;
            }
        }

        // Release lock and erase logs no matter what the outcome
        std::vector<int> accounts_to_unlock = {account_id};
        releaseLocks(accounts_to_unlock);

        auto it = std::remove_if(write_ahead_log_.begin(), write_ahead_log_.end(),
            [&](const WALEntry& entry) {
                return entry.sender == sender &&
                    entry.receiver == receiver &&
                    entry.amount == amount;
            });
        
        if (it != write_ahead_log_.end()) {
            write_ahead_log_.erase(it, write_ahead_log_.end());
        }


        response->set_success(true);
        response->set_message(is_commit ? "Commit successful" : "Abort and rollback successful");
        return grpc::Status::OK;

    } catch (const std::exception& e) {
        std::cerr << "Error during " << (is_commit ? "commit" : "abort") 
                << ": " << e.what() << std::endl;
        response->set_success(false);
        response->set_message(std::string("Error: ") + e.what());
        return grpc::Status::OK;
    }


}

grpc::Status Server::PrintDatastore(grpc::ServerContext* context, 
                                  const twopc::PrintDbRequest* request, 
                                  twopc::PrintDbResponse* response) {
    std::stringstream ss;
    
    // Get committed transactions
    ss << "Committed Transactions:" << std::endl;
    ss << db_->getTransactionHistory();
    response->set_data(ss.str());
    return grpc::Status::OK;
}

void RunServer(const std::string& server_address, std::shared_ptr<Database> db, 
              const std::string& server_id, const std::string& cluster_id) {
    Server service(db, server_id, cluster_id);
    grpc::ServerBuilder builder;
    builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
    builder.RegisterService(&service);
    std::unique_ptr<grpc::Server> server(builder.BuildAndStart());
    std::cout << "Server " << service.getServerId() << " in Cluster " 
              << service.getClusterId() << " listening on " << server_address << std::endl;
    server->Wait();
}

void dropCollection() {
    try {
        auto client = g_pool->acquire();
        auto db = (*client)[g_db_name];
        db[g_collection_name].drop();
        std::cout << "Dropped collection: " << g_collection_name << std::endl;
        db["client_shard_mapping"].drop();
        std::cout << "Dropped collection: client_shard_mapping" << std::endl;
        
        db["server_port_mapping"].drop();
        std::cout << "Dropped collection: server_port_mapping" << std::endl;
    } catch (const std::exception& e) {
        std::cerr << "Error dropping collection: " << e.what() << std::endl;
    }
}

void cleanup(int signum) {
    std::cout << "\nCleaning up server resources..." << std::endl;
    dropCollection();
    exit(signum);
}

void exitCleanup() {
    std::cout << "\nPerforming exit cleanup..." << std::endl;
    dropCollection();
}

int main(int argc, char** argv) {
    if (argc != 8) {  // Updated to include the 'init_mappings' flag
        std::cerr << "Usage: " << argv[0]
                  << " <mongodb_uri> <server_address> <server_id> <cluster_id> <num_clusters> <servers_per_cluster> <init_mappings>" << std::endl;
        return 1;
    }

    try {
        std::string mongodb_uri = argv[1];
        std::string server_address = argv[2];
        std::string server_id = argv[3];    // Direct server_id (e.g., "S9")
        std::string cluster_id = argv[4];
        int num_clusters = std::stoi(argv[5]);
        int servers_per_cluster = std::stoi(argv[6]);
        bool init_mappings = (std::string(argv[7]) == "true");

        // Initialize MongoDB
        mongocxx::instance inst{};
        g_pool = std::make_shared<mongocxx::pool>(mongocxx::uri{mongodb_uri});

        // Set global variables for cleanup
        g_db_name = "distributed_db";
        g_collection_name = server_id + cluster_id;  // Will be like "S9C3"

        // Register all possible cleanup handlers
        std::atexit(exitCleanup);
        signal(SIGINT, cleanup);
        signal(SIGTERM, cleanup);
        signal(SIGHUP, cleanup);
        signal(SIGQUIT, cleanup);
        signal(SIGABRT, cleanup);

        // Extract number from server_id for Database constructor
        int server_num = std::stoi(server_id.substr(1));
        int cluster_num = std::stoi(cluster_id.substr(1));
        
        // Pass the init_mappings flag to the Database constructor
        auto db = std::make_shared<Database>(g_pool, g_db_name, cluster_num, server_num, num_clusters, servers_per_cluster, init_mappings);

            db->initializeClusterData();

        // Start the gRPC server
        RunServer(server_address, db, server_id, cluster_id);

    } catch (const std::exception& e) {
        std::cerr << "Error: " << e.what() << std::endl;
        return 1;
    }

    return 0;
}