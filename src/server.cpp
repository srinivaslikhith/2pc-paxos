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

Server::Server(std::shared_ptr<Database> db, const std::string& server_id, const std::string& cluster_id) 
    : db_(db), server_id_(server_id), cluster_id_(cluster_id), ballotNum(server_id), acceptNum(), lastCommitedBallotNum(server_id), paxos_(server_id_), accepted_server_count_(0) {
        initLockManager();
    }

grpc::Status Server::ProcessTxnIntra(grpc::ServerContext* context, const twopc::IntraTxnRequest* request, twopc::IntraTxnResponse* response) {
    // send prepare by incrementing ballotnumber to everyone in cluster.
    std::lock_guard<std::mutex> lock(txn_mutex_);
    int promise_count = 0;
    int quorom_size = 0;
    std::string txn = request->sender() +  "," + request->receiver() + "," + std::to_string(request->amount());
    bool catch_up = true;
    int paxos_count = 0;
    while(catch_up)
    {
        if (paxos_count > 2) 
            break;
        catch_up = paxos_.InitiatePaxos(server_id_, ballotNum, lastCommitedBallotNum, &quorom_size, &promise_count, db_);
        //std::this_thread::sleep_for(std::chrono::milliseconds(100));
        paxos_count++;
    }
    std::cout << "promise received from " << promise_count << std::endl; 



    if (promise_count >= quorom_size/2 )
    {  
        // send accept msgs to all other servers
        if (lock_manager_[std::stoi(request->sender())] != 0 && lock_manager_[std::stoi(request->receiver())] != 0)
        {
            std::cout << "sender and receiver are locked. ABORT!!!\n";
            // may be retry queue mechanism to be implemented here

            return grpc::Status::OK;
        }
        auto client = db_->pool_->acquire();
        auto collection = (*client)[db_->db_name_][db_->getCollectionName()];
        auto sender_doc = collection.find_one(
            bsoncxx::builder::stream::document{} << "id" << std::stoi(request->sender()) 
            << bsoncxx::builder::stream::finalize
        );

        if (sender_doc->view()["balance"].get_int32() < request->amount()) {
            std::cout << "Insufficient balance. ABORT!!!\n";
            return grpc::Status::OK;
        }

        // acquire locks
        lock_manager_[std::stoi(request->sender())] = ballotNum.sequence_number;
        lock_manager_[std::stoi(request->receiver())] = ballotNum.sequence_number;


        paxos_.PropogateAccept(ballotNum, &accepted_server_count_, request->sender(), request->receiver());

        //check accepted count and move to decide phase
        std::cout<<"accepted count is "<<accepted_server_count_<<std::endl;
        if (accepted_server_count_ >= quorom_size/2) {
            paxos_.PropogateDecide(ballotNum, txn);
        }
        accepted_server_count_ = 0;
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
    // update my ballot
    ballotNum.sequence_number = std::stoi(request->ballotnum().sequencenumber());

    // set current ballotnum
    twopc::BallotG* n = response->mutable_ballotnum();
    n->set_sequencenumber(std::to_string(ballotNum.sequence_number));
    n->set_serverid(ballotNum.server_id);

    // set lasat commited ballot num
    twopc::BallotG* ln = response->mutable_lastcommitedballotnum();
    n->set_sequencenumber(std::to_string(lastCommitedBallotNum.sequence_number));
    n->set_serverid(lastCommitedBallotNum.server_id);

    response->set_server_id(server_id_);
    std::cout<<"ballot updated to < " << std::to_string(ballotNum.sequence_number) << ", " << ballotNum.server_id << ">" << std::endl;
    return grpc::Status::OK;

}

grpc::Status Server::IntraAccept(grpc::ServerContext* context, const twopc::IntraAcceptRequest* request, twopc::IntraAcceptResponse* response) {
    //handle accept
    if (!is_alive_){
        return grpc::Status(grpc::StatusCode::UNAVAILABLE, "Server is disconnected.");
    }
    auto is_locked = [this](int lock) { return lock != 0 && lock != ballotNum.sequence_number; };

    if (is_locked(lock_manager_[std::stoi(request->sender())]) && 
        is_locked(lock_manager_[std::stoi(request->receiver())])) {
        std::cout << "sender and receiver are locked. Accept ABORT!!!\n";
        return grpc::Status(grpc::StatusCode::UNAVAILABLE, "Accept ABORT!!!");
    }
    // acquire locks
    lock_manager_[std::stoi(request->sender())] = true;
    lock_manager_[std::stoi(request->receiver())] = true;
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
        db_->updateBalances(parts[0], parts[1], std::stoi(parts[2]));
        db_->transactionBlocks.push_back(Transaction(parts[0], parts[1], std::stoi(parts[2])));
        lock_manager_[std::stoi(parts[0])] = 0;
        lock_manager_[std::stoi(parts[1])] = 0;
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
    if (argc != 7) {
        std::cerr << "Usage: " << argv[0]
                 << " <mongodb_uri> <server_address> <server_id> <cluster_id>" << std::endl;
        return 1;
    }

    try {
        std::string mongodb_uri = argv[1];
        std::string server_address = argv[2];
        std::string server_id = argv[3];    // Direct server_id (e.g., "S9")
        std::string cluster_id = argv[4];
        int num_clusters = std::stoi(argv[5]);
        int servers_per_cluster = std::stoi(argv[6]);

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
        
        auto db = std::make_shared<Database>(g_pool, g_db_name, cluster_num, server_num, num_clusters, servers_per_cluster);
        
        db->initializeClusterData();
        
        RunServer(server_address, db, server_id, cluster_id);

    } catch (const std::exception& e) {
        std::cerr << "Error: " << e.what() << std::endl;
        return 1;
    }

    return 0;
}