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

Server::Server(std::shared_ptr<Database> db, const std::string& server_id, const std::string& cluster_id) 
    : db_(db), server_id_(server_id), cluster_id_(cluster_id) {}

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