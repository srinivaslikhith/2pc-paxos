#pragma once
#include <mongocxx/instance.hpp>
#include <mongocxx/client.hpp>
#include <mongocxx/uri.hpp>
#include <grpcpp/grpcpp.h>
#include "2pc.grpc.pb.h"
#include "database.h"
#include <memory>

class Server final : public twopc::TwoPCService::Service {
public:
    Server(std::shared_ptr<Database> db, const std::string& server_id, const std::string& cluster_id);

    std::string getServerId() const { return server_id_; }
    std::string getClusterId() const { return cluster_id_; }

private:
    std::shared_ptr<Database> db_;
    std::string server_id_;
    std::string cluster_id_;
};
void RunServer(const std::string& server_address, std::shared_ptr<Database> db);