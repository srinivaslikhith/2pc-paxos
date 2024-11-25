#ifndef CLIENT_H
#define CLIENT_H

#include <grpcpp/grpcpp.h>
#include "2pc.grpc.pb.h"
#include "config.h"
#include <string>
#include <thread>
#include <memory>
#include <map>
#include <set>
#include <future>
#include <mongocxx/instance.hpp>
#include <mongocxx/client.hpp>
#include <mongocxx/uri.hpp>
#include <mongocxx/pool.hpp>
#include <bsoncxx/builder/basic/document.hpp>
#include <bsoncxx/json.hpp>



class Client : public twopc::TwoPCService::Service {
public:
    Client(const std::string& address);
    
    void StartServer(const std::string& address);
    void InitializeStubs();
    std::shared_ptr<twopc::TwoPCService::Stub> GetStub(const std::string& server_id);
    void ProcessTransaction(const std::string& from_account, 
                          const std::string& to_account, 
                          int amount, std::set<std::string>& contact_servers);
    std::tuple<bool, std::vector<std::string>, std::vector<std::string>> isIntraShard(int& sender, int& receiver);
    std::string findContactServer(const std::vector<std::string>& cluster_servers,
                                const std::set<std::string>& contact_servers);
    void ConnectToServer(const std::string& server_id, bool is_alive);
    void printBalance(int account_id);
    void printAllDatastores();

private:
    std::string address_;
    std::map<std::string, std::shared_ptr<twopc::TwoPCService::Stub>> stubs_;
    std::thread server_thread_;
    std::shared_ptr<mongocxx::pool> pool_;
};

#endif // CLIENT_H