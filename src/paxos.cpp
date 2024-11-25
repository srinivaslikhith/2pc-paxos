#include "paxos.h"

CatchUp catchup_instance;


Paxos::Paxos(std::string& server_id) : server_id_(server_id) {
    for (const auto& [servers, range] : CLIENT_SHARD_MAPPING) {
        if (std::find(servers.begin(), servers.end(), server_id) != servers.end()) {
            cluster_servers_ = servers;
            break;
        }
    }
}

ServerClient::ServerClient(std::shared_ptr<grpc::Channel> channel)
        : stub_(twopc::TwoPCService::NewStub(channel)) {}

bool ServerClient::Prepare(twopc::IntraPrepareRequest& request, int* quorom_size, int* promise_count) {
    twopc::IntraPrepareResponse response;
    grpc::ClientContext context;
    grpc::Status status = stub_->IntraPrepare(&context, request, &response);
    
    Ballot accept_num;
    bool got_catchup = false;
    if (status.ok()) {
        if (response.shouldcatchup()) {
            // get the largest catchup block list
            got_catchup = true;
            std::cout << "Server " << response.server_id() << " sent catchup blocks" << std::endl;
            catchup_instance.UpdateLargestCatchup(response);
        }
        else {
            (*promise_count)++;
            if (!response.has_acceptnum()) {
                std::cout << "Received Promise from server " << response.server_id() << "\n";
            }
        }
        
    }
    else {
        std::cerr << "Prepare msg Failed" << std::endl;
    }
    return got_catchup;

}

bool ServerClient::Accept(twopc::IntraAcceptRequest& request, int* acceptCount) {
    twopc::IntraAcceptResponse response;
    grpc::ClientContext context;
    grpc::Status status = stub_->IntraAccept(&context, request, &response);

    if (status.ok()) {
        return true;
    }
    return false;

}

void ServerClient::Decide(twopc::IntraDecideRequest& request){
    twopc::IntraDecideResponse response;
    grpc::ClientContext context;
    stub_->IntraDecide(&context, request, &response);
}

bool ServerClient::RequestCatchup(twopc::CatchupRequest& request, twopc::CatchupResponse& response) {
    grpc::ClientContext context;
    grpc::Status status = stub_->Catchup(&context, request, &response);
    return status.ok();
}

bool Paxos::InitiatePaxos(std::string& server_id_, Ballot& ballotNum, Ballot& lastCommitedBallotNum, int* quorom_size, int* promise_count, std::shared_ptr<Database>& db_){
    std::cout << "Initiating Paxos protocol" << std::endl;
    ballotNum.sequence_number++;

    twopc::IntraPrepareRequest request;

    twopc::BallotG* ballotNum0 = request.mutable_ballotnum();
    ballotNum0->set_sequencenumber(std::to_string(ballotNum.sequence_number));
    ballotNum0->set_serverid(ballotNum.server_id);

    twopc::BallotG* ballotNum1 = request.mutable_lastcommitedballotnum();
    ballotNum1->set_sequencenumber(std::to_string(lastCommitedBallotNum.sequence_number));
    ballotNum1->set_serverid(lastCommitedBallotNum.server_id);

    std::vector<std::future<void>> futures;
    std::mutex mutex;

    bool catchup = false;


    for (auto& pair : SERVER_PORT_MAPPING) 
    {
        if (std::find(cluster_servers_.begin(), cluster_servers_.end(), pair.first) != cluster_servers_.end()) {
            (*quorom_size)++;
            futures.push_back(std::async(std::launch::async, [pair, &request, quorom_size, promise_count, &mutex, &catchup]() {
                ServerClient client(grpc::CreateChannel(pair.second, grpc::InsecureChannelCredentials()));
                bool temp_catchup = client.Prepare(request, quorom_size, promise_count);
                if (temp_catchup) {
                    std::lock_guard<std::mutex> guard(mutex);
                    catchup = true;
                }
            }));
        }
    }

    for (auto& f : futures) {
        f.get();
    }

    if (catchup) {
        std::cout << "got cathup resetting promise and quorom vars\n";
        *promise_count = 0;
        *quorom_size = 0;
    }

    if (catchup_instance.largestCatchup.size() > 0) {
        std::cout << "Catching up.\n";
        catchup_instance.UpdateDatastore(db_, ballotNum, lastCommitedBallotNum);
        std::cout << "ballot and last commited ballot after catchup are " << ballotNum.sequence_number << lastCommitedBallotNum.sequence_number << "\n.";
    }


    return catchup;


}

void Paxos::PropogateAccept(Ballot& b_num, int* acceptCount, std::string sender, std::string receiver, bool is_cross_shard, bool has_sender) {
    std::vector<std::future<void>> futures;
    std::mutex mutex;
    twopc::IntraAcceptRequest request;

    if (is_cross_shard) {
        if (has_sender) {
            request.set_sender(sender);
        }
        else {
            request.set_receiver(receiver);
        }
    }
    else {
        request.set_sender(sender);
        request.set_receiver(receiver);
    }

    twopc::BallotG* ballotNum = request.mutable_ballotnum();
    ballotNum->set_sequencenumber(std::to_string(b_num.sequence_number));
    ballotNum->set_serverid(b_num.server_id);

    for (auto& pair : SERVER_PORT_MAPPING) 
    {
        if (std::find(cluster_servers_.begin(), cluster_servers_.end(), pair.first) != cluster_servers_.end() && pair.first!=b_num.server_id) {
            futures.push_back(std::async(std::launch::async, [&request, pair, acceptCount, &mutex] {
                ServerClient client(grpc::CreateChannel(pair.second, grpc::InsecureChannelCredentials()));
                bool accepted = client.Accept(request, acceptCount);
                {
                    if (accepted) {
                        std::lock_guard<std::mutex> guard(mutex);
                        (*acceptCount)++;
                    }

                }
                
            }));
        }  
    }

    for (auto& f : futures) {
        f.get();
    }

}

void Paxos::PropogateDecide(Ballot& b_num, std::string& txn, std::string& sender, std::string& receiver) {
    std::vector<std::future<void>> futures;
    std::mutex mutex;
    twopc::IntraDecideRequest request;
    
    request.set_txn(txn);
    request.set_sender(sender);
    request.set_receiver(receiver);
    twopc::BallotG* ballotNum = request.mutable_ballotnum();
    ballotNum->set_sequencenumber(std::to_string(b_num.sequence_number));
    ballotNum->set_serverid(b_num.server_id);

    for (auto& pair : SERVER_PORT_MAPPING) 
    {
        if (std::find(cluster_servers_.begin(), cluster_servers_.end(), pair.first) != cluster_servers_.end()) {
            futures.push_back(std::async(std::launch::async, [&request, pair] {
                ServerClient client(grpc::CreateChannel(pair.second, grpc::InsecureChannelCredentials()));
                client.Decide(request);
            }));
        }  
    }

    for (auto& f : futures) {
        f.get();
    }

}

void Paxos::Synchronise(Ballot& last_commited_ballot, Ballot& ballotNum, std::shared_ptr<Database>& db_, std::string leader) {
    twopc::CatchupRequest request;
    twopc::CatchupResponse response;

    twopc::BallotG* ballotNum1 = request.mutable_lastcommitedballotnum();
    ballotNum1->set_sequencenumber(std::to_string(last_commited_ballot.sequence_number));
    ballotNum1->set_serverid(last_commited_ballot.server_id);

    ServerClient client(grpc::CreateChannel(SERVER_PORT_MAPPING[leader], grpc::InsecureChannelCredentials()));
    bool success = client.RequestCatchup(request, response);

    if (success) {
        std::cout << "Server " << leader << " sent catchup blocks.\n";
        catchup_instance.UpdateLargestCatchup1(response);

        if (!catchup_instance.largestCatchup.empty()) {
            std::cout << "Catching up.\n";
            catchup_instance.UpdateDatastore(db_, ballotNum, last_commited_ballot);
            std::cout << "Ballot and last committed ballot after catchup are " 
                      << ballotNum.sequence_number << " " << last_commited_ballot.sequence_number << ".\n";
        }
    }
}