#include <string>
#include "database.h"
#include "config.h"
#include <future>
#include <mutex>
#include <algorithm>
#include <grpcpp/grpcpp.h>
#include "2pc.grpc.pb.h"
class Ballot {
    public:
        int sequence_number;
        std::string server_id;
        Ballot() : sequence_number(0), server_id("") {}; // Default constructor
        Ballot(const std::string& pid) : sequence_number(0), server_id(pid) {};
        bool isEmpty() const{
            if (server_id.empty()) {
                return true;
            }
            return false;
        }
};

class ServerClient {
    public:
        ServerClient(std::shared_ptr<grpc::Channel> channel);
        bool Prepare(twopc::IntraPrepareRequest& request, int* quorom_size, int* promise_count);
        bool Accept(twopc::IntraAcceptRequest& request, int* acceptCount);
        void Decide(twopc::IntraDecideRequest& request);
        bool RequestCatchup(twopc::CatchupRequest& request, twopc::CatchupResponse& response);
    private:
        std::unique_ptr<twopc::TwoPCService::Stub> stub_;
};

class Paxos {
    public:
        Paxos(std::string& server_id);
        std::vector<std::string> cluster_servers_;
        std::string server_id_;
        bool InitiatePaxos(std::string& server_id_, Ballot& ballotNum, Ballot& lastCommitedBallotNum, int* quorom_size, int* promise_count, std::shared_ptr<Database>& db_);
        void PropogateAccept(Ballot& b_num, int* acceptCount, std::string sender, std::string receiver, bool is_cross_shard, bool has_sender);
        void PropogateDecide(Ballot& b_num, std::string& txn, std::string& sender, std::string& receiver);
        void Synchronise(Ballot& last_commited_ballot, Ballot& ballotNum, std::shared_ptr<Database>& db_, std::string leader);
};

class CatchUp {
    public:
        std::list<Transaction> largestCatchup;
        void UpdateLargestCatchup(twopc::IntraPrepareResponse& response) {
            std::cout<< "Received txns count of " << response.catchupblocks().transactions_size() << " from " << response.server_id() << std::endl;
            if (response.catchupblocks().transactions_size() > largestCatchup.size()) {
                largestCatchup.clear();
                for (auto& txn : response.catchupblocks().transactions()) {
                    largestCatchup.push_back(Transaction(txn.sender(), txn.receiver(), txn.amount(), txn.txnid()));
                }
            }
        }
        void UpdateLargestCatchup1(twopc::CatchupResponse& response) {
            if (response.catchupblocks().transactions_size() > largestCatchup.size()) {
                largestCatchup.clear();
                for (auto& txn : response.catchupblocks().transactions()) {
                    largestCatchup.push_back(Transaction(txn.sender(), txn.receiver(), txn.amount(), txn.txnid()));
                }
            }
        }
        void UpdateDatastore(std::shared_ptr<Database>& db, Ballot& b_num, Ballot& last_commited_ballot_num) {
            for (auto& txn : largestCatchup) {
                try {
                    db->updateBalances(txn.sender, txn.receiver, txn.amount);
                    db->transactionBlocks.push_back(txn);
                } catch (const std::exception& e) {
                    std::cerr << "Error updating transaction: " << e.what() << std::endl;
                }
            }

            largestCatchup.clear();
            b_num.sequence_number = db->transactionBlocks.size();
            last_commited_ballot_num.sequence_number = db->transactionBlocks.size();
        }
};