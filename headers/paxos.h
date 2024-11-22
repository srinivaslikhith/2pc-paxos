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
    private:
        std::unique_ptr<twopc::TwoPCService::Stub> stub_;
};

class Paxos {
    public:
        Paxos(std::string& server_id);
        std::vector<std::string> cluster_servers_;
        std::string server_id_;
        void InitiatePaxos(std::string& server_id_, Ballot& ballotNum, Ballot& lastCommitedBallotNum, int* quorom_size, int* promise_count, std::shared_ptr<Database>& db_);
        void PropogateAccept(Ballot& b_num, int* acceptCount, std::string sender, std::string receiver);
        void PropogateDecide(Ballot& b_num, std::string& txn);
};

class CatchUp {
    public:
        std::list<Transaction> largestCatchup;
        void UpdateLargestCatchup(twopc::IntraPrepareResponse& response) {
            if (response.catchupblocks().transactions_size() > largestCatchup.size()) {
                largestCatchup.clear();
                for (auto& txn : response.catchupblocks().transactions()) {
                    largestCatchup.push_back(Transaction(txn.sender(), txn.receiver(), txn.amount(), txn.txnid()));
                }
            }
        }
        void UpdateDatastore(Database& db, Ballot& b_num, Ballot& last_commited_ballot_num) {
            for (auto& txn : largestCatchup) {
                db.transactionBlocks.push_back(txn);
            }
            //clear largest_catchup
            largestCatchup.clear();
            b_num.sequence_number = db.transactionBlocks.size();
            last_commited_ballot_num.sequence_number = db.transactionBlocks.size();
            // db->updateBalances();
        }
};