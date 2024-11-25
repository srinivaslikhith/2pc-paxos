#ifndef CLIENT_HELPER_H
#define CLIENT_HELPER_H

#include <string>
#include <vector>
#include <fstream>
#include <sstream>
#include <regex>
#include <set>
#include "client.h"
#include "batch_processor.h"

class CSV {
public:
    CSV(const std::string& filename, Client* client);
    void ProcessCSV();

private:
    void ParseFirstLine(const std::vector<std::string>& cells, std::set<std::string>& contact_servers);
    void ProcessBatch(const std::vector<std::string>& batch, std::set<std::string>& contact_servers);
    std::vector<std::string> ParseServerList(std::string server_list);
    std::vector<std::string> SplitCSVLine(const std::string& line);
    void ProcessTransactionLine(const std::string& txn_str, std::set<std::string>& contact_servers);
    void ParseTransaction(const std::string& txn_str, 
                         std::string& from_account,
                         std::string& to_account,
                         int& amount);
    bool ShowInteractiveMenu();
    
    std::string filename_;
    Client* client_;
    BatchProcessor processor_;
};

#endif // CLIENT_HELPER_H