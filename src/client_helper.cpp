#include "client_helper.h"
#include <iostream>

CSV::CSV(const std::string& filename, Client* client) 
    : filename_(filename), 
      client_(client) {
}

std::vector<std::string> CSV::SplitCSVLine(const std::string& line) {
    std::istringstream linestream(line);
    std::string cell;
    std::vector<std::string> cells;

    // Split the line by double quotes to get individual cells
    while (std::getline(linestream, cell, '"')) {
        cells.push_back(cell);
    }

    return cells;
}

void CSV::ParseTransaction(const std::string& txn_str, 
                         std::string& from_account,
                         std::string& to_account,
                         int& amount) {
    std::cout << "Original transaction string: " << txn_str << std::endl;
    
    // Remove '(' and ')' from string
    std::string cleaned = txn_str;
    cleaned = std::regex_replace(cleaned, std::regex("[\\(\\)]"), "");
    std::cout << "After removing parentheses: " << cleaned << std::endl;
    
    // Split by commas
    std::vector<std::string> parts;
    std::stringstream ss(cleaned);
    std::string part;
    while (std::getline(ss, part, ',')) {
        // Trim whitespace
        part = std::regex_replace(part, std::regex("^\\s+|\\s+$"), "");
        parts.push_back(part);
    }

    if (parts.size() == 3) {
        from_account = parts[0];
        to_account = parts[1];
        amount = std::stoi(parts[2]);
        std::cout << "Parsed values - From: " << from_account 
                  << ", To: " << to_account 
                  << ", Amount: " << amount << std::endl;
    } else {
        throw std::runtime_error("Invalid transaction format");
    }
}

std::vector<std::string> CSV::ParseServerList(std::string server_list) {
    // Remove brackets and spaces
    server_list = std::regex_replace(server_list, std::regex("[\\[\\]\\s]"), "");
    
    std::vector<std::string> servers;
    std::stringstream ss(server_list);
    std::string server;
    
    while (std::getline(ss, server, ',')) {
        if (!server.empty()) {
            servers.push_back(server);
        }
    }
    
    return servers;
}

void CSV::ParseFirstLine(const std::vector<std::string>& cells, std::set<std::string>& contact_servers) {
    if (cells.size() > 3) {
        // Parse active servers (cells[2] contains "[S1, S2, S3, S4, S5]")
        auto active_servers = ParseServerList(cells[3]);
        
        // Parse contact servers (cells[3] contains "[S1, S4, S8]")
        auto contact_servers_vec = ParseServerList(cells[5]);
        contact_servers.insert(contact_servers_vec.begin(), contact_servers_vec.end());

        std::cout << "\nActive servers:" << std::endl;
        for (const auto& server : active_servers) {
            std::cout << server << " ";
        }
        std::cout << "\nContact servers:" << std::endl;
        for (const auto& server : contact_servers) {
            std::cout << server << " ";
        }
        std::cout << std::endl;

        // Send Connect RPCs to all servers based on active_servers list
        std::cout << "\nSending Connect RPCs to servers..." << std::endl;
        for (const auto& [server_id, _] : SERVER_PORT_MAPPING) {
            bool is_alive = std::find(active_servers.begin(), active_servers.end(), server_id) != active_servers.end();
            std::cout << "Connecting to " << server_id << " with alive status: " << is_alive << std::endl;
            client_->ConnectToServer(server_id, is_alive);
        }
    }
}

void CSV::ProcessTransactionLine(const std::string& txn_str, std::set<std::string>& contact_servers) {
    if (txn_str.empty()) return;
    
    std::string from_account, to_account;
    int amount;
    
    std::cout << "\nProcessing transaction string: " << txn_str << std::endl;
    ParseTransaction(txn_str, from_account, to_account, amount);
    
    std::cout << "Calling ProcessTransaction with:" << std::endl;
    std::cout << "From: " << from_account << std::endl;
    std::cout << "To: " << to_account << std::endl;
    std::cout << "Amount: " << amount << std::endl;
    std::cout << "Contact servers: ";
    for (const auto& server : contact_servers) {
        std::cout << server << " ";
    }
    std::cout << std::endl;
              
    client_->ProcessTransaction(from_account, to_account, amount, contact_servers);
}

bool CSV::ShowInteractiveMenu() {
    while (true) {
        std::cout << "\n=== Interactive Menu ===" << std::endl;
        std::cout << "1. Continue to next batch" << std::endl;
        std::cout << "2. Print current shard mapping" << std::endl;
        std::cout << "3. Print server port mapping" << std::endl;
        std::cout << "4. Print account balance" << std::endl;
        std::cout << "5. Exit" << std::endl;
        std::cout << "Enter your choice: ";

        int choice;
        std::cin >> choice;
        std::cin.ignore(std::numeric_limits<std::streamsize>::max(), '\n');

        switch (choice) {
            case 1:
                std::cout << "Continuing to next batch..." << std::endl;
                return true;
            
            case 2:
                std::cout << "\nCurrent CLIENT_SHARD_MAPPING:" << std::endl;
                for (const auto& [servers, range] : CLIENT_SHARD_MAPPING) {
                    std::cout << "Servers: ";
                    for (const auto& server : servers) {
                        std::cout << server << " ";
                    }
                    std::cout << "Range: [" << range[0] << ", " << range[1] << "]" << std::endl;
                }
                break;
            
            case 3:
                std::cout << "\nCurrent SERVER_PORT_MAPPING:" << std::endl;
                for (const auto& [server, address] : SERVER_PORT_MAPPING) {
                    std::cout << server << " -> " << address << std::endl;
                }
                break;
            
            case 4: {
                std::cout << "Enter account ID: ";
                int account_id;
                std::cin >> account_id;
                std::cin.ignore(std::numeric_limits<std::streamsize>::max(), '\n');
                client_->printBalance(account_id);
                break;
            }
            
            case 5:
                std::cout << "Exiting program..." << std::endl;
                return false;
            
            default:
                std::cout << "Invalid choice. Please try again." << std::endl;
                break;
        }
    }
}

void CSV::ProcessCSV() {
    std::ifstream file(filename_);
    std::string line;
    std::set<std::string> contact_servers;
    int batch_count = 0;
    std::vector<std::string> current_batch;
    
    if (!file.is_open()) {
        std::cerr << "Failed to open file: " << filename_ << std::endl;
        return;
    }

    while (std::getline(file, line)) {
        if (line.empty()) continue;

        std::vector<std::string> cells = SplitCSVLine(line);
        
        // Check if this is a new batch (line with server configurations)
        if (cells.size() > 3) {  
            if (!current_batch.empty()) {
                std::cout << "\nProcessing Batch " << batch_count << "..." << std::endl;
                for (const auto& txn : current_batch) {
                    ProcessTransactionLine(txn, contact_servers);
                }
                
                // Show interactive menu after batch
                if (!ShowInteractiveMenu()) {
                    return;
                }
                
                current_batch.clear();
                contact_servers.clear();
            }
            
            // Start new batch
            batch_count++;
            ParseFirstLine(cells, contact_servers);
            
            // Add first transaction to batch if it exists
            if (cells.size() > 1 && !cells[1].empty()) {
                current_batch.push_back(cells[1]);
            }
        }
        // Add transaction to current batch (lines with just transaction)
        else if (cells.size() > 1 && !cells[1].empty()) {
            current_batch.push_back(cells[1]);
        }
    }
    
    // Process the last batch if exists
    if (!current_batch.empty()) {
        std::cout << "\nProcessing Batch " << batch_count << " (Final)..." << std::endl;
        for (const auto& txn : current_batch) {
            ProcessTransactionLine(txn, contact_servers);
        }
        ShowInteractiveMenu();
    }
}