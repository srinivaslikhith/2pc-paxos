#include <iostream>
#include <string>
#include <sstream>
#include <vector>
#include <cstdlib>
#include <filesystem>
#include "config.h"

int main(int argc, char** argv) {
    if (argc != 3) {
        std::cerr << "Usage: " << argv[0] << " <num_clusters> <servers_per_cluster>" << std::endl;
        return 1;
    }

    int num_clusters = std::stoi(argv[1]);
    int servers_per_cluster = std::stoi(argv[2]);
    int start_port = 8000;
    int global_server_count = 1;  // For continuous S1, S2, ... numbering

    const std::string MONGODB_URI = "mongodb://localhost:27017";
    std::filesystem::path current_path = std::filesystem::current_path();
    std::string server_executable = (current_path / "server").string();

    for (int cluster = 1; cluster <= num_clusters; ++cluster) {
        for (int server = 1; server <= servers_per_cluster; ++server) {
            int port = start_port + (cluster-1) * servers_per_cluster + (server-1);
            std::string server_address = "0.0.0.0:" + std::to_string(port);
            
            std::string server_id = "S" + std::to_string(global_server_count);
            std::string cluster_id = "C" + std::to_string(cluster);

            std::cout << "Launching " << server_id << " in " << cluster_id 
                     << " at " << server_address << std::endl;

            std::stringstream ss;
            ss << "osascript -e 'tell app \"Terminal\" to do script \"cd " 
            << current_path.string() << " && "
            << server_executable << " " 
            << MONGODB_URI << " " 
            << server_address << " "
            << server_id << " "  // Pass full server ID
            << cluster_id << " "
            << num_clusters << " "
            << servers_per_cluster << "\"'";  // Pass full cluster ID

            std::string command = ss.str();
            int result = system(command.c_str());
            if (result != 0) {
                std::cerr << "Failed to launch " << server_id 
                         << " in " << cluster_id 
                         << " on " << server_address << std::endl;
            }
            
            global_server_count++;
        }
    }
}