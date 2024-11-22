#include "client.h"
#include "client_helper.h"
#include <iostream>
#include <chrono>
#include <thread>

int main(int argc, char** argv) {
    if (argc != 2) {
        std::cerr << "Usage: " << argv[0] << " <csv_file>" << std::endl;
        return 1;
    }

    std::string client_address = "0.0.0.0:5050";
    
    try {
        // Create and initialize client
        std::cout << "Creating client instance..." << std::endl;
        Client client(client_address);
        
        std::cout << "Starting client server..." << std::endl;
        client.StartServer(client_address);
        
        // Give the server a moment to start
        std::this_thread::sleep_for(std::chrono::seconds(1));
        
        std::cout << "Initializing stubs..." << std::endl;
        client.InitializeStubs();
        
        // Create CSV processor with the initialized client
        std::string csv_filename = argv[1];
        CSV csv_processor(csv_filename, &client);
        
        std::cout << "\nProcessing CSV file: " << csv_filename << std::endl;
        csv_processor.ProcessCSV();
        
        // Keep the program running
        std::cout << "\nAll transactions processed. Press enter to exit..." << std::endl;
        std::cin.get();
        
    } catch (const std::exception& e) {
        std::cerr << "Error: " << e.what() << std::endl;
        return 1;
    }
    
    return 0;
}