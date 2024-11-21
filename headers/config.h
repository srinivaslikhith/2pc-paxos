#pragma once

#include <string>
#include <map>
#include <vector>

extern std::map<std::string, std::string> SERVER_PORT_MAPPING;
extern std::map<std::vector<std::string>, std::vector<int>> CLIENT_SHARD_MAPPING;
extern int TOTAL_ENTRIES;