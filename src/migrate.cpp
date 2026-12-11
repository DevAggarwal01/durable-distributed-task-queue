#include <iostream>

#include "ddtq/store.hpp"
int main(int argc, char** argv) {
  try {
    ddtq::Args args(argc, argv);
    ddtq::migrate(ddtq::database_url(), args.get("directory", "migrations"));
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
