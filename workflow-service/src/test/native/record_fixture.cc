#include <cstdio>
#include <string>

#include "storage/record.h"

int main() {
  std::string bytes;
  elog::encode_record(&bytes, 7, 3, 1700000000000, "74adb184-2e88-44d6-a993-1954e980c8ba",
                      R"({"description":"caf)" "\xc3\xa9" R"("})", 42, 9);
  elog::encode_record(&bytes, 8, 4, 1700000000001, "", "");
  for (unsigned char byte : bytes) std::printf("%02x", static_cast<unsigned int>(byte));
  std::puts("");
}
