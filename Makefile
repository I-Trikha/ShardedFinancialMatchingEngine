CXX      ?= clang++
CXXFLAGS ?= -std=c++20 -O3 -Wall -Wextra -Werror -pthread
TESTFLAGS = -std=c++20 -O2 -Wall -Wextra -Werror -pthread

TARGET   = nexuscore
TEST_BIN = build/test_engine

HEADERS  = include/types.hpp \
           include/arena_pool.hpp \
           include/latency_histogram.hpp \
           include/order_book_shard.hpp \
           include/shard_worker.hpp \
           include/exchange.hpp \
           include/market_simulator.hpp \
           include/http_server.hpp

.PHONY: all test bench serve clean

all: $(TARGET)

$(TARGET): nexuscore.cpp $(HEADERS)
	$(CXX) $(CXXFLAGS) nexuscore.cpp -o $(TARGET)

$(TEST_BIN): tests/test_engine.cpp $(HEADERS)
	@mkdir -p build
	$(CXX) $(TESTFLAGS) tests/test_engine.cpp -o $(TEST_BIN)

test: $(TEST_BIN)
	./$(TEST_BIN)

bench: $(TARGET)
	./$(TARGET) --bench

serve: $(TARGET)
	./$(TARGET) --serve 8080

clean:
	rm -rf build $(TARGET)
