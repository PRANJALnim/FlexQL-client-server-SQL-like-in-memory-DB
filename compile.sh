#!/bin/bash
set -e
CXX=${CXX:-g++}
FLAGS="-O3 -march=native -std=c++17 -Iinclude -funroll-loops -ffast-math -pthread"

echo "Building server..."
$CXX $FLAGS src/server/server.cpp -o server
echo "  -> server"

echo "Building benchmark..."
$CXX $FLAGS src/client/flexql.cpp benchmark_flexql.cpp -o benchmark
echo "  -> benchmark"

echo "Building repl..."
$CXX $FLAGS src/client/flexql.cpp src/client/repl.cpp -o flexql-client
echo "  -> flexql-client"

echo ""
echo "Done. Usage:"
echo "  ./server                    # start server (Terminal 1)"
echo "  ./benchmark --unit-test     # correctness check"
echo "  ./benchmark 10000000        # 10M row benchmark"
echo "  ./flexql-client             # interactive REPL"
