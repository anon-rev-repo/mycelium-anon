
Mycelium is a research prototype of a work-hiding LSM-tree (WHLSM), built on Facebook's RocksDB. Write-heavy LSM workloads leave two resources on the table: the I/O that compaction has already paid for, and the CPU slack the workload leaves idle. Mycelium exploits both by piggybacking data transformations onto compaction — as records stream through the compaction rewrite loop, user-defined mRoutines (pure, record-level functions) can split, convert, filter, or index them, with outputs routed into derived trees within an LSM-Grove.

Directory src/test contains benchmark files used to generate and test workloads.

#### - Prepare the dependencies  
% sudo apt-get update
% sudo apt-get install -y cmake libgflags-dev protobuf-compiler ninja-build g++ libboost-dev libboost-system-dev libsnappy-dev zlib1g-dev libbz2-dev flatbuffers-compiler flatbuffers-compiler-dev libflatbuffers-dev libzstd-dev liblz4-dev libre2-dev libjsoncpp-dev nlohmann-json3-dev libavro-dev 
rapidjson-dev

#### - Build code  
% mkdir build; cd build
% cmake -S .. -B . -G Ninja / cmake -S .. -B .
% ninja/make

#### - Run YCSB tests example command:  
./src/test/ycsb/ycsb_test -db <dbname> -dbpath <dbpath> -P "../src/test/ycsb/workloads/test_workloada.spec" -bootstrap true -threads 16 -load false -run false -throughput true -throughputtype 2 -runtime 300 -transform true -transform_type 1 -table <tabname>


