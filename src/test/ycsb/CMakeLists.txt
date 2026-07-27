add_definitions(-DROCKSDB_PLATFORM_POSIX -DROCKSDB_LIB_IO_POSIX -DFLATBUFF_INCLUDE=$FLATBUFF_INC)

set(ycsb_srcs
    ycsbc.cc
    db/db_factory.cc
    db/db_helper.cc
    db/compaction_metrics_listener.cc
    db/test_rocks_db.cc
    db/test_splitting.cc
    db/test_indexing.cc
    db/test_precracking.cc
    db/test_converting.cc
    db/test_fb_cracker.cc
    db/test_preconverting.cc
    db/test_preindexing.cc
    db/test_mynoop.cc
    core/core_workload.cc)
add_executable(ycsb_test ${ycsb_srcs})
target_include_directories(ycsb_test PUBLIC ${CMAKE_SOURCE_DIR}/src/test/ycsb)
target_include_directories(ycsb_test PUBLIC ${CMAKE_SOURCE_DIR}/src)
target_include_directories(ycsb_test PUBLIC ${CMAKE_SOURCE_DIR} "${PROTO_GEN_DIR}")
target_include_directories(ycsb_test PUBLIC ${CMAKE_SOURCE_DIR}/src/lsm/include)
target_include_directories(ycsb_test PUBLIC ${CMAKE_SOURCE_DIR}/src/lsm)
target_link_libraries(
    ycsb_test
    rocksdb
    ${Protobuf_LIBRARIES}
    proto_generated
    flatbuffers_generated
    ${FLATBUFFERS_LIBRARY}
)

# split_job: standalone two-phase resource-usage experiment for the
# "split rows into column groups" transformation (jobs/split.cpp). It
# generates synthetic rows the same way the YCSB DB backends do, spills them
# to flat data files, then reads them back and runs them through the real
# Mycelium Distributor transform -- all without touching RocksDB, so an
# external resource monitor (see the slack-meter project) can attribute
# CPU / I/O / RAM cost to the transform step in isolation.
set(split_job_srcs
    jobs/split.cpp
    core/core_workload.cc)
add_executable(split_job ${split_job_srcs})
target_include_directories(split_job PUBLIC ${CMAKE_SOURCE_DIR}/src/test/ycsb)
target_include_directories(split_job PUBLIC ${CMAKE_SOURCE_DIR}/src)
target_include_directories(split_job PUBLIC ${CMAKE_SOURCE_DIR} "${PROTO_GEN_DIR}")
target_include_directories(split_job PUBLIC ${CMAKE_SOURCE_DIR}/src/lsm/include)
target_include_directories(split_job PUBLIC ${CMAKE_SOURCE_DIR}/src/lsm)
target_link_libraries(
    split_job
    mycelium::mycelium
    ${Protobuf_LIBRARIES}
    proto_generated
)

# convert_job: standalone two-phase resource-usage experiment for the
# "convert row format" transformation (jobs/convert.cpp). Generates synthetic
# protobuf rows, then reads them back and re-serializes via the real Mycelium
# Converter transform (protobuf → json or csv) without touching RocksDB, so
# an external resource monitor can attribute CPU / I/O / RAM cost to the
# format-conversion step in isolation.
set(convert_job_srcs
    jobs/convert.cpp
    core/core_workload.cc)
add_executable(convert_job ${convert_job_srcs})
target_include_directories(convert_job PUBLIC ${CMAKE_SOURCE_DIR}/src/test/ycsb)
target_include_directories(convert_job PUBLIC ${CMAKE_SOURCE_DIR}/src)
target_include_directories(convert_job PUBLIC ${CMAKE_SOURCE_DIR} "${PROTO_GEN_DIR}")
target_include_directories(convert_job PUBLIC ${CMAKE_SOURCE_DIR}/src/lsm/include)
target_include_directories(convert_job PUBLIC ${CMAKE_SOURCE_DIR}/src/lsm)
target_link_libraries(
    convert_job
    mycelium::mycelium
    ${Protobuf_LIBRARIES}
    proto_generated
)

# index_job: standalone two-phase resource-usage experiment for the
# "build secondary index entries" transformation (jobs/index.cpp). Generates
# synthetic protobuf rows, then reads them back and runs them through the real
# Mycelium Augmenter transform to produce composite index key-value pairs,
# without touching RocksDB, so an external resource monitor can attribute
# CPU / I/O / RAM cost to the index-construction step in isolation.
set(index_job_srcs
    jobs/index.cpp
    core/core_workload.cc)
add_executable(index_job ${index_job_srcs})
target_include_directories(index_job PUBLIC ${CMAKE_SOURCE_DIR}/src/test/ycsb)
target_include_directories(index_job PUBLIC ${CMAKE_SOURCE_DIR}/src)
target_include_directories(index_job PUBLIC ${CMAKE_SOURCE_DIR} "${PROTO_GEN_DIR}")
target_include_directories(index_job PUBLIC ${CMAKE_SOURCE_DIR}/src/lsm/include)
target_include_directories(index_job PUBLIC ${CMAKE_SOURCE_DIR}/src/lsm)
target_link_libraries(
    index_job
    mycelium::mycelium
    ${Protobuf_LIBRARIES}
    proto_generated
)

# mixed_job: standalone two-phase resource-usage experiment that exercises all
# three Mycelium transformations in one pass (jobs/mixed_job.cpp): Distributor
# (split) + Converter (re-encode each column group) + Augmenter (index entries).
# More representative of the full Mycelium compaction pipeline than the three
# isolation jobs, without touching RocksDB.
set(mixed_job_srcs
    jobs/mixed_job.cpp
    core/core_workload.cc)
add_executable(mixed_job ${mixed_job_srcs})
target_include_directories(mixed_job PUBLIC ${CMAKE_SOURCE_DIR}/src/test/ycsb)
target_include_directories(mixed_job PUBLIC ${CMAKE_SOURCE_DIR}/src)
target_include_directories(mixed_job PUBLIC ${CMAKE_SOURCE_DIR} "${PROTO_GEN_DIR}")
target_include_directories(mixed_job PUBLIC ${CMAKE_SOURCE_DIR}/src/lsm/include)
target_include_directories(mixed_job PUBLIC ${CMAKE_SOURCE_DIR}/src/lsm)
target_link_libraries(
    mixed_job
    mycelium::mycelium
    ${Protobuf_LIBRARIES}
    proto_generated
)
