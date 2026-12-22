cmake_minimum_required(VERSION 3.16)
project(kvstore_rdma C)

add_executable(kvstore_rdma main.c rdma.c)
target_compile_features(kvstore_rdma PRIVATE c_std_11)
target_compile_options(kvstore_rdma PRIVATE -Wall -Wextra)
target_link_libraries(kvstore_rdma PRIVATE rdmacm ibverbs)
