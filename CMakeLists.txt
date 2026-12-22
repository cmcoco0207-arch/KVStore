cmake_minimum_required(VERSION 3.16)

project(kvstore_space C CXX)

# 设置标准
set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED True)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# 所有可执行文件按 build type 输出到 bin/<debug|release>
set(CMAKE_RUNTIME_OUTPUT_DIRECTORY_DEBUG   ${CMAKE_SOURCE_DIR}/bin/debug)
set(CMAKE_RUNTIME_OUTPUT_DIRECTORY_RELEASE ${CMAKE_SOURCE_DIR}/bin/release)

add_compile_options(-Wall -Wextra)

# Clang 下 Exit_Space(defer.h) 用 block 实现，需要 -fblocks
if(CMAKE_C_COMPILER_ID MATCHES "Clang")
    add_compile_options(-fblocks)
endif()

find_package(Threads REQUIRED)


# 引入子项目目录
add_subdirectory(sync_rdma)
add_subdirectory(server_app)
add_subdirectory(sync_app)
add_subdirectory(test_tool)
