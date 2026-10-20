cmake_minimum_required(VERSION 3.16)

project(test_tool C)

# 设置标准
set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED True)

add_compile_options(-Wall -Wextra)

# Clang 下 test.c 的 Exit_Space 用 block 实现，需要 -fblocks
if(CMAKE_C_COMPILER_ID MATCHES "Clang")
    add_compile_options(-fblocks)
endif()

set(INCLUDE_DIRS ${CMAKE_CURRENT_SOURCE_DIR}/include)

set(SOURCES src/main.c
			src/resp.c
			src/test_common.c
			src/test_perf.c
			src/test_memory.c
			src/test_store.c
			src/test_sync.c)

add_executable(test_tool ${SOURCES}
    src/test_store.c
    include/test_sync.h)

target_include_directories(test_tool PRIVATE ${INCLUDE_DIRS})

find_package(Threads REQUIRED)
target_link_libraries(test_tool PRIVATE dl Threads::Threads)
