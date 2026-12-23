project(kvstore C)

find_library(URING_LIB uring REQUIRED)
set(NTYCO_ROOT "${CMAKE_SOURCE_DIR}/../NtyCo" CACHE PATH "Directory containing libntyco.a and core/nty_coroutine.h")
if(NOT EXISTS "${NTYCO_ROOT}/libntyco.a" OR NOT EXISTS "${NTYCO_ROOT}/core/nty_coroutine.h"
    OR NOT EXISTS "${NTYCO_ROOT}/core/nty_socket.c")
    message(FATAL_ERROR "Build NtyCo first or set -DNTYCO_ROOT=/path/to/NtyCo")
endif()
# Compile the explicit nty_* socket API without the archive's libc hooks.
set(NTYCO_CORE "${CMAKE_CURRENT_BINARY_DIR}/libntyco_core.a")
add_custom_command(OUTPUT "${NTYCO_CORE}"
    COMMAND ${CMAKE_COMMAND} -E copy "${NTYCO_ROOT}/libntyco.a" "${NTYCO_CORE}"
    COMMAND ${CMAKE_AR} d "${NTYCO_CORE}" nty_socket.o
    DEPENDS "${NTYCO_ROOT}/libntyco.a"
    VERBATIM)
add_custom_target(ntyco_core DEPENDS "${NTYCO_CORE}")

set(INCLUDE_DIRS ${CMAKE_CURRENT_SOURCE_DIR}/include)

set(SOURCES src/aof.c
			${CMAKE_SOURCE_DIR}/common/kvlog.c
			${CMAKE_SOURCE_DIR}/third_party/logc/log.c
			src/base.c
			src/dispatcher.c
			# src/distributed.c
			src/kvHash.c
			src/kvRbTree.c
			src/kvSkiplist.c
			src/kvstore.c
			src/memPool.c
			src/protocol.c
			src/RBMap.c
			src/reactor.c
			src/coroutine.c
			src/resp.c
			src/serialize.c
			src/syncTool.c
			src/helperFun.c)

add_executable(kvstore_server ${SOURCES})
add_dependencies(kvstore_server ntyco_core)
target_include_directories(kvstore_server SYSTEM PRIVATE "${NTYCO_ROOT}/core")

# 编译选项按 build type 区分
target_compile_options(kvstore_server PRIVATE
    $<$<CONFIG:Debug>:-g -O0>
    $<$<CONFIG:Release>:-O2>
)

target_include_directories(kvstore_server PRIVATE ${INCLUDE_DIRS} ${CMAKE_CURRENT_SOURCE_DIR}/../sync_rdma
    ${CMAKE_SOURCE_DIR}/common)

target_link_libraries(kvstore_server PRIVATE
    Threads::Threads
    "${NTYCO_CORE}"
    dl
    ${URING_LIB}
)
