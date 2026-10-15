project(kvstore C)

find_library(URING_LIB uring REQUIRED)

set(INCLUDE_DIRS ${CMAKE_CURRENT_SOURCE_DIR}/include)

set(SOURCES src/aof.c
			${CMAKE_SOURCE_DIR}/common/kvlog.c
			${CMAKE_SOURCE_DIR}/third_party/log.c/log.c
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
			src/resp.c
			src/serialize.c
			src/syncTool.c
			src/helperFun.c)

add_executable(kvstore_server ${SOURCES})

# 编译选项按 build type 区分
target_compile_options(kvstore_server PRIVATE
    $<$<CONFIG:Debug>:-g -O0>
    $<$<CONFIG:Release>:-O2>
)

target_include_directories(kvstore_server PRIVATE ${INCLUDE_DIRS}
    ${CMAKE_SOURCE_DIR}/common ${CMAKE_SOURCE_DIR}/third_party/log.c)

target_link_libraries(kvstore_server PRIVATE
    Threads::Threads
    dl
    ${URING_LIB}
)
