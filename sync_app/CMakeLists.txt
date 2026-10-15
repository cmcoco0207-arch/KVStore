cmake_minimum_required(VERSION 3.10)
project(kvstore_sync C)

find_package(Threads REQUIRED)
find_library(BPF_LIB bpf REQUIRED)
find_library(ELF_LIB elf REQUIRED)
find_library(Z_LIB z REQUIRED)

set(INCLUDE_DIRS ${CMAKE_CURRENT_SOURCE_DIR}/include)

set(SOURCES src/syncPro.c
            ${CMAKE_SOURCE_DIR}/common/kvlog.c
            ${CMAKE_SOURCE_DIR}/third_party/log.c/log.c
            src/hookCmd.c
            src/sync.c
            src/syncQueue.c
            src/resp.c)

add_executable(kvstore_sync ${SOURCES})

# 编译选项按 build type 区分
target_compile_options(kvstore_sync PRIVATE
    $<$<CONFIG:Debug>:-g -O0>
    $<$<CONFIG:Release>:-O2>
)

target_include_directories(kvstore_sync PRIVATE ${INCLUDE_DIRS}
    ${CMAKE_SOURCE_DIR}/common ${CMAKE_SOURCE_DIR}/third_party/log.c)

target_link_libraries(kvstore_sync PRIVATE Threads::Threads ${BPF_LIB} ${ELF_LIB} ${Z_LIB})

# 编译后自动给二进制文件添加 BPF 权限（需要 sudo 构建，或构建后手动执行）
# $<TARGET_FILE:kvstore_sync> 指向 RUNTIME_OUTPUT_DIRECTORY 决定的最终文件（bin/debug/kvstore_sync）
#add_custom_command(TARGET kvstore_sync POST_BUILD
    #COMMAND ${CMAKE_COMMAND} -E echo "Setting capabilities on kvstore_sync..."
    #COMMAND sh -c "sudo -n setcap cap_bpf,cap_perfmon=ep $<TARGET_FILE:kvstore_sync> 2>/dev/null || echo 'WARN: setcap failed. Run: sudo setcap cap_bpf,cap_perfmon=ep $<TARGET_FILE:kvstore_sync>'"
    #COMMENT "Adding BPF capabilities"
    #VERBATIM
#)
