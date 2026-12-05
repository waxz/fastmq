cmake_minimum_required(VERSION 3.16)
project(shm_lockfree_demo VERSION 1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# Default to Release optimization if not specified (crucial for CRC32 intrinsics)
if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()

option(ENABLE_NATIVE_ARCH "Optimize for host CPU (-march=native)" ON)

find_package(Threads REQUIRED)
include(CheckCXXCompilerFlag)

# Create an interface target to propagate CPU SIMD/CRC flags cleanly to all targets
add_library(crc_flags INTERFACE)

if(ENABLE_NATIVE_ARCH)
    check_cxx_compiler_flag("-march=native" COMPILER_SUPPORTS_MARCH_NATIVE)
    if(COMPILER_SUPPORTS_MARCH_NATIVE)
        target_compile_options(crc_flags INTERFACE -march=native)
        message(STATUS "CRC32C: Enabled -march=native")
    endif()
else()
    # Portable architecture-specific fallbacks when cross-compiling or distributing binaries
    if(CMAKE_SYSTEM_PROCESSOR MATCHES "x86_64|AMD64")
        check_cxx_compiler_flag("-msse4.2" COMPILER_SUPPORTS_SSE42)
        if(COMPILER_SUPPORTS_SSE42)
            target_compile_options(crc_flags INTERFACE -msse4.2)
            message(STATUS "CRC32C: Enabled -msse4.2")
        endif()
    elseif(CMAKE_SYSTEM_PROCESSOR MATCHES "aarch64|arm64")
        check_cxx_compiler_flag("-march=armv8-a+crc" COMPILER_SUPPORTS_ARM_CRC)
        if(COMPILER_SUPPORTS_ARM_CRC)
            target_compile_options(crc_flags INTERFACE -march=armv8-a+crc)
            message(STATUS "CRC32C: Enabled -march=armv8-a+crc")
        endif()
    endif()
endif()

# Shared memory library
# Replace add_library(shm_ring STATIC shm_ring.cpp) with:
add_library(shm_ring INTERFACE)
target_link_libraries(shm_ring INTERFACE Threads::Threads crc_flags)
if(UNIX AND NOT APPLE)
    target_link_libraries(shm_ring INTERFACE rt)
endif()

# Helper for node executables
function(add_shm_node target_name source_file)
    add_executable(${target_name} ${source_file})
    target_link_libraries(${target_name} PRIVATE shm_ring)
    target_compile_options(${target_name} PRIVATE -Wall -Wextra -Wpedantic)
endfunction()

add_shm_node(crashed_node crashed_node.cpp)
add_shm_node(recovery_read recovery_read.cpp)
add_shm_node(recovery_write recovery_write.cpp)
add_shm_node(fastmq_node fastmq_node.cpp)
add_shm_node(bench_imu bench_imu_inline.cpp)
add_shm_node(bench_lidar bench_lidar_arena.cpp)

add_shm_node(xproc_imu cross_proc_imu.cpp)
add_shm_node(xproc_lidar cross_proc_lidar.cpp)
