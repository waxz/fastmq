cmake_minimum_required(VERSION 3.16)
project(fastmq VERSION 1.0.0 LANGUAGES CXX)

option(FASTMQ_ENABLE_NATIVE_ARCH "Optimize CRC32C for host CPU (-march=native)" ON)
option(FASTMQ_ENABLE_HW_CRC "Without native arch: propagate -msse4.2 (x86_64) / -march=armv8-a+crc (arm64) for hardware CRC32C; OFF tests the software CRC32C" ON)
option(FASTMQ_BUILD_TESTS "Build fastmq test and benchmark executables" ON)

find_package(Threads REQUIRED)
include(CheckCXXCompilerFlag)
include(GNUInstallDirs)
include(CMakePackageConfigHelpers)


option(FASTMQ_ENABLE_ASAN "Enable AddressSanitizer and UndefinedBehaviorSanitizer" OFF)
option(FASTMQ_ENABLE_TSAN "Enable ThreadSanitizer" OFF)

if(FASTMQ_ENABLE_ASAN AND FASTMQ_ENABLE_TSAN)
    message(FATAL_ERROR "FASTMQ_ENABLE_ASAN and FASTMQ_ENABLE_TSAN cannot be enabled simultaneously.")
endif()

# Helper function to apply sanitizers to test targets
function(apply_fastmq_sanitizers target_name)
    if(FASTMQ_ENABLE_ASAN)
        target_compile_options(${target_name} PRIVATE -fsanitize=address,undefined -fno-omit-frame-pointer -g)
        target_link_options(${target_name} PRIVATE -fsanitize=address,undefined)
    elseif(FASTMQ_ENABLE_TSAN)
        target_compile_options(${target_name} PRIVATE -fsanitize=thread -fno-omit-frame-pointer -g)
        target_link_options(${target_name} PRIVATE -fsanitize=thread)
    endif()
endfunction()



# ==============================================================================
# 1. Define Header-Only Library Target & Alias (fastmq::fastmq)
# ==============================================================================
add_library(fastmq INTERFACE)
add_library(fastmq::fastmq ALIAS fastmq)

# Require at least C++17 for consumers
target_compile_features(fastmq INTERFACE cxx_std_17)

# Propagate include paths cleanly for both local builds and installed packages
target_include_directories(fastmq INTERFACE
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include/fastmq>
    $<INSTALL_INTERFACE:include>
)

# ==============================================================================
# 2. Propagate POSIX Threads & librt Dependencies
# ==============================================================================
target_link_libraries(fastmq INTERFACE Threads::Threads)

if(UNIX AND NOT APPLE)
    target_link_libraries(fastmq INTERFACE rt)
endif()

# ==============================================================================
# 3. Propagate Hardware CRC32C SIMD Compiler Flags
# ==============================================================================
if(FASTMQ_ENABLE_NATIVE_ARCH)
    check_cxx_compiler_flag("-march=native" FASTMQ_HAS_MARCH_NATIVE)
    if(FASTMQ_HAS_MARCH_NATIVE)
        target_compile_options(fastmq INTERFACE -march=native)
        message(STATUS "[fastmq] Propagating -march=native for hardware CRC32C")
    endif()
elseif(NOT FASTMQ_ENABLE_HW_CRC)
    message(STATUS "[fastmq] No CRC32C instruction flags: software CRC32C unless the compiler flags enable them")
else()
    if(CMAKE_SYSTEM_PROCESSOR MATCHES "x86_64|AMD64")
        check_cxx_compiler_flag("-msse4.2" FASTMQ_HAS_SSE42)
        if(FASTMQ_HAS_SSE42)
            target_compile_options(fastmq INTERFACE -msse4.2)
            message(STATUS "[fastmq] Propagating -msse4.2 for hardware CRC32C")
        endif()
    elseif(CMAKE_SYSTEM_PROCESSOR MATCHES "aarch64|arm64")
        check_cxx_compiler_flag("-march=armv8-a+crc" FASTMQ_HAS_ARM_CRC)
        if(FASTMQ_HAS_ARM_CRC)
            target_compile_options(fastmq INTERFACE -march=armv8-a+crc)
            message(STATUS "[fastmq] Propagating -march=armv8-a+crc for hardware CRC32C")
        endif()
    endif()
endif()
# ==============================================================================
# 4. CTest Integration & Test Targets
# ==============================================================================
if(FASTMQ_BUILD_TESTS AND EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests")
    enable_testing()

    function(add_fastmq_executable target_name source_file)
        add_executable(${target_name} ${source_file})
        target_link_libraries(${target_name} PRIVATE fastmq::fastmq)
        target_compile_options(${target_name} PRIVATE -Wall -Wextra -Wpedantic)
        apply_fastmq_sanitizers(${target_name})
    endfunction()

    # Build test & benchmark binaries
    add_fastmq_executable(crashed_node   tests/crashed_node.cpp)
    add_fastmq_executable(recovery_read  tests/recovery_read.cpp)
    add_fastmq_executable(recovery_write tests/recovery_write.cpp)
    add_fastmq_executable(xproc_imu      tests/cross_proc_imu.cpp)
    add_fastmq_executable(xproc_lidar    tests/cross_proc_lidar.cpp)
    add_fastmq_executable(crc32c_check   tests/crc32c_check.cpp)
    add_fastmq_executable(broadcast_check tests/broadcast_check.cpp)

    # CRC32C: the hardware path equals the software reference (and the reference is Castagnoli's CRC32C)
    add_test(NAME Checksum.CRC32C COMMAND crc32c_check)
    set_tests_properties(Checksum.CRC32C PROPERTIES TIMEOUT 5)

    # Broadcast mode (many subscribers): forked readers under a publisher that laps them, then a lossless paced round
    add_test(NAME Broadcast.ManySubscribers COMMAND broadcast_check)
    set_tests_properties(Broadcast.ManySubscribers PROPERTIES TIMEOUT 120)

    # --------------------------------------------------------------------------
    # Test Suite A: Crash Recovery Lifecycle (Sequential Steps)
    # --------------------------------------------------------------------------
    # Step 1: Run crashed_node, which SIGKILLs itself mid-write. CTest reports a signal death as a failure even with
    # WILL_FAIL, so a script runs it and passes only if it was killed (a normal exit, any code, fails).
    add_test(NAME CrashRecovery.1_SimulateCrash
        COMMAND ${CMAKE_COMMAND} -DEXE=$<TARGET_FILE:crashed_node>
                -P ${CMAKE_CURRENT_SOURCE_DIR}/tests/expect_killed.cmake)
    set_tests_properties(CrashRecovery.1_SimulateCrash PROPERTIES
        TIMEOUT 5
        RESOURCE_LOCK shm_recovery_lock
    )

    # Step 2: Inspect torn slot without deadlocking
    add_test(NAME CrashRecovery.2_DetectCorruption COMMAND recovery_read)
    set_tests_properties(CrashRecovery.2_DetectCorruption PROPERTIES
        DEPENDS CrashRecovery.1_SimulateCrash
        TIMEOUT 5
        RESOURCE_LOCK shm_recovery_lock
    )

    # Step 3: Repair state and resume publishing
    add_test(NAME CrashRecovery.3_RepairAndResume COMMAND recovery_write)
    set_tests_properties(CrashRecovery.3_RepairAndResume PROPERTIES
        DEPENDS CrashRecovery.2_DetectCorruption
        TIMEOUT 5
        RESOURCE_LOCK shm_recovery_lock
    )

    # Step 4: Verify clean read & unlink segment
    add_test(NAME CrashRecovery.4_VerifyAndCleanup COMMAND recovery_write --cleanup)
    set_tests_properties(CrashRecovery.4_VerifyAndCleanup PROPERTIES
        DEPENDS CrashRecovery.3_RepairAndResume
        TIMEOUT 5
        RESOURCE_LOCK shm_recovery_lock
    )

    # --------------------------------------------------------------------------
    # Test Suite B: Cross-Process Publisher + Subscriber Benchmarks
    # --------------------------------------------------------------------------
    add_test(
        NAME CrossProcess.IMU_1000Hz_Hybrid
        COMMAND ${CMAKE_COMMAND}
            -DPUB_EXE=$<TARGET_FILE:xproc_imu>
            -DSUB_EXE=$<TARGET_FILE:xproc_imu>
            -DSUB_ARGS=--hybrid
            -P ${CMAKE_CURRENT_SOURCE_DIR}/tests/run_xproc_test.cmake
    )
    set_tests_properties(CrossProcess.IMU_1000Hz_Hybrid PROPERTIES
        TIMEOUT 15
        RESOURCE_LOCK shm_xproc_imu
    )

    add_test(
        NAME CrossProcess.LiDAR_30Hz_ZeroCopy
        COMMAND ${CMAKE_COMMAND}
            -DPUB_EXE=$<TARGET_FILE:xproc_lidar>
            -DSUB_EXE=$<TARGET_FILE:xproc_lidar>
            -DSUB_ARGS=--hybrid
            -P ${CMAKE_CURRENT_SOURCE_DIR}/tests/run_xproc_test.cmake
    )
    set_tests_properties(CrossProcess.LiDAR_30Hz_ZeroCopy PROPERTIES
        TIMEOUT 15
        RESOURCE_LOCK shm_xproc_lidar
    )
endif()
# ==============================================================================
# 5. Python Binding (pybind11): module fastmq._fastmq
# ==============================================================================
# Built by `pip install .` / `uv pip install .` (scikit-build-core, pyproject.toml), or here with
# -DFASTMQ_BUILD_PYTHON=ON -Dpybind11_DIR=$(python -m pybind11 --cmakedir).
option(FASTMQ_BUILD_PYTHON "Build the pybind11 Python module" OFF)
if(FASTMQ_BUILD_PYTHON)
    find_package(Python REQUIRED COMPONENTS Interpreter Development.Module)
    find_package(pybind11 CONFIG REQUIRED)
    pybind11_add_module(_fastmq python/src/fastmq_py.cpp)
    target_link_libraries(_fastmq PRIVATE fastmq::fastmq)
    target_compile_options(_fastmq PRIVATE -Wall -Wextra)
    if(SKBUILD)
        install(TARGETS _fastmq LIBRARY DESTINATION fastmq)
    else()
        # a build-tree package: PYTHONPATH=<build>/python
        set_target_properties(_fastmq PROPERTIES LIBRARY_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/python/fastmq")
        configure_file(python/fastmq/__init__.py "${CMAKE_BINARY_DIR}/python/fastmq/__init__.py" COPYONLY)
    endif()
endif()

# headers and the CMake package (not into a Python wheel)
if(NOT SKBUILD)
    include(cmake/package.cmake)
endif()
