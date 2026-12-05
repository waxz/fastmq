# tests/run_xproc_test.cmake
# Launches --pub and --sub concurrently as independent OS processes for CTest

if(NOT DEFINED PUB_EXE OR NOT DEFINED SUB_EXE)
    message(FATAL_ERROR "PUB_EXE and SUB_EXE must be defined")
endif()

# Run publisher and subscriber concurrently via CMake's execute_process
# Note: Use bash/sh backgrounding on POSIX to run both processes simultaneously
if(UNIX)
    execute_process(
        COMMAND /bin/sh -c "\"${PUB_EXE}\" --pub & PUB_PID=$!; \"${SUB_EXE}\" --sub ${SUB_ARGS}; SUB_STATUS=$?; wait $PUB_PID; PUB_STATUS=$?; [ $SUB_STATUS -eq 0 ] && [ $PUB_STATUS -eq 0 ]"
        RESULT_VARIABLE TEST_RESULT
    )
else()
    message(FATAL_ERROR "POSIX environment required for POSIX shared memory tests")
endif()

if(NOT TEST_RESULT EQUAL 0)
    message(FATAL_ERROR "Cross-process test failed with exit code: ${TEST_RESULT}")
endif()
