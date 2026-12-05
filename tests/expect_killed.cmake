# Runs EXE and passes only if it is killed by a signal (crashed_node SIGKILLs itself mid-write on purpose).
# A normal exit, with any code, fails: the crash this test simulates did not happen.
#   cmake -DEXE=<program> -P expect_killed.cmake
if(NOT EXE)
    message(FATAL_ERROR "expect_killed.cmake: pass -DEXE=<program>")
endif()

execute_process(COMMAND "${EXE}" RESULT_VARIABLE result)

# execute_process gives the exit code as a number, or a message such as "Child killed" / "Killed" for a signal.
if(result MATCHES "^-?[0-9]+$")
    message(FATAL_ERROR "${EXE} exited with code ${result}; expected it to be killed by a signal")
endif()
message(STATUS "${EXE} was killed as expected: ${result}")
