
# 1. Install all headers from include/ into <prefix>/include/
install(
    DIRECTORY "${CMAKE_CURRENT_SOURCE_DIR}/include/"
    DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}"
)

# 2. Export the fastmq::fastmq target
install(
    TARGETS fastmq
    EXPORT fastmqTargets
    INCLUDES DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}"
)

# 3. Generate and install fastmqTargets.cmake
install(
    EXPORT fastmqTargets
    FILE fastmqTargets.cmake
    NAMESPACE fastmq::
    DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/fastmq"
)

# 4. Generate fastmqConfigVersion.cmake (supports find_package(fastmq 1.0 REQUIRED))
write_basic_package_version_file(
    "${CMAKE_CURRENT_BINARY_DIR}/fastmqConfigVersion.cmake"
    VERSION "${PROJECT_VERSION}"
    COMPATIBILITY SameMajorVersion
)

# 5. Configure and install fastmqConfig.cmake
configure_package_config_file(
    "${CMAKE_CURRENT_SOURCE_DIR}/cmake/fastmqConfig.cmake.in"
    "${CMAKE_CURRENT_BINARY_DIR}/fastmqConfig.cmake"
    INSTALL_DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/fastmq"
)

install(
    FILES
        "${CMAKE_CURRENT_BINARY_DIR}/fastmqConfig.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/fastmqConfigVersion.cmake"
    DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/fastmq"
)