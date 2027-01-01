cmake_minimum_required(VERSION 3.20)

if (NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE Release CACHE STRING "Choose the build type." FORCE)
endif()

option(SSS_COMMUNICATION_BUILD_NATIVE "Build the native C++ library" ON)
option(SSS_COMMUNICATION_BUILD_TYPESCRIPT "Build the TypeScript client with embedded WebAssembly" ON)
option(SSS_COMMUNICATION_BUILD_TESTS "Build test suites" ON)

if (NOT SSS_COMMUNICATION_BUILD_NATIVE AND NOT SSS_COMMUNICATION_BUILD_TYPESCRIPT)
    message(FATAL_ERROR "sss-communication: Enable at least one of SSS_COMMUNICATION_BUILD_NATIVE=ON or SSS_COMMUNICATION_BUILD_TYPESCRIPT=ON")
endif()

if (SSS_COMMUNICATION_BUILD_TYPESCRIPT)
    include(cmake/wasm_toolchain.cmake)
endif()

project(sss-communication
        LANGUAGES C CXX
        VERSION 0.8.0
        DESCRIPTION "A peer-to-peer mesh networking library for distributed applications using WebTransport")

include(GNUInstallDirs)
include(cmake/core.cmake)

if (SSS_COMMUNICATION_BUILD_NATIVE)
    include(cmake/native.cmake)
endif()

if (SSS_COMMUNICATION_BUILD_TYPESCRIPT)
    include(cmake/typescript.cmake)
endif()

if (SSS_COMMUNICATION_BUILD_TESTS)
    enable_testing()
    add_subdirectory(tests)
endif()
