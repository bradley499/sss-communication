cmake_minimum_required(VERSION 3.20)

if (NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE Release CACHE STRING "Choose the build type." FORCE)
endif()

set(PROJECT_NAME sss-communication)
project(${PROJECT_NAME}
        LANGUAGES C CXX
        VERSION 0.6.0
        DESCRIPTION "A peer-to-peer mesh networking library for distributed applications using WebTransport")

include(GNUInstallDirs)
include(CMakePackageConfigHelpers)

set(CORE_LIBRARY_NAME ${PROJECT_NAME}-core_library)
set(LIBRARY_NAME ${PROJECT_NAME}_library)

option(SSS_COMMUNICATION_BUILD_NATIVE_RUNTIME "Build the native libwebsockets runtime library" ON)
option(SSS_COMMUNICATION_BUILD_AS_SHARED_LIBRARY "Build as shared library" OFF)
option(SSS_COMMUNICATION_BUILD_AS_STATIC_LIBRARY "Build as static library" OFF)
option(SSS_COMMUNICATION_BUILD_TESTS "Build test suites" ON)

if (SSS_COMMUNICATION_BUILD_NATIVE_RUNTIME AND SSS_COMMUNICATION_BUILD_AS_SHARED_LIBRARY AND SSS_COMMUNICATION_BUILD_AS_STATIC_LIBRARY)
    message(FATAL_ERROR "${PROJECT_NAME}: Enable either SSS_COMMUNICATION_BUILD_AS_SHARED_LIBRARY or SSS_COMMUNICATION_BUILD_AS_STATIC_LIBRARY, not both")
endif()

set(CMAKE_INSTALL_RPATH "")
set(CMAKE_INSTALL_RPATH_USE_LINK_PATH FALSE)
set(CMAKE_SKIP_RPATH FALSE)
set(CMAKE_SKIP_BUILD_RPATH FALSE)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)

if (SSS_COMMUNICATION_BUILD_NATIVE_RUNTIME)
    # BoringSSL Acquisition via FetchContent
    include(FetchContent)

    set(BUILD_TESTING OFF CACHE BOOL "Disable BoringSSL tests" FORCE)
    set(BUILD_DETERMINISTIC OFF CACHE BOOL "Disable BoringSSL deterministic" FORCE)
    set(INSTALL_LIB OFF CACHE BOOL "Disable BoringSSL install" FORCE)

    FetchContent_Declare(
        boringssl
        GIT_REPOSITORY https://boringssl.googlesource.com/boringssl
        GIT_TAG 0.20261208.0
        GIT_SHALLOW TRUE
        GIT_PROGRESS TRUE
        EXCLUDE_FROM_ALL
    )
    FetchContent_MakeAvailable(boringssl)

    # libwebsockets Acquisition via FetchContent
    set(BUILD_SHARED_LIBS OFF CACHE BOOL "Build static libraries" FORCE)
    set(LWS_WITH_STATIC ON CACHE BOOL "Enable static libwebsockets" FORCE)
    set(LWS_WITH_SHARED OFF CACHE BOOL "Disable shared libwebsockets" FORCE)
    set(LWS_WITHOUT_TESTAPPS ON CACHE BOOL "Disable test apps" FORCE)
    set(LWS_WITHOUT_TEST_SERVER ON CACHE BOOL "Disable test server" FORCE)
    set(LWS_WITHOUT_TEST_CLIENT ON CACHE BOOL "Disable test client" FORCE)
    set(LWS_WITH_MINIMAL_EXAMPLES OFF CACHE BOOL "Disable minimal examples" FORCE)
    set(LWS_WITH_LWS_GLIB OFF CACHE BOOL "Disable glib plugin" FORCE)
    set(LWS_WITH_ZIP_FOPS OFF CACHE BOOL "Disable zip fops" FORCE)
    set(LWS_WITH_ZLIB OFF CACHE BOOL "Disable zlib" FORCE)

    set(LWS_WITH_SSL ON CACHE BOOL "Enable SSL support" FORCE)
    set(LWS_WITH_BORINGSSL ON CACHE BOOL "Enable BoringSSL backend" FORCE)
    set(LWS_ROLE_QUIC ON CACHE BOOL "Enable QUIC role" FORCE)
    set(LWS_WITH_HTTP3 ON CACHE BOOL "Enable HTTP/3 support" FORCE)
    set(LWS_WITH_SYS_ASYNC_DNS OFF CACHE BOOL "Disable LWS async DNS" FORCE)

    set(LWS_WITH_EXPORT_LWSTARGETS OFF CACHE BOOL "Disable libwebsockets target export" FORCE)
    set(LWS_WITH_GENCRYPTO ON CACHE BOOL "Enable Generic Crypto" FORCE)
    set(LWS_WITH_JPEG OFF CACHE BOOL "Disable JPEG decoder" FORCE)
    set(LWS_WITH_UPNG OFF CACHE BOOL "Disable PNG decoder" FORCE)
    set(LWS_WITH_DLO OFF CACHE BOOL "Disable Display List Objects" FORCE)
    set(LWS_WITH_LHP OFF CACHE BOOL "Disable HTML5 parser" FORCE)
    set(LWS_WITH_GZINFLATE OFF CACHE BOOL "Disable gzip inflator" FORCE)
    set(LWS_WITH_CBOR OFF CACHE BOOL "Disable CBOR parser" FORCE)
    set(LWS_WITH_JSONRPC OFF CACHE BOOL "Disable JSON RPC" FORCE)
    set(LWS_WITH_CGI OFF CACHE BOOL "Disable CGI" FORCE)
    set(LWS_WITH_RANGES OFF CACHE BOOL "Disable HTTP ranges" FORCE)
    set(LWS_WITH_THREADPOOL OFF CACHE BOOL "Disable threadpool" FORCE)
    set(LWS_WITH_HTTP_STREAM_COMPRESSION OFF CACHE BOOL "Disable HTTP compression" FORCE)
    set(LWS_WITH_HTTP_PROXY OFF CACHE BOOL "Disable HTTP proxy" FORCE)
    set(LWS_CLIENT_HTTP_PROXYING OFF CACHE BOOL "Disable client HTTP proxying" FORCE)
    set(LWS_WITH_ACCESS_LOG OFF CACHE BOOL "Disable access log" FORCE)
    set(LWS_WITH_SYS_METRICS OFF CACHE BOOL "Disable system metrics" FORCE)
    set(LWS_WITH_SYS_FAULT_INJECTION OFF CACHE BOOL "Disable fault injection" FORCE)
    set(LWS_WITH_SYS_SMD OFF CACHE BOOL "Disable system message distribution" FORCE)
    set(LWS_WITH_WOL OFF CACHE BOOL "Disable Wake on LAN" FORCE)
    set(LWS_WITH_SPAWN OFF CACHE BOOL "Disable process spawn API" FORCE)
    set(LWS_WITH_CACHE_NSCOOKIEJAR OFF CACHE BOOL "Disable netscape cookie jar cache" FORCE)

    set(LWS_OPENSSL_INCLUDE_DIRS "${boringssl_SOURCE_DIR}/include" CACHE PATH "Path to BoringSSL includes" FORCE)
    set(OPENSSL_INCLUDE_DIR "${boringssl_SOURCE_DIR}/include" CACHE PATH "Path to BoringSSL includes" FORCE)
    set(LWS_OPENSSL_LIBRARIES "${boringssl_BINARY_DIR}/libssl.a;${boringssl_BINARY_DIR}/libcrypto.a" CACHE STRING "BoringSSL libs" FORCE)
    set(OPENSSL_LIBRARIES "${boringssl_BINARY_DIR}/libssl.a;${boringssl_BINARY_DIR}/libcrypto.a" CACHE STRING "BoringSSL libs" FORCE)

    set(LWS_HAVE_X509_VERIFY_PARAM_set1_host 1 CACHE BOOL "" FORCE)
    set(LWS_HAVE_SSL_CTX_set1_param 1 CACHE BOOL "" FORCE)
    set(LWS_HAVE_SSL_SET_INFO_CALLBACK 1 CACHE BOOL "" FORCE)
    set(LWS_HAVE_RSA_SET0_KEY 1 CACHE BOOL "" FORCE)
    set(LWS_HAVE_X509_get_key_usage 1 CACHE BOOL "" FORCE)
    set(LWS_HAVE_SSL_CTX_get0_certificate 1 CACHE BOOL "" FORCE)
    set(LWS_HAVE_SSL_get0_alpn_selected 1 CACHE BOOL "" FORCE)
    set(LWS_HAVE_SSL_set_alpn_protos 1 CACHE BOOL "" FORCE)
    set(LWS_HAVE_HMAC_CTX_new 1 CACHE BOOL "" FORCE)
    set(LWS_HAVE_SSL_SESSION_set_time 1 CACHE BOOL "" FORCE)
    set(LWS_HAVE_SSL_SESSION_up_ref 1 CACHE BOOL "" FORCE)
    set(LWS_HAVE_SSL_EXTRA_CHAIN_CERTS 1 CACHE BOOL "" FORCE)
    set(LWS_HAVE_EVP_MD_CTX_free 1 CACHE BOOL "" FORCE)
    set(LWS_HAVE_SSL_set_tlsext_host_name 1 CACHE BOOL "" FORCE)
    set(LWS_HAVE_TLS_CLIENT_METHOD 1 CACHE BOOL "" FORCE)
    set(LWS_HAVE_TLSV1_2_CLIENT_METHOD 1 CACHE BOOL "" FORCE)
    set(LWS_HAVE_EVP_aes_128_ecb 1 CACHE BOOL "" FORCE)
    set(LWS_HAVE_EVP_aes_128_ctr 1 CACHE BOOL "" FORCE)
    set(LWS_HAVE_EVP_aes_128_ofb 1 CACHE BOOL "" FORCE)
    set(LWS_HAVE_BN_bn2binpad 1 CACHE BOOL "" FORCE)
    set(LWS_HAVE_ECDSA_SIG_set0 1 CACHE BOOL "" FORCE)
    set(LWS_HAVE_EC_POINT_get_affine_coordinates 1 CACHE BOOL "" FORCE)

    FetchContent_Declare(
        libwebsockets
        GIT_REPOSITORY https://github.com/warmcat/libwebsockets.git
        GIT_TAG v5.0.0
        GIT_SHALLOW TRUE
        EXCLUDE_FROM_ALL
        GIT_PROGRESS TRUE
    )
    FetchContent_MakeAvailable(libwebsockets)
endif()

# External System Packages
find_package(nanopb CONFIG REQUIRED)
find_program(NANOPB_GENERATOR_EXECUTABLE NAMES nanopb_generator REQUIRED)

if (SSS_COMMUNICATION_BUILD_NATIVE_RUNTIME OR SSS_COMMUNICATION_BUILD_TESTS)
    find_package(Threads REQUIRED)
endif()

if (SSS_COMMUNICATION_BUILD_NATIVE_RUNTIME)
    find_package(yaml-cpp REQUIRED)

    if (NOT TARGET yaml-cpp::yaml-cpp AND TARGET yaml-cpp)
        add_library(yaml-cpp::yaml-cpp ALIAS yaml-cpp)
    endif()

    find_path(PCRE2_INCLUDE_DIR NAMES pcre2.h REQUIRED)
    find_library(PCRE2_LIBRARY NAMES pcre2-8 REQUIRED)
    if (NOT TARGET PCRE2::8)
        add_library(PCRE2::8 UNKNOWN IMPORTED)
        set_target_properties(PCRE2::8 PROPERTIES
            IMPORTED_LOCATION "${PCRE2_LIBRARY}"
            INTERFACE_INCLUDE_DIRECTORIES "${PCRE2_INCLUDE_DIR}"
        )
    endif()
endif()

# Core Nanopb Code Generation (zero C++ protobuf runtime inside src/core/)
set(CORE_NANOPB_OUT_DIR "${CMAKE_CURRENT_BINARY_DIR}/core_nanopb_proto")
file(MAKE_DIRECTORY "${CORE_NANOPB_OUT_DIR}")
set(CORE_NANOPB_SRCS "${CORE_NANOPB_OUT_DIR}/communication.pb.c")
set(CORE_NANOPB_HDRS "${CORE_NANOPB_OUT_DIR}/communication.pb.h")

add_custom_command(
    OUTPUT ${CORE_NANOPB_SRCS} ${CORE_NANOPB_HDRS}
    COMMAND ${NANOPB_GENERATOR_EXECUTABLE}
            -I ${CMAKE_CURRENT_SOURCE_DIR}/proto
            -f ${CMAKE_CURRENT_SOURCE_DIR}/proto/communication.options
            -D ${CORE_NANOPB_OUT_DIR}
            ${CMAKE_CURRENT_SOURCE_DIR}/proto/communication.proto
    DEPENDS ${CMAKE_CURRENT_SOURCE_DIR}/proto/communication.proto
            ${CMAKE_CURRENT_SOURCE_DIR}/proto/communication.options
    COMMENT "Generating core nanopb protocol C sources"
    VERBATIM
)

# Transport-Agnostic Core Library (Message Splitting, Framing & Reassembly)
set(CORE_SOURCES
    src/core/arena/arena_lifetime_state.cpp
    src/core/arena/memory_arena.cpp
    src/core/arena/slab_pool.cpp
    src/core/arena/slot_descriptor.cpp
    src/core/framing/wire_codec.cpp
    src/core/framing/inbound_stream_buffer.cpp
    src/core/framing/stream_frame_decoder.cpp
    src/core/framing/variable_length_integer_codec.cpp
    src/core/reassembly/reassembly_chunk_pool.cpp
    src/core/reassembly/reassembly_context.cpp
    src/core/reassembly/reassembly_manager.cpp
    src/core/reassembly/inbound_protocol_engine.cpp
    src/core/reassembly/strict_sequence_buffer.cpp
    src/core/reassembly/sequence_cache_table.cpp
    src/core/mesh_core.cpp
    ${CORE_NANOPB_SRCS}
    ${CORE_NANOPB_HDRS}
)

add_library(${CORE_LIBRARY_NAME} STATIC ${CORE_SOURCES})
add_library(sss::communication_core ALIAS ${CORE_LIBRARY_NAME})

set_target_properties(${CORE_LIBRARY_NAME} PROPERTIES
                      OUTPUT_NAME ${PROJECT_NAME}-core
                      EXPORT_NAME communication_core
)

target_include_directories(${CORE_LIBRARY_NAME} PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/src/core>
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/src/core/public>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
)

target_include_directories(${CORE_LIBRARY_NAME} PRIVATE
    ${CORE_NANOPB_OUT_DIR}
)

target_link_libraries(${CORE_LIBRARY_NAME} PRIVATE
    $<BUILD_INTERFACE:nanopb::protobuf-nanopb-static>
)

target_compile_features(${CORE_LIBRARY_NAME} PUBLIC cxx_std_17)
target_compile_options(${CORE_LIBRARY_NAME} PRIVATE
    -Wall
    -Wextra
    -Wpedantic
    $<$<COMPILE_LANGUAGE:CXX>:-Werror>
)

# Top-Level Native Runtime Library (libwebsockets, BoringSSL, YAML & SHM)
if (SSS_COMMUNICATION_BUILD_NATIVE_RUNTIME)
    set(NATIVE_SOURCES
        # Layer 0: common primitives, containers, configuration & descriptors
        src/native/common/configuration.cpp
        src/native/common/message_descriptor.cpp
        src/native/common/network_address_resolver.cpp
        src/native/common/peer_endpoint.cpp
        src/native/common/scheduled_event_manager.cpp
        src/native/common/subject_filter.cpp
        src/native/common/universally_unique_identifier.cpp
        # Layer 1A: shared memory primitives & local AF_UNIX signaling channel
        src/native/shared_memory/shared_memory_manager.cpp
        src/native/shared_memory/shared_memory_signal_channel.cpp
        # Layer 1B: network reactor, TLS & per-peer session state
        src/native/network/peer_session.cpp
        src/native/network/peer_table.cpp
        src/native/network/transport_layer_security_certificate.cpp
        src/native/network/network_reactor.cpp
        # Layer 2: native host core wrapper & shared transport services
        src/native/context/native_mesh_core.cpp
        # Layer 3: mesh engine, active sequence store, peer transmitter, router & session manager
        src/native/mesh/active_sequence_store.cpp
        src/native/mesh/mesh_engine.cpp
        src/native/mesh/mesh_router.cpp
        src/native/mesh/mesh_session_manager.cpp
        src/native/mesh/peer_transmitter.cpp
        # Layer 4: top-level public facade & runtime orchestrator
        src/native/runtime/communication.cpp
        src/native/runtime/communication_manager.cpp
    )

    if (NOT(SSS_COMMUNICATION_BUILD_AS_SHARED_LIBRARY OR SSS_COMMUNICATION_BUILD_AS_STATIC_LIBRARY))
        set(SSS_COMMUNICATION_BUILD_AS_SHARED_LIBRARY ON)
        message("-- ${PROJECT_NAME}: No library type was defined so defaulting to a shared library")
    endif()

    if (SSS_COMMUNICATION_BUILD_AS_SHARED_LIBRARY)
        message("-- ${PROJECT_NAME}: Building ${PROJECT_NAME} as a shared library")
        add_library(${LIBRARY_NAME} SHARED ${NATIVE_SOURCES})
        target_link_options(${LIBRARY_NAME} PRIVATE "LINKER:--exclude-libs=ALL")
    elseif (SSS_COMMUNICATION_BUILD_AS_STATIC_LIBRARY)
        message("-- ${PROJECT_NAME}: Building ${PROJECT_NAME} as a static library")
        add_library(${LIBRARY_NAME} STATIC ${NATIVE_SOURCES})
        file(GENERATE
             OUTPUT "${CMAKE_CURRENT_BINARY_DIR}/merge_static.mri"
             CONTENT "CREATE $<TARGET_FILE:${LIBRARY_NAME}>.merged\nADDLIB $<TARGET_FILE:${LIBRARY_NAME}>\nADDLIB $<TARGET_FILE:${CORE_LIBRARY_NAME}>\nADDLIB $<TARGET_FILE:nanopb::protobuf-nanopb-static>\nADDLIB $<TARGET_FILE:websockets>\nADDLIB $<TARGET_FILE:ssl>\nADDLIB $<TARGET_FILE:crypto>\nSAVE\nEND\n"
        )
        add_custom_command(
            TARGET ${LIBRARY_NAME}
            POST_BUILD
            COMMAND "${CMAKE_AR}" -M < "${CMAKE_CURRENT_BINARY_DIR}/merge_static.mri"
            COMMAND "${CMAKE_COMMAND}" -E rename "$<TARGET_FILE:${LIBRARY_NAME}>.merged" "$<TARGET_FILE:${LIBRARY_NAME}>"
            COMMAND "${CMAKE_RANLIB}" "$<TARGET_FILE:${LIBRARY_NAME}>"
            COMMENT "Bundling static runtime archive into $<TARGET_FILE_NAME:${LIBRARY_NAME}>"
        )
    else()
        message(FATAL_ERROR "${PROJECT_NAME}: Nothing is configured to be built")
    endif()

    # Target alias
    add_library(sss::communication ALIAS ${LIBRARY_NAME})

    set_target_properties(${LIBRARY_NAME} PROPERTIES
                          OUTPUT_NAME ${PROJECT_NAME}
                          EXPORT_NAME communication
                          VERSION ${PROJECT_VERSION}
                          SOVERSION ${PROJECT_VERSION_MAJOR}
    )

    target_include_directories(${LIBRARY_NAME} PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
    )

    target_include_directories(${LIBRARY_NAME} PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/src/native
    )

    target_include_directories(${LIBRARY_NAME} SYSTEM PRIVATE
        ${boringssl_SOURCE_DIR}/include
        ${libwebsockets_SOURCE_DIR}/include
        ${libwebsockets_BINARY_DIR}/include
    )

    target_link_libraries(${LIBRARY_NAME} PRIVATE
        $<BUILD_INTERFACE:${CORE_LIBRARY_NAME}>
        $<BUILD_INTERFACE:websockets>
        $<BUILD_INTERFACE:ssl>
        $<BUILD_INTERFACE:crypto>
    )

    if (SSS_COMMUNICATION_BUILD_AS_SHARED_LIBRARY)
        target_link_libraries(${LIBRARY_NAME} PRIVATE
            Threads::Threads
            rt
            $<BUILD_INTERFACE:yaml-cpp::yaml-cpp>
            $<BUILD_INTERFACE:PCRE2::8>
        )
    else()
        target_link_libraries(${LIBRARY_NAME} PRIVATE
            Threads::Threads
            rt
            yaml-cpp::yaml-cpp
            PCRE2::8
        )
    endif()

    target_compile_features(${LIBRARY_NAME} PUBLIC cxx_std_17)
    target_compile_options(${LIBRARY_NAME} PRIVATE
        -Wall
        -Wextra
        -Wpedantic
        -Werror
    )

    install(TARGETS ${LIBRARY_NAME}
            EXPORT SSS_COMMUNICATION_TARGETS
            DESTINATION ${CMAKE_INSTALL_LIBDIR}
    )

    install(DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}/include/sss
            DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
    )

    install(EXPORT SSS_COMMUNICATION_TARGETS
            FILE ${PROJECT_NAME}Targets.cmake
            NAMESPACE sss::
            DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/${PROJECT_NAME}
    )

    if (SSS_COMMUNICATION_BUILD_AS_STATIC_LIBRARY)
        file(WRITE "${CMAKE_CURRENT_BINARY_DIR}/${PROJECT_NAME}Config.cmake"
             "include(CMakeFindDependencyMacro)\nfind_dependency(Threads)\nfind_dependency(yaml-cpp)\nif (NOT TARGET yaml-cpp::yaml-cpp AND TARGET yaml-cpp)\n    add_library(yaml-cpp::yaml-cpp ALIAS yaml-cpp)\nendif()\nfind_library(PCRE2_LIBRARY NAMES pcre2-8 REQUIRED)\nif (NOT TARGET PCRE2::8)\n    add_library(PCRE2::8 UNKNOWN IMPORTED)\n    set_target_properties(PCRE2::8 PROPERTIES IMPORTED_LOCATION \"\${PCRE2_LIBRARY}\")\nendif()\ninclude(\"\${CMAKE_CURRENT_LIST_DIR}/${PROJECT_NAME}Targets.cmake\")\n")
    else()
        file(WRITE "${CMAKE_CURRENT_BINARY_DIR}/${PROJECT_NAME}Config.cmake"
             "include(\"\${CMAKE_CURRENT_LIST_DIR}/${PROJECT_NAME}Targets.cmake\")\n")
    endif()

    write_basic_package_version_file(
        "${CMAKE_CURRENT_BINARY_DIR}/${PROJECT_NAME}ConfigVersion.cmake"
        VERSION "${PROJECT_VERSION}"
        COMPATIBILITY SameMajorVersion
    )

    install(FILES
            "${CMAKE_CURRENT_BINARY_DIR}/${PROJECT_NAME}Config.cmake"
            "${CMAKE_CURRENT_BINARY_DIR}/${PROJECT_NAME}ConfigVersion.cmake"
            DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/${PROJECT_NAME}"
    )

    # CPack Packaging Configuration
    set(CPACK_GENERATOR "DEB")
    set(CPACK_DEBIAN_PACKAGE_SHLIBDEPS ON)
    set(CPACK_DEBIAN_PACKAGE_SECTION "libs")
    set(CPACK_DEBIAN_FILE_NAME DEB-DEFAULT)
    set(CPACK_STRIP_FILES TRUE)
    set(CPACK_PACKAGE_NAME "${PROJECT_NAME}")
    set(CPACK_PACKAGE_VENDOR "SSS")
    set(CPACK_PACKAGE_CONTACT "Bradley Marshall")
    set(CPACK_PACKAGE_DESCRIPTION_SUMMARY ${PROJECT_DESCRIPTION})
    set(CPACK_PACKAGE_VERSION ${PROJECT_VERSION})
    include(CPack)
endif()

# Tests
if (SSS_COMMUNICATION_BUILD_TESTS)
    enable_testing()
    add_subdirectory(tests)
endif()
