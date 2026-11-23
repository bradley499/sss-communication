cmake_minimum_required(VERSION 3.20)

set(PROJECT_NAME sss-communication)
project(${PROJECT_NAME}
        LANGUAGES C CXX
        VERSION 0.1.0
        DESCRIPTION "A peer-to-peer mesh networking library for distributed applications using WebTransport")

include(GNUInstallDirs)

set(LIBRARY_NAME ${PROJECT_NAME}_library)

set(CMAKE_INSTALL_RPATH "")
set(CMAKE_INSTALL_RPATH_USE_LINK_PATH FALSE)
set(CMAKE_SKIP_RPATH FALSE)
set(CMAKE_SKIP_BUILD_RPATH FALSE)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)

# -----------------------------------------------------------------------------
# BoringSSL Acquisition via FetchContent
# -----------------------------------------------------------------------------
include(FetchContent)

set(OPENSSL_NO_ASM ON CACHE BOOL "Disable assembly for hermetic build" FORCE)
set(BUILD_TESTING OFF CACHE BOOL "Disable BoringSSL tests" FORCE)
set(BUILD_DETERMINISTIC OFF CACHE BOOL "Disable BoringSSL deterministic" FORCE)
set(INSTALL_LIB OFF CACHE BOOL "Disable BoringSSL install" FORCE)

FetchContent_Declare(
    boringssl
    GIT_REPOSITORY https://boringssl.googlesource.com/boringssl
    GIT_TAG 66da97b9420113c1cab4ca567b4f4d6f2aa2178c
    EXCLUDE_FROM_ALL
)
FetchContent_MakeAvailable(boringssl)

# -----------------------------------------------------------------------------
# libwebsockets Acquisition via FetchContent
# -----------------------------------------------------------------------------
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
)
FetchContent_MakeAvailable(libwebsockets)

# -----------------------------------------------------------------------------
# External System Packages
# -----------------------------------------------------------------------------
find_package(Protobuf REQUIRED)
find_package(yaml-cpp REQUIRED)
find_package(Threads REQUIRED)

if (NOT TARGET yaml-cpp::yaml-cpp AND TARGET yaml-cpp)
    add_library(yaml-cpp::yaml-cpp ALIAS yaml-cpp)
endif()

# Protobuf Generation
protobuf_generate_cpp(PROTO_SRCS PROTO_HDRS proto/communication.proto)

set(SOURCES
    src/communication.cpp
    src/communication/communication_manager.cpp
    src/communication/configuration.cpp
    src/communication/peer_endpoint.cpp
    src/communication/shared_transport_context.cpp
    src/communication/subject_filter.cpp
    src/transport/peer_session.cpp
    src/transport/peer_session_store.cpp
    src/transport/peer_transmission_queue.cpp
    src/transport/dropped_sequence_tracker.cpp
    src/transport/mesh_session_manager.cpp
    src/transport/inbound_stream_buffer.cpp
    src/transport/stream_frame_decoder.cpp
    src/transport/transport_layer_security_certificate.cpp
    src/transport/network_reactor.cpp
    src/memory/arena_lifetime_state.cpp
    src/memory/slot_recycler.cpp
    src/memory/memory_arena.cpp
    src/memory/slot_descriptor.cpp
    src/memory/shared_memory_lease_tracker.cpp
    src/memory/shared_memory_manager.cpp
    src/messaging/message_descriptor.cpp
    src/messaging/message_descriptor_pool.cpp
    src/messaging/message_slicer.cpp
    src/messaging/central_registry.cpp
    src/messaging/reassembly_chunk_pool.cpp
    src/messaging/reassembly_context.cpp
    src/messaging/reassembly_context_pool.cpp
    src/messaging/reassembly_manager.cpp
    src/messaging/strict_sequence_buffer.cpp
    src/messaging/sequence_cache_key.cpp
    src/messaging/sequence_cache_table.cpp
    src/messaging/mesh_engine.cpp
    src/messaging/inbound_message_pipeline.cpp
    src/messaging/outbound_broadcast_pipeline.cpp
    src/messaging/outbound_wire_transmitter.cpp
    src/messaging/mesh_ingress_dispatcher.cpp
    src/messaging/peer_handshake_coordinator.cpp
    src/messaging/mesh_deferred_relay_queue.cpp
    src/messaging/mesh_shared_memory_relay_handler.cpp
    src/messaging/mesh_relay_router.cpp
    src/messaging/relay_acknowledgment_coordinator.cpp
    src/messaging/mesh_routing_policy.cpp
    src/messaging/reliable_relay_tracker.cpp
    src/utility/inline_node_identifier.cpp
    src/utility/universally_unique_identifier.cpp
    src/utility/variable_length_integer_codec.cpp
    src/utility/scheduled_event_manager.cpp
    src/utility/network_address_resolver.cpp
    ${PROTO_SRCS}
    ${PROTO_HDRS}
)

option(SSS_COMMUNICATION_BUILD_AS_SHARED_LIBRARY "Build as shared library" ON)
option(SSS_COMMUNICATION_BUILD_AS_STATIC_LIBRARY "Build as static library" OFF)
option(SSS_COMMUNICATION_BUILD_TESTS "Build test suites" ON)

if (NOT(SSS_COMMUNICATION_BUILD_AS_SHARED_LIBRARY OR SSS_COMMUNICATION_BUILD_AS_STATIC_LIBRARY))
    set(SSS_COMMUNICATION_BUILD_AS_SHARED_LIBRARY ON)
    message("-- ${PROJECT_NAME}: No library type was defined so defaulting to a shared library")
endif()

if (SSS_COMMUNICATION_BUILD_AS_SHARED_LIBRARY)
    message("-- ${PROJECT_NAME}: Building ${PROJECT_NAME} as a shared library")
    add_library(${LIBRARY_NAME} SHARED ${SOURCES})
elseif (SSS_COMMUNICATION_BUILD_AS_STATIC_LIBRARY)
    message("-- ${PROJECT_NAME}: Building ${PROJECT_NAME} as a static library")
    add_library(${LIBRARY_NAME} STATIC ${SOURCES})
endif()

# Target alias
add_library(sss::communication ALIAS ${LIBRARY_NAME})

set_target_properties(${LIBRARY_NAME} PROPERTIES
                      OUTPUT_NAME ${PROJECT_NAME}
                      EXPORT_NAME communication
)

target_include_directories(${LIBRARY_NAME} PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
)

target_include_directories(${LIBRARY_NAME} PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/src
    ${CMAKE_CURRENT_BINARY_DIR}
)

target_include_directories(${LIBRARY_NAME} SYSTEM PRIVATE
    ${boringssl_SOURCE_DIR}/include
    ${libwebsockets_SOURCE_DIR}/include
    ${libwebsockets_BINARY_DIR}/include
)

target_link_libraries(${LIBRARY_NAME} PUBLIC
    Threads::Threads
    rt
)

target_link_libraries(${LIBRARY_NAME} PRIVATE
    $<BUILD_INTERFACE:websockets>
    $<BUILD_INTERFACE:ssl>
    $<BUILD_INTERFACE:crypto>
    $<BUILD_INTERFACE:yaml-cpp::yaml-cpp>
    $<BUILD_INTERFACE:protobuf::libprotobuf-lite>
)

target_compile_features(${LIBRARY_NAME} PUBLIC cxx_std_17)
target_compile_options(${LIBRARY_NAME} PRIVATE -Wall -Wextra -Wpedantic -O3)

if (SSS_COMMUNICATION_BUILD_AS_SHARED_LIBRARY)
    target_link_options(${LIBRARY_NAME} PRIVATE "LINKER:--exclude-libs=ALL")
endif()

install(TARGETS ${LIBRARY_NAME}
        EXPORT SSS_COMMUNICATION_TARGETS
        DESTINATION ${CMAKE_INSTALL_LIBDIR}
)

install(DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}/include/
        DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/
)

install(EXPORT SSS_COMMUNICATION_TARGETS
        FILE ${PROJECT_NAME}Targets.cmake
        NAMESPACE sss::
        DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/${PROJECT_NAME}
)

# -----------------------------------------------------------------------------
# CPack Packaging Configuration (Shared Library Only)
# -----------------------------------------------------------------------------
if (SSS_COMMUNICATION_BUILD_AS_SHARED_LIBRARY)
    set(CPACK_PACKAGE_NAME "${PROJECT_NAME}")
    set(CPACK_PACKAGE_VENDOR "SSS")
    set(CPACK_PACKAGE_CONTACT "Bradley Marshall")
    set(CPACK_PACKAGE_DESCRIPTION_SUMMARY ${PROJECT_DESCRIPTION})
    set(CPACK_PACKAGE_VERSION ${PROJECT_VERSION})
    set(CPACK_STRIP_FILES TRUE)

    # Tell CPack to ONLY build DEB and disable default archive generators
    set(CPACK_BINARY_DEB ON CACHE BOOL "" FORCE)
    set(CPACK_BINARY_STGZ OFF CACHE BOOL "" FORCE)
    set(CPACK_BINARY_TGZ OFF CACHE BOOL "" FORCE)
    set(CPACK_BINARY_TZ OFF CACHE BOOL "" FORCE)
    set(CPACK_GENERATOR "DEB" CACHE STRING "" FORCE)

    # Debian package settings
    set(CPACK_DEBIAN_PACKAGE_SHLIBDEPS ON)
    set(CPACK_DEBIAN_PACKAGE_SECTION "libs")

    include(CPack)
endif()

# -----------------------------------------------------------------------------
# Tests
# -----------------------------------------------------------------------------
if (SSS_COMMUNICATION_BUILD_TESTS)
    enable_testing()
    add_subdirectory(tests)
endif()
