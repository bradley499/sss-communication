find_package(GTest REQUIRED)

# -----------------------------------------------------------------------------
# Unit Tests
# -----------------------------------------------------------------------------
add_executable(unit_tests
    unit_tests_public_and_configuration.cpp
    unit_tests_memory_and_pools.cpp
    unit_tests_shared_memory_and_relay.cpp
    unit_tests_strict_filtering_and_flow_control.cpp
    unit_tests_transport_and_pipelines.cpp
    unit_tests_subsystems_and_coordinators.cpp
    unit_tests_peer_transmission_queue.cpp
    unit_tests_shared_memory_lease_tracker.cpp
    unit_tests_outbound_wire_transmitter.cpp
    unit_tests_mesh_shared_memory_relay_handler.cpp
    unit_tests_peer_handshake_coordination.cpp
    unit_tests_peer_handshake_synchronization_basic.cpp
    unit_tests_peer_handshake_synchronization_capacity.cpp
    unit_tests_relay_acknowledgment.cpp
    unit_tests_stream_decoder_and_buffers.cpp
    unit_tests_peer_session_lifecycle.cpp
    unit_tests_transmission_queue.cpp
    unit_tests_shared_memory_relay_routing.cpp
    unit_tests_shared_memory_lease_accounting_basic.cpp
    unit_tests_shared_memory_lease_accounting_concurrency.cpp
    unit_tests_deferred_relay_queue.cpp
    unit_tests_reliable_relay_tracker_entries.cpp
    unit_tests_reliable_relay_tracker_dispatch.cpp
    unit_tests_outbound_and_wire.cpp
    unit_tests_ingress_and_reassembly.cpp
    unit_tests_memory_management.cpp
    unit_tests_core_and_reactor.cpp
    unit_tests_hash_utility.cpp
)

target_include_directories(unit_tests
    PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/../include
        ${CMAKE_CURRENT_SOURCE_DIR}/../src
        ${CMAKE_CURRENT_BINARY_DIR}/..
)

target_include_directories(unit_tests
    SYSTEM PRIVATE
        ${boringssl_SOURCE_DIR}/include
        ${libwebsockets_SOURCE_DIR}/include
        ${libwebsockets_BINARY_DIR}/include
)

target_link_libraries(unit_tests
    PRIVATE
        ${LIBRARY_NAME}
        GTest::gtest
        GTest::gtest_main
        Threads::Threads
        yaml-cpp::yaml-cpp
        protobuf::libprotobuf-lite
        ssl
        crypto
)

add_test(NAME unit_tests COMMAND unit_tests)

# -----------------------------------------------------------------------------
# Integration Tests
# -----------------------------------------------------------------------------
add_executable(integration_tests
    integration_tests.cpp
    integration_tests_mesh_relay.cpp
)

target_include_directories(integration_tests
    PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/../include
        ${CMAKE_CURRENT_SOURCE_DIR}/../src
        ${CMAKE_CURRENT_BINARY_DIR}/..
)

target_include_directories(integration_tests
    SYSTEM PRIVATE
        ${boringssl_SOURCE_DIR}/include
        ${libwebsockets_SOURCE_DIR}/include
        ${libwebsockets_BINARY_DIR}/include
)

target_link_libraries(integration_tests
    PRIVATE
        ${LIBRARY_NAME}
        GTest::gtest
        GTest::gtest_main
        Threads::Threads
        yaml-cpp::yaml-cpp
        protobuf::libprotobuf-lite
        ssl
        crypto
)

add_test(NAME integration_tests COMMAND integration_tests)

