if (NOT SSS_COMMUNICATION_BUILD_NATIVE)
    find_package(Threads REQUIRED)
endif()

find_package(GTest REQUIRED)

# Standalone Core Unit Tests (Single-Threaded, Zero Native Dependencies)
add_executable(core_unit_tests
    core/unit_tests_core_arena.cpp
    core/unit_tests_core_framing.cpp
    core/unit_tests_core_reassembly.cpp
    core/unit_tests_core_primitives.cpp
    core/unit_tests_core_mesh_core.cpp
)

target_include_directories(core_unit_tests
    PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/../include
        ${CMAKE_CURRENT_SOURCE_DIR}/../src/core
)

target_link_libraries(core_unit_tests
    PRIVATE
        ${CORE_LIBRARY_NAME}
        GTest::gtest
        GTest::gtest_main
)

add_test(NAME core_unit_tests COMMAND core_unit_tests)

if (SSS_COMMUNICATION_BUILD_NATIVE)
    # Native Unit Tests
    add_executable(unit_tests
        unit_tests_configuration_and_api.cpp
        unit_tests_queue_and_descriptors.cpp
        unit_tests_reactor_and_tls.cpp
        unit_tests_peer_session_and_table.cpp
        unit_tests_shared_memory.cpp
        unit_tests_mesh_routing_and_relay.cpp
        unit_tests_mesh_sessions_and_handshake.cpp
        unit_tests_mesh_ingress_and_backpressure.cpp
        $<TARGET_OBJECTS:${NATIVE_OBJECTS_NAME}>
    )

    target_include_directories(unit_tests
        PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR}/../include
            ${CMAKE_CURRENT_SOURCE_DIR}/../src/core
            ${CMAKE_CURRENT_SOURCE_DIR}/../src/native
    )

    target_include_directories(unit_tests
        SYSTEM PRIVATE
            ${boringssl_SOURCE_DIR}/include
            ${libwebsockets_SOURCE_DIR}/include
            ${libwebsockets_BINARY_DIR}/include
    )

    target_link_libraries(unit_tests
        PRIVATE
            ${CORE_LIBRARY_NAME}
            GTest::gtest
            GTest::gtest_main
            Threads::Threads
            rt
            yaml-cpp::yaml-cpp
            PCRE2::8
            websockets
            ssl
            crypto
    )

    add_test(NAME unit_tests COMMAND unit_tests)

    # Integration Tests
    add_executable(integration_tests
        integration_tests.cpp
        integration_tests_mesh_relay.cpp
        $<TARGET_OBJECTS:${NATIVE_OBJECTS_NAME}>
    )

    target_include_directories(integration_tests
        PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR}/../include
            ${CMAKE_CURRENT_SOURCE_DIR}/../src/core
            ${CMAKE_CURRENT_SOURCE_DIR}/../src/native
    )

    target_include_directories(integration_tests
        SYSTEM PRIVATE
            ${boringssl_SOURCE_DIR}/include
            ${libwebsockets_SOURCE_DIR}/include
            ${libwebsockets_BINARY_DIR}/include
    )

    target_link_libraries(integration_tests
        PRIVATE
            ${CORE_LIBRARY_NAME}
            GTest::gtest
            GTest::gtest_main
            Threads::Threads
            rt
            yaml-cpp::yaml-cpp
            PCRE2::8
            websockets
            ssl
            crypto
    )

    add_test(NAME integration_tests COMMAND integration_tests)
endif()

if (SSS_COMMUNICATION_BUILD_TYPESCRIPT)
    # Typescript unit tests
    find_program(NODE_EXECUTABLE NAMES node REQUIRED)
    add_test(
        NAME typescript_tests
        COMMAND "${NODE_EXECUTABLE}" --test
                "${SSS_COMMUNICATION_TYPESCRIPT_BINARY_DIR}/tests/testLifecycle.js"
                "${SSS_COMMUNICATION_TYPESCRIPT_BINARY_DIR}/tests/testMessaging.js"
                "${SSS_COMMUNICATION_TYPESCRIPT_BINARY_DIR}/tests/testErrorsAndOptions.js"
    )
endif()

