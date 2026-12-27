set(CORE_LIBRARY_NAME ${PROJECT_NAME}-core_library)

if (NOT _SSS_COMMUNICATION_DIRECT_WASM)
    set(CMAKE_POSITION_INDEPENDENT_CODE ON)
endif()

find_program(NANOPB_GENERATOR_EXECUTABLE NAMES nanopb_generator REQUIRED)

if (_SSS_COMMUNICATION_DIRECT_WASM)
    include(FetchContent)

    FetchContent_Declare(
        nanopb
        GIT_REPOSITORY https://github.com/nanopb/nanopb.git
        GIT_TAG 0.4.9.1
        GIT_SHALLOW TRUE
        GIT_PROGRESS TRUE
        SOURCE_SUBDIR cmake_disabled
    )
    FetchContent_MakeAvailable(nanopb)

    add_library(nanopb_wasm STATIC
        ${nanopb_SOURCE_DIR}/pb_common.c
        ${nanopb_SOURCE_DIR}/pb_encode.c
        ${nanopb_SOURCE_DIR}/pb_decode.c
    )
    target_include_directories(nanopb_wasm PUBLIC ${nanopb_SOURCE_DIR})
    target_compile_options(nanopb_wasm PRIVATE -Os)
else()
    find_package(nanopb CONFIG REQUIRED)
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

# Transport-Agnostic Core Library (Always built; bundled into native or WASM targets)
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

target_compile_features(${CORE_LIBRARY_NAME} PUBLIC cxx_std_17)

if (_SSS_COMMUNICATION_DIRECT_WASM)
    target_link_libraries(${CORE_LIBRARY_NAME} PRIVATE nanopb_wasm)
    target_compile_options(${CORE_LIBRARY_NAME} PRIVATE
        -Os
        -Wall
        -Wextra
        -Wpedantic
        $<$<COMPILE_LANGUAGE:CXX>:-Werror>
        $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions>
        $<$<COMPILE_LANGUAGE:CXX>:-fno-rtti>
    )
else()
    target_link_libraries(${CORE_LIBRARY_NAME} PRIVATE
        $<BUILD_INTERFACE:nanopb::protobuf-nanopb-static>
    )
    target_compile_options(${CORE_LIBRARY_NAME} PRIVATE
        -Wall
        -Wextra
        -Wpedantic
        $<$<COMPILE_LANGUAGE:CXX>:-Werror>
    )
endif()
