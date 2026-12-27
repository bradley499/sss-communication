option(SSS_COMMUNICATION_BUILD_AS_SHARED_LIBRARY "Build native library as shared library" ON)
option(SSS_COMMUNICATION_BUILD_AS_STATIC_LIBRARY "Build native library as static library" OFF)

if (SSS_COMMUNICATION_BUILD_AS_SHARED_LIBRARY AND SSS_COMMUNICATION_BUILD_AS_STATIC_LIBRARY)
    message(FATAL_ERROR "${PROJECT_NAME}: Enable either SSS_COMMUNICATION_BUILD_AS_SHARED_LIBRARY or SSS_COMMUNICATION_BUILD_AS_STATIC_LIBRARY, not both")
endif()
if (NOT SSS_COMMUNICATION_BUILD_AS_SHARED_LIBRARY AND NOT SSS_COMMUNICATION_BUILD_AS_STATIC_LIBRARY)
    message(FATAL_ERROR "${PROJECT_NAME}: Native build requires either SSS_COMMUNICATION_BUILD_AS_SHARED_LIBRARY=ON or SSS_COMMUNICATION_BUILD_AS_STATIC_LIBRARY=ON")
endif()

include(CMakePackageConfigHelpers)

set(LIBRARY_NAME ${PROJECT_NAME}_library)

set(CMAKE_INSTALL_RPATH "")
set(CMAKE_INSTALL_RPATH_USE_LINK_PATH FALSE)
set(CMAKE_SKIP_RPATH FALSE)
set(CMAKE_SKIP_BUILD_RPATH FALSE)

include(cmake/native_dependencies.cmake)

set(NATIVE_SOURCES
    # Common primitives, containers, configuration & descriptors
    src/native/common/configuration.cpp
    src/native/common/message_descriptor.cpp
    src/native/common/network_address_resolver.cpp
    src/native/common/peer_endpoint.cpp
    src/native/common/scheduled_event_manager.cpp
    src/native/common/subject_filter.cpp
    src/native/common/universally_unique_identifier.cpp
    # Shared memory primitives & local AF_UNIX signaling channel
    src/native/shared_memory/shared_memory_manager.cpp
    src/native/shared_memory/shared_memory_signal_channel.cpp
    # Network reactor, TLS & per-peer session state
    src/native/network/peer_session.cpp
    src/native/network/peer_table.cpp
    src/native/network/transport_layer_security_certificate.cpp
    src/native/network/network_reactor.cpp
    # Native host core wrapper & shared transport services
    src/native/context/native_mesh_core.cpp
    # Mesh engine, active sequence store, peer transmitter, router & session manager
    src/native/mesh/active_sequence_store.cpp
    src/native/mesh/mesh_engine.cpp
    src/native/mesh/mesh_router.cpp
    src/native/mesh/mesh_session_manager.cpp
    src/native/mesh/peer_transmitter.cpp
    # Top-level public facade & runtime orchestrator
    src/native/runtime/communication.cpp
    src/native/runtime/communication_manager.cpp
)

set(NATIVE_OBJECTS_NAME ${PROJECT_NAME}_objects)
add_library(${NATIVE_OBJECTS_NAME} OBJECT ${NATIVE_SOURCES})

target_include_directories(${NATIVE_OBJECTS_NAME} PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
)

target_include_directories(${NATIVE_OBJECTS_NAME} PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/src/native
)

target_include_directories(${NATIVE_OBJECTS_NAME} SYSTEM PRIVATE
    ${boringssl_SOURCE_DIR}/include
    ${libwebsockets_SOURCE_DIR}/include
    ${libwebsockets_BINARY_DIR}/include
)

target_link_libraries(${NATIVE_OBJECTS_NAME} PRIVATE
    $<BUILD_INTERFACE:${CORE_LIBRARY_NAME}>
    $<BUILD_INTERFACE:yaml-cpp::yaml-cpp>
    $<BUILD_INTERFACE:PCRE2::8>
)

target_compile_features(${NATIVE_OBJECTS_NAME} PUBLIC cxx_std_17)
target_compile_options(${NATIVE_OBJECTS_NAME} PRIVATE
    -Wall
    -Wextra
    -Wpedantic
    -Werror
)

if (SSS_COMMUNICATION_BUILD_AS_SHARED_LIBRARY)
    message("-- ${PROJECT_NAME}: Building ${PROJECT_NAME} as a shared library")
    add_library(${LIBRARY_NAME} SHARED $<TARGET_OBJECTS:${NATIVE_OBJECTS_NAME}>)
    target_link_options(${LIBRARY_NAME} PRIVATE
        "LINKER:--exclude-libs=ALL"
        "LINKER:-Bsymbolic"
    )
elseif (SSS_COMMUNICATION_BUILD_AS_STATIC_LIBRARY)
    message("-- ${PROJECT_NAME}: Building ${PROJECT_NAME} as a static library")
    find_program(LD_EXECUTABLE NAMES ld REQUIRED)
    find_program(NM_EXECUTABLE NAMES nm REQUIRED)
    find_program(OBJCOPY_EXECUTABLE NAMES objcopy REQUIRED)
    add_library(${LIBRARY_NAME} STATIC $<TARGET_OBJECTS:${NATIVE_OBJECTS_NAME}>)
    add_custom_command(
        TARGET ${LIBRARY_NAME}
        POST_BUILD
        COMMAND "${CMAKE_COMMAND}"
                "-DOUTPUT_LIB=$<TARGET_FILE:${LIBRARY_NAME}>"
                "-DCORE_LIB=$<TARGET_FILE:${CORE_LIBRARY_NAME}>"
                "-DNANOPB_LIB=$<TARGET_FILE:nanopb::protobuf-nanopb-static>"
                "-DLWS_LIB=$<TARGET_FILE:websockets>"
                "-DSSL_LIB=$<TARGET_FILE:ssl>"
                "-DCRYPTO_LIB=$<TARGET_FILE:crypto>"
                "-DLD_EXECUTABLE=${LD_EXECUTABLE}"
                "-DNM_EXECUTABLE=${NM_EXECUTABLE}"
                "-DOBJCOPY_EXECUTABLE=${OBJCOPY_EXECUTABLE}"
                "-DAR_EXECUTABLE=${CMAKE_AR}"
                "-DRANLIB_EXECUTABLE=${CMAKE_RANLIB}"
                -P "${CMAKE_CURRENT_SOURCE_DIR}/cmake/bundle_static.cmake"
        COMMENT "Bundling and localizing static runtime archive into $<TARGET_FILE_NAME:${LIBRARY_NAME}>"
    )
else()
    message(FATAL_ERROR "${PROJECT_NAME}: Nothing is configured to be built")
endif()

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
