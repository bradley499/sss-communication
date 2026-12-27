set(_SSS_COMMUNICATION_TYPESCRIPT_SUBBUILD OFF CACHE BOOL "Internal flag for self-reentering wasm32-wasi sub-build")
mark_as_advanced(_SSS_COMMUNICATION_TYPESCRIPT_SUBBUILD)
set(_SSS_COMMUNICATION_BUILD_TYPESCRIPT_TESTS OFF CACHE BOOL "Internal flag to compile TypeScript test suites in the sub-build")
mark_as_advanced(_SSS_COMMUNICATION_BUILD_TYPESCRIPT_TESTS)

set(_SSS_COMMUNICATION_DIRECT_WASM FALSE)
set(_SSS_COMMUNICATION_SPAWN_TYPESCRIPT_SUBBUILD FALSE)
if (_SSS_COMMUNICATION_TYPESCRIPT_SUBBUILD OR (SSS_COMMUNICATION_BUILD_TYPESCRIPT AND NOT SSS_COMMUNICATION_BUILD_NATIVE AND NOT SSS_COMMUNICATION_BUILD_TESTS))
    set(_SSS_COMMUNICATION_DIRECT_WASM TRUE)
elseif (SSS_COMMUNICATION_BUILD_TYPESCRIPT)
    set(_SSS_COMMUNICATION_SPAWN_TYPESCRIPT_SUBBUILD TRUE)
endif()

if (NOT _SSS_COMMUNICATION_DIRECT_WASM)
    return()
endif()

set(CMAKE_SYSTEM_NAME Generic)
set(CMAKE_SYSTEM_PROCESSOR wasm32)
set(CMAKE_TRY_COMPILE_TARGET_TYPE STATIC_LIBRARY)

find_program(SSS_WASM_CLANG_C NAMES clang HINTS "$ENV{WASI_SDK_PREFIX}/bin" "/opt/wasi-sdk/bin")
find_program(SSS_WASM_CLANG_CXX NAMES clang++ HINTS "$ENV{WASI_SDK_PREFIX}/bin" "/opt/wasi-sdk/bin")
find_program(SSS_WASM_LD NAMES wasm-ld HINTS "$ENV{WASI_SDK_PREFIX}/bin" "/opt/wasi-sdk/bin")

set(SSS_WASM_USE_CLANG FALSE)
set(SSS_WASM_SELECTED_SYSROOT "")

if (SSS_WASM_CLANG_C AND SSS_WASM_CLANG_CXX AND SSS_WASM_LD)
    file(MAKE_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}/CMakeFiles")
    set(SSS_WASM_PROBE_SRC "${CMAKE_CURRENT_BINARY_DIR}/CMakeFiles/wasi_probe.cpp")
    set(SSS_WASM_PROBE_OBJ "${CMAKE_CURRENT_BINARY_DIR}/CMakeFiles/wasi_probe.obj")
    file(WRITE "${SSS_WASM_PROBE_SRC}" "#include <vector>\nint probe() { return 0; }\n")

    set(SSS_WASM_SYSROOT_CANDIDATES "")
    if (DEFINED WASI_SYSROOT AND NOT "${WASI_SYSROOT}" STREQUAL "")
        list(APPEND SSS_WASM_SYSROOT_CANDIDATES "${WASI_SYSROOT}")
    endif()
    if (DEFINED ENV{WASI_SDK_PREFIX} AND NOT "$ENV{WASI_SDK_PREFIX}" STREQUAL "")
        list(APPEND SSS_WASM_SYSROOT_CANDIDATES "$ENV{WASI_SDK_PREFIX}/share/wasi-sysroot")
    endif()
    list(APPEND SSS_WASM_SYSROOT_CANDIDATES
        "/opt/wasi-sdk/share/wasi-sysroot"
        "/usr/share/wasi-sysroot"
        "__DEFAULT__"
    )

    foreach(SSS_SYSROOT_CANDIDATE IN LISTS SSS_WASM_SYSROOT_CANDIDATES)
        set(SSS_PROBE_ARGS "--target=wasm32-wasi" "-std=c++17" "-fno-exceptions" "-fno-rtti" "-c" "${SSS_WASM_PROBE_SRC}" "-o" "${SSS_WASM_PROBE_OBJ}")
        if (NOT "${SSS_SYSROOT_CANDIDATE}" STREQUAL "__DEFAULT__")
            if (NOT EXISTS "${SSS_SYSROOT_CANDIDATE}")
                continue()
            endif()
            list(PREPEND SSS_PROBE_ARGS "--sysroot=${SSS_SYSROOT_CANDIDATE}")
        endif()

        execute_process(
            COMMAND "${SSS_WASM_CLANG_CXX}" ${SSS_PROBE_ARGS}
            RESULT_VARIABLE SSS_WASM_PROBE_RESULT
            OUTPUT_QUIET
            ERROR_QUIET
        )
        if (SSS_WASM_PROBE_RESULT EQUAL 0)
            set(SSS_WASM_USE_CLANG TRUE)
            if (NOT "${SSS_SYSROOT_CANDIDATE}" STREQUAL "__DEFAULT__")
                set(SSS_WASM_SELECTED_SYSROOT "${SSS_SYSROOT_CANDIDATE}")
            endif()
            break()
        endif()
    endforeach()
endif()

if (SSS_WASM_USE_CLANG)
    set(CMAKE_C_COMPILER "${SSS_WASM_CLANG_C}" CACHE FILEPATH "Clang C compiler" FORCE)
    set(CMAKE_CXX_COMPILER "${SSS_WASM_CLANG_CXX}" CACHE FILEPATH "Clang C++ compiler" FORCE)
    set(CMAKE_C_COMPILER_TARGET "wasm32-wasi" CACHE STRING "Clang C target triple" FORCE)
    set(CMAKE_CXX_COMPILER_TARGET "wasm32-wasi" CACHE STRING "Clang C++ target triple" FORCE)
    if (NOT "${SSS_WASM_SELECTED_SYSROOT}" STREQUAL "")
        set(CMAKE_SYSROOT "${SSS_WASM_SELECTED_SYSROOT}" CACHE PATH "WASI sysroot" FORCE)
    endif()
    message(STATUS "sss-communication: Using Clang (${SSS_WASM_CLANG_CXX}) for wasm32-wasi build")
else()
    find_program(ZIG_EXECUTABLE NAMES zig)
    if (NOT ZIG_EXECUTABLE)
        message(FATAL_ERROR "sss-communication: SSS_COMMUNICATION_BUILD_TYPESCRIPT=ON requires either Clang with a wasm32-wasi C++ sysroot or Zig")
    endif()
    set(CMAKE_C_COMPILER "${ZIG_EXECUTABLE}" CACHE FILEPATH "Zig C compiler" FORCE)
    set(CMAKE_C_COMPILER_ARG1 "cc" CACHE STRING "Zig C compiler subcommand" FORCE)
    set(CMAKE_CXX_COMPILER "${ZIG_EXECUTABLE}" CACHE FILEPATH "Zig C++ compiler" FORCE)
    set(CMAKE_CXX_COMPILER_ARG1 "c++" CACHE STRING "Zig C++ compiler subcommand" FORCE)
    set(CMAKE_C_COMPILER_TARGET "wasm32-wasi" CACHE STRING "Zig C target triple" FORCE)
    set(CMAKE_CXX_COMPILER_TARGET "wasm32-wasi" CACHE STRING "Zig C++ target triple" FORCE)
    set(CMAKE_C_ARCHIVE_CREATE "\"${ZIG_EXECUTABLE}\" ar qc <TARGET> <OBJECTS>")
    set(CMAKE_CXX_ARCHIVE_CREATE "\"${ZIG_EXECUTABLE}\" ar qc <TARGET> <OBJECTS>")
    set(CMAKE_C_ARCHIVE_FINISH "\"${ZIG_EXECUTABLE}\" ranlib <TARGET>")
    set(CMAKE_CXX_ARCHIVE_FINISH "\"${ZIG_EXECUTABLE}\" ranlib <TARGET>")
    message(STATUS "sss-communication: Using Zig (${ZIG_EXECUTABLE}) for wasm32-wasi build (Clang wasm32-wasi C++ sysroot not found)")
endif()
