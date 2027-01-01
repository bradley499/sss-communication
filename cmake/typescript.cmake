if (_SSS_COMMUNICATION_DIRECT_WASM)
    if (_SSS_COMMUNICATION_TYPESCRIPT_SUBBUILD)
        set_property(GLOBAL PROPERTY RULE_MESSAGES OFF)
        set_property(GLOBAL PROPERTY TARGET_MESSAGES OFF)
    else()
        message(STATUS "${PROJECT_NAME}: Building ${PROJECT_NAME} TypeScript and WebAssembly client")
    endif()

    find_program(NODE_EXECUTABLE NAMES node REQUIRED)
    find_program(NPM_EXECUTABLE NAMES npm REQUIRED)

    set(WASM_TARGET_NAME ${PROJECT_NAME}_wasm)
    add_executable(${WASM_TARGET_NAME}
        src/embedded/inbound_observer.cpp
        src/embedded/bridge.cpp
        src/wasm/wasm_exports.cpp
    )

    set_target_properties(${WASM_TARGET_NAME} PROPERTIES
                          OUTPUT_NAME ${PROJECT_NAME}
                          SUFFIX ".wasm"
    )

    target_include_directories(${WASM_TARGET_NAME} PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/src/embedded
    )

    target_link_libraries(${WASM_TARGET_NAME} PRIVATE
        ${CORE_LIBRARY_NAME}
    )

    target_compile_features(${WASM_TARGET_NAME} PRIVATE cxx_std_17)
    target_compile_options(${WASM_TARGET_NAME} PRIVATE
        -Os
        $<$<COMPILE_LANGUAGE:CXX>:-Wall>
        $<$<COMPILE_LANGUAGE:CXX>:-Wextra>
        $<$<COMPILE_LANGUAGE:CXX>:-Wpedantic>
        $<$<COMPILE_LANGUAGE:CXX>:-Werror>
        $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions>
        $<$<COMPILE_LANGUAGE:CXX>:-fno-rtti>
    )

    target_link_options(${WASM_TARGET_NAME} PRIVATE
        -mexec-model=reactor
        -Os
    )

    set(TS_PACKAGE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/ts")
    set(WASM_TS_TOOLS_DIR "${CMAKE_CURRENT_BINARY_DIR}/ts-tools")
    configure_file(
        "${TS_PACKAGE_DIR}/package.json"
        "${WASM_TS_TOOLS_DIR}/package.json"
        COPYONLY
    )

    if (TSC_EXECUTABLE AND NOT EXISTS "${TSC_EXECUTABLE}")
        unset(TSC_EXECUTABLE CACHE)
    endif()

    find_program(TSC_EXECUTABLE
        NAMES tsc
        PATHS
            "${WASM_TS_TOOLS_DIR}/node_modules/.bin"
            "${TS_PACKAGE_DIR}/node_modules/.bin"
        NO_DEFAULT_PATH
    )
    if (NOT TSC_EXECUTABLE)
        execute_process(
            COMMAND "${NPM_EXECUTABLE}" install --no-package-lock
            WORKING_DIRECTORY "${WASM_TS_TOOLS_DIR}"
            RESULT_VARIABLE NPM_TSC_INSTALL_RESULT
        )
        if (NOT NPM_TSC_INSTALL_RESULT EQUAL 0)
            message(FATAL_ERROR "Failed to install npm dependencies from package.json into ${WASM_TS_TOOLS_DIR} (exit code ${NPM_TSC_INSTALL_RESULT})")
        endif()
        unset(TSC_EXECUTABLE CACHE)
        find_program(TSC_EXECUTABLE
            NAMES tsc
            PATHS "${WASM_TS_TOOLS_DIR}/node_modules/.bin"
            NO_DEFAULT_PATH
            REQUIRED
        )
    endif()

    set(WASM_EMBEDDED_DIR "${CMAKE_CURRENT_BINARY_DIR}/dist")
    set(WASM_EMBEDDED_JS "${WASM_EMBEDDED_DIR}/internal/wasmBinary.js")
    set(WASM_EMBEDDED_DTS "${WASM_EMBEDDED_DIR}/internal/wasmBinary.d.ts")
    set(WASM_DIST_LICENSE "${WASM_EMBEDDED_DIR}/LICENSE")
    set(WASM_DIST_PACKAGE_JSON "${WASM_EMBEDDED_DIR}/package.json")
    set(WASM_CMAKE_TSCONFIG "${CMAKE_CURRENT_BINARY_DIR}/tsconfig.cmake.json")

    configure_file(
        "${CMAKE_CURRENT_SOURCE_DIR}/LICENSE"
        "${WASM_DIST_LICENSE}"
        COPYONLY
    )

    configure_file(
        "${TS_PACKAGE_DIR}/src/internal/wasmBinary.d.ts"
        "${WASM_EMBEDDED_DTS}"
        COPYONLY
    )

    file(CONFIGURE OUTPUT "${WASM_DIST_PACKAGE_JSON}" CONTENT [=[
{
  "name": "@sss/sss-communication",
  "version": "@PROJECT_VERSION@",
  "description": "TypeScript WebTransport client for sss-communication",
  "license": "MIT",
  "type": "module",
  "sideEffects": false,
  "main": "./index.js",
  "types": "./index.d.ts",
  "exports": {
    ".": {
      "types": "./index.d.ts",
      "import": "./index.js"
    }
  }
}
]=] @ONLY)

    file(CONFIGURE OUTPUT "${WASM_CMAKE_TSCONFIG}" CONTENT [=[
{
  "extends": "@TS_PACKAGE_DIR@/tsconfig.build.json",
  "compilerOptions": {
    "rootDir": "@TS_PACKAGE_DIR@/src",
    "outDir": "@WASM_EMBEDDED_DIR@"
  },
  "include": [
    "@TS_PACKAGE_DIR@/src/**/*.ts"
  ]
}
]=] @ONLY)

    add_custom_command(
        OUTPUT "${WASM_EMBEDDED_JS}"
        COMMAND ${NODE_EXECUTABLE} -e
                "const fs=require('node:fs');fs.writeFileSync(process.argv[2],'export const embeddedWasmBase64 = \"'+fs.readFileSync(process.argv[1]).toString('base64')+'\";\\n','utf8');"
                "$<TARGET_FILE:${WASM_TARGET_NAME}>"
                "${WASM_EMBEDDED_JS}"
        DEPENDS ${WASM_TARGET_NAME}
        COMMENT "Embedding sss-communication.wasm into ${WASM_EMBEDDED_JS}"
        VERBATIM
    )

    add_custom_command(
        OUTPUT
            "${WASM_EMBEDDED_DIR}/communication.js"
            "${WASM_EMBEDDED_DIR}/communication.d.ts"
            "${WASM_EMBEDDED_DIR}/index.js"
            "${WASM_EMBEDDED_DIR}/index.d.ts"
            "${WASM_EMBEDDED_DIR}/types.js"
            "${WASM_EMBEDDED_DIR}/types.d.ts"
            "${WASM_EMBEDDED_DIR}/internal/transportSession.js"
            "${WASM_EMBEDDED_DIR}/internal/transportSession.d.ts"
            "${WASM_EMBEDDED_DIR}/internal/utilities.js"
            "${WASM_EMBEDDED_DIR}/internal/utilities.d.ts"
            "${WASM_EMBEDDED_DIR}/internal/wasmRuntime.js"
            "${WASM_EMBEDDED_DIR}/internal/wasmRuntime.d.ts"
        COMMAND ${TSC_EXECUTABLE} -p "${WASM_CMAKE_TSCONFIG}"
        DEPENDS
            "${WASM_EMBEDDED_JS}"
            "${WASM_EMBEDDED_DTS}"
            "${WASM_DIST_PACKAGE_JSON}"
            "${WASM_CMAKE_TSCONFIG}"
            "${TS_PACKAGE_DIR}/tsconfig.build.json"
            "${TS_PACKAGE_DIR}/src/communication.ts"
            "${TS_PACKAGE_DIR}/src/index.ts"
            "${TS_PACKAGE_DIR}/src/types.ts"
            "${TS_PACKAGE_DIR}/src/internal/transportSession.ts"
            "${TS_PACKAGE_DIR}/src/internal/utilities.ts"
            "${TS_PACKAGE_DIR}/src/internal/wasmRuntime.ts"
            "${TS_PACKAGE_DIR}/src/internal/wasmBinary.d.ts"
        COMMENT "Compiling TypeScript ESM module into ${WASM_EMBEDDED_DIR}"
        VERBATIM
    )

    set(WASM_TS_DIST_OUTPUTS
        "${WASM_EMBEDDED_JS}"
        "${WASM_EMBEDDED_DTS}"
        "${WASM_DIST_LICENSE}"
        "${WASM_DIST_PACKAGE_JSON}"
        "${WASM_EMBEDDED_DIR}/communication.js"
        "${WASM_EMBEDDED_DIR}/communication.d.ts"
        "${WASM_EMBEDDED_DIR}/index.js"
        "${WASM_EMBEDDED_DIR}/index.d.ts"
        "${WASM_EMBEDDED_DIR}/types.js"
        "${WASM_EMBEDDED_DIR}/types.d.ts"
        "${WASM_EMBEDDED_DIR}/internal/transportSession.js"
        "${WASM_EMBEDDED_DIR}/internal/transportSession.d.ts"
        "${WASM_EMBEDDED_DIR}/internal/utilities.js"
        "${WASM_EMBEDDED_DIR}/internal/utilities.d.ts"
        "${WASM_EMBEDDED_DIR}/internal/wasmRuntime.js"
        "${WASM_EMBEDDED_DIR}/internal/wasmRuntime.d.ts"
    )

    set(WASM_TS_PACKED_TARBALL "${CMAKE_CURRENT_BINARY_DIR}/sss-sss-communication-${PROJECT_VERSION}.tgz")
    set(WASM_TS_PACKAGE_TARBALL "${CMAKE_CURRENT_BINARY_DIR}/${PROJECT_NAME}-${PROJECT_VERSION}.tgz")
    set(WASM_NPM_CACHE_DIR "${CMAKE_CURRENT_BINARY_DIR}/.npm-cache")

    add_custom_command(
        OUTPUT "${WASM_TS_PACKAGE_TARBALL}"
        COMMAND "${NPM_EXECUTABLE}" pack
                --silent
                --cache "${WASM_NPM_CACHE_DIR}"
                --pack-destination "${CMAKE_CURRENT_BINARY_DIR}"
                "${WASM_EMBEDDED_DIR}"
        COMMAND "${CMAKE_COMMAND}" -E rename
                "${WASM_TS_PACKED_TARBALL}"
                "${WASM_TS_PACKAGE_TARBALL}"
        DEPENDS ${WASM_TS_DIST_OUTPUTS}
        COMMENT "Packing TypeScript npm package into ${WASM_TS_PACKAGE_TARBALL}"
        VERBATIM
    )

    set(WASM_TS_TARGET_DEPENDS
        ${WASM_TS_DIST_OUTPUTS}
        "${WASM_TS_PACKAGE_TARBALL}"
    )

    if (_SSS_COMMUNICATION_BUILD_TYPESCRIPT_TESTS)
        set(WASM_TESTS_OUT_DIR "${CMAKE_CURRENT_BINARY_DIR}/tests")
        set(WASM_TESTS_PACKAGE_JSON "${CMAKE_CURRENT_BINARY_DIR}/package.json")
        set(WASM_CMAKE_TESTS_TSCONFIG "${CMAKE_CURRENT_BINARY_DIR}/tsconfig.tests.cmake.json")

        file(CONFIGURE OUTPUT "${WASM_TESTS_PACKAGE_JSON}" CONTENT [=[
{
  "name": "@sss/sss-communication",
  "private": true,
  "type": "module",
  "exports": {
    ".": {
      "types": "./dist/index.d.ts",
      "import": "./dist/index.js"
    }
  }
}
]=] @ONLY)

        file(CONFIGURE OUTPUT "${WASM_CMAKE_TESTS_TSCONFIG}" CONTENT [=[
{
  "extends": "@TS_PACKAGE_DIR@/tsconfig.test.json",
  "compilerOptions": {
    "rootDir": "@TS_PACKAGE_DIR@/tests",
    "outDir": "@WASM_TESTS_OUT_DIR@",
    "typeRoots": [
      "@WASM_TS_TOOLS_DIR@/node_modules/@types",
      "@TS_PACKAGE_DIR@/node_modules/@types"
    ],
    "paths": {
      "@sss/sss-communication": [
        "@WASM_EMBEDDED_DIR@/index.d.ts"
      ]
    }
  },
  "include": [
    "@TS_PACKAGE_DIR@/tests/**/*.ts"
  ]
}
]=] @ONLY)

        set(WASM_TS_TEST_OUTPUTS
            "${WASM_TESTS_OUT_DIR}/harness.js"
            "${WASM_TESTS_OUT_DIR}/testLifecycle.js"
            "${WASM_TESTS_OUT_DIR}/testMessaging.js"
            "${WASM_TESTS_OUT_DIR}/testErrorsAndOptions.js"
        )

        add_custom_command(
            OUTPUT ${WASM_TS_TEST_OUTPUTS}
            COMMAND ${TSC_EXECUTABLE} -p "${WASM_CMAKE_TESTS_TSCONFIG}"
            DEPENDS
                ${WASM_TS_DIST_OUTPUTS}
                "${WASM_TESTS_PACKAGE_JSON}"
                "${WASM_CMAKE_TESTS_TSCONFIG}"
                "${TS_PACKAGE_DIR}/tsconfig.test.json"
                "${TS_PACKAGE_DIR}/tests/harness.ts"
                "${TS_PACKAGE_DIR}/tests/testLifecycle.ts"
                "${TS_PACKAGE_DIR}/tests/testMessaging.ts"
                "${TS_PACKAGE_DIR}/tests/testErrorsAndOptions.ts"
            COMMENT "Compiling TypeScript test suites into ${WASM_TESTS_OUT_DIR}"
            VERBATIM
        )

        list(APPEND WASM_TS_TARGET_DEPENDS
            "${WASM_TESTS_PACKAGE_JSON}"
            ${WASM_TS_TEST_OUTPUTS}
        )
    endif()

    add_custom_target(${PROJECT_NAME}_typescript ALL
        DEPENDS ${WASM_TS_TARGET_DEPENDS}
    )

    install(FILES "${WASM_TS_PACKAGE_TARBALL}"
            DESTINATION "${CMAKE_INSTALL_DATADIR}/sss/communication"
    )
elseif (_SSS_COMMUNICATION_SPAWN_TYPESCRIPT_SUBBUILD)
    message(STATUS "${PROJECT_NAME}: Building ${PROJECT_NAME} TypeScript and WebAssembly client")

    set(SSS_COMMUNICATION_TYPESCRIPT_BINARY_DIR "${CMAKE_CURRENT_BINARY_DIR}/typescript" CACHE PATH "Build directory for the TypeScript sub-build")
    set(SSS_COMMUNICATION_TYPESCRIPT_CMAKE_ARGS
        "-D_SSS_COMMUNICATION_TYPESCRIPT_SUBBUILD=ON"
        "-D_SSS_COMMUNICATION_BUILD_TYPESCRIPT_TESTS=${SSS_COMMUNICATION_BUILD_TESTS}"
        "-DSSS_COMMUNICATION_BUILD_TYPESCRIPT=ON"
        "-DSSS_COMMUNICATION_BUILD_NATIVE=OFF"
        "-DSSS_COMMUNICATION_BUILD_TESTS=OFF"
    )

    if (DEFINED CMAKE_BUILD_TYPE AND NOT "${CMAKE_BUILD_TYPE}" STREQUAL "")
        list(APPEND SSS_COMMUNICATION_TYPESCRIPT_CMAKE_ARGS "-DCMAKE_BUILD_TYPE=${CMAKE_BUILD_TYPE}")
    endif()
    if (DEFINED FETCHCONTENT_SOURCE_DIR_NANOPB AND NOT "${FETCHCONTENT_SOURCE_DIR_NANOPB}" STREQUAL "")
        list(APPEND SSS_COMMUNICATION_TYPESCRIPT_CMAKE_ARGS "-DFETCHCONTENT_SOURCE_DIR_NANOPB=${FETCHCONTENT_SOURCE_DIR_NANOPB}")
    endif()
    if (DEFINED WASI_SYSROOT AND NOT "${WASI_SYSROOT}" STREQUAL "")
        list(APPEND SSS_COMMUNICATION_TYPESCRIPT_CMAKE_ARGS "-DWASI_SYSROOT=${WASI_SYSROOT}")
    endif()

    execute_process(
        COMMAND "${CMAKE_COMMAND}"
                -G "${CMAKE_GENERATOR}"
                -S "${CMAKE_CURRENT_SOURCE_DIR}"
                -B "${SSS_COMMUNICATION_TYPESCRIPT_BINARY_DIR}"
                ${SSS_COMMUNICATION_TYPESCRIPT_CMAKE_ARGS}
        RESULT_VARIABLE SSS_COMMUNICATION_TYPESCRIPT_CONFIGURE_RESULT
    )
    if (NOT SSS_COMMUNICATION_TYPESCRIPT_CONFIGURE_RESULT EQUAL 0)
        message(FATAL_ERROR "Failed to configure TypeScript sub-build (exit code ${SSS_COMMUNICATION_TYPESCRIPT_CONFIGURE_RESULT})")
    endif()

    add_custom_target(${PROJECT_NAME}_typescript ALL
        COMMAND "${CMAKE_COMMAND}" --build "${SSS_COMMUNICATION_TYPESCRIPT_BINARY_DIR}" --parallel
        USES_TERMINAL
        COMMENT "Building TypeScript client"
    )

    install(FILES "${SSS_COMMUNICATION_TYPESCRIPT_BINARY_DIR}/${PROJECT_NAME}-${PROJECT_VERSION}.tgz"
            DESTINATION "${CMAKE_INSTALL_DATADIR}/sss/communication"
    )
endif()
