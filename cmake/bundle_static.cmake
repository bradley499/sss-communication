set(REQUIRED_ARGS
    OUTPUT_LIB
    CORE_LIB
    NANOPB_LIB
    LWS_LIB
    SSL_LIB
    CRYPTO_LIB
    LD_EXECUTABLE
    NM_EXECUTABLE
    OBJCOPY_EXECUTABLE
    AR_EXECUTABLE
    RANLIB_EXECUTABLE
)

foreach(ARG_NAME IN LISTS REQUIRED_ARGS)
    if (NOT DEFINED ${ARG_NAME} OR "${${ARG_NAME}}" STREQUAL "")
        message(FATAL_ERROR "bundle_static.cmake: missing required argument ${ARG_NAME}")
    endif()
endforeach()

set(BUNDLED_OBJ "${OUTPUT_LIB}.bundled.o")
set(LOCALIZED_OBJ "${OUTPUT_LIB}.localized.o")
set(LOCALIZE_FILE "${OUTPUT_LIB}.localize_symbols.txt")

execute_process(
    COMMAND "${LD_EXECUTABLE}" -r -o "${BUNDLED_OBJ}"
            --whole-archive "${OUTPUT_LIB}" --no-whole-archive
            --start-group
                "${CORE_LIB}"
                "${NANOPB_LIB}"
                "${LWS_LIB}"
                "${SSL_LIB}"
                "${CRYPTO_LIB}"
            --end-group
    RESULT_VARIABLE LD_RESULT
    ERROR_VARIABLE LD_ERROR
)
if (NOT LD_RESULT EQUAL 0)
    message(FATAL_ERROR "bundle_static.cmake: ld -r failed (exit code ${LD_RESULT}):\n${LD_ERROR}")
endif()

execute_process(
    COMMAND "${NM_EXECUTABLE}" -g --defined-only "${BUNDLED_OBJ}"
    RESULT_VARIABLE NM_RESULT
    OUTPUT_VARIABLE NM_OUTPUT
    ERROR_VARIABLE NM_ERROR
)
if (NOT NM_RESULT EQUAL 0)
    message(FATAL_ERROR "bundle_static.cmake: nm failed (exit code ${NM_RESULT}):\n${NM_ERROR}")
endif()

string(REPLACE "\n" ";" NM_LINES "${NM_OUTPUT}")
set(SYMBOLS_TO_LOCALIZE "")
foreach(LINE IN LISTS NM_LINES)
    if (LINE MATCHES "^[0-9a-fA-F]+ ([TDBRCGS]) ([^ \t\r\n]+)$")
        set(SYMBOL_NAME "${CMAKE_MATCH_2}")
        if (NOT SYMBOL_NAME MATCHES "^_ZNK?3sss13communication13Communication")
            string(APPEND SYMBOLS_TO_LOCALIZE "${SYMBOL_NAME}\n")
        endif()
    endif()
endforeach()

file(WRITE "${LOCALIZE_FILE}" "${SYMBOLS_TO_LOCALIZE}")

execute_process(
    COMMAND "${OBJCOPY_EXECUTABLE}"
            "--localize-symbols=${LOCALIZE_FILE}"
            "${BUNDLED_OBJ}"
            "${LOCALIZED_OBJ}"
    RESULT_VARIABLE OBJCOPY_RESULT
    ERROR_VARIABLE OBJCOPY_ERROR
)
if (NOT OBJCOPY_RESULT EQUAL 0)
    message(FATAL_ERROR "bundle_static.cmake: objcopy failed (exit code ${OBJCOPY_RESULT}):\n${OBJCOPY_ERROR}")
endif()

file(REMOVE "${OUTPUT_LIB}")

execute_process(
    COMMAND "${AR_EXECUTABLE}" rcs "${OUTPUT_LIB}" "${LOCALIZED_OBJ}"
    RESULT_VARIABLE AR_RESULT
    ERROR_VARIABLE AR_ERROR
)
if (NOT AR_RESULT EQUAL 0)
    message(FATAL_ERROR "bundle_static.cmake: ar failed (exit code ${AR_RESULT}):\n${AR_ERROR}")
endif()

execute_process(
    COMMAND "${RANLIB_EXECUTABLE}" "${OUTPUT_LIB}"
    RESULT_VARIABLE RANLIB_RESULT
    ERROR_VARIABLE RANLIB_ERROR
)
if (NOT RANLIB_RESULT EQUAL 0)
    message(FATAL_ERROR "bundle_static.cmake: ranlib failed (exit code ${RANLIB_RESULT}):\n${RANLIB_ERROR}")
endif()

file(REMOVE "${BUNDLED_OBJ}" "${LOCALIZED_OBJ}" "${LOCALIZE_FILE}")
