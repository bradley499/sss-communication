include(FetchContent)

# BoringSSL Acquisition via FetchContent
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

find_package(Threads REQUIRED)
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
