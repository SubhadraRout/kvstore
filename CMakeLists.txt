cmake_minimum_required(VERSION 3.16)
project(kvstore CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

find_package(Threads REQUIRED)
add_compile_options(-Wall -Wextra)

add_library(kvcore STATIC
  src/config.cpp
  src/hash.cpp
  src/hash_ring.cpp
  src/crc32.cpp
  src/protocol.cpp
  src/storage.cpp
  src/failure_detector.cpp
  src/coordinator.cpp
  src/node_server.cpp
)
target_include_directories(kvcore PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/src)
target_link_libraries(kvcore PUBLIC Threads::Threads)

add_executable(kvnode src/main.cpp)
target_link_libraries(kvnode PRIVATE kvcore)

add_executable(kv_cli client/kv_cli.cpp)
target_include_directories(kv_cli PRIVATE src)
target_link_libraries(kv_cli PRIVATE kvcore)

add_executable(load_gen bench/load_gen.cpp)
target_include_directories(load_gen PRIVATE src)
target_link_libraries(load_gen PRIVATE kvcore)

add_executable(ring_stats bench/ring_stats.cpp)
target_link_libraries(ring_stats PRIVATE kvcore)

option(KVSTORE_BUILD_TESTS "Build unit tests" ON)
if(KVSTORE_BUILD_TESTS)
  include(FetchContent)
  FetchContent_Declare(googletest
    GIT_REPOSITORY https://github.com/google/googletest.git
    GIT_TAG v1.14.0
    GIT_SHALLOW TRUE)
  set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
  FetchContent_MakeAvailable(googletest)

  enable_testing()
  foreach(t hash_ring_test storage_test coordinator_test)
    add_executable(${t} tests/${t}.cpp)
    target_link_libraries(${t} PRIVATE kvcore GTest::gtest GTest::gtest_main)
    add_test(NAME ${t} COMMAND ${t})
  endforeach()
endif()
