cmake_minimum_required(VERSION 3.20)
project(exsim_feed_handler LANGUAGES CXX)

# The exchange's feed subscriber, built on the order-level books and ITCH
# parser of itch_feed_handler (github.com/Tharun-Maheswararao/itch_feed_handler).
# Only its headers are used, unchanged. Point FH_SOURCE_DIR at a local
# checkout to build against it; otherwise the pinned commit is fetched.

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()

set(FH_SOURCE_DIR "" CACHE PATH "Local itch_feed_handler checkout (empty: fetch FH_GIT_TAG)")
set(FH_GIT_TAG 6f35df77c67da4cf38357dd1f60ae6336108a92f CACHE STRING "itch_feed_handler commit")

if(FH_SOURCE_DIR)
  set(FH_INCLUDE "${FH_SOURCE_DIR}/include")
else()
  include(FetchContent)
  FetchContent_Declare(itch_feed_handler
    GIT_REPOSITORY https://github.com/Tharun-Maheswararao/itch_feed_handler.git
    GIT_TAG ${FH_GIT_TAG}
    SOURCE_SUBDIR headers-only)  # no CMakeLists.txt there: fetch, but do not build that project
  FetchContent_MakeAvailable(itch_feed_handler)
  set(FH_INCLUDE "${itch_feed_handler_SOURCE_DIR}/include")
endif()
if(NOT EXISTS "${FH_INCLUDE}/fh/book/fifo_book.hpp")
  message(FATAL_ERROR "itch_feed_handler headers not found under ${FH_INCLUDE}")
endif()

add_library(exsim_feed INTERFACE)
target_include_directories(exsim_feed INTERFACE src)
target_include_directories(exsim_feed SYSTEM INTERFACE "${FH_INCLUDE}")
target_compile_options(exsim_feed INTERFACE -Wall -Wextra -Wpedantic)
if(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
  target_compile_options(exsim_feed INTERFACE -Wno-gnu-anonymous-struct)
endif()

add_executable(exsim_subscriber src/exsim_subscriber.cpp)
target_link_libraries(exsim_subscriber PRIVATE exsim_feed)

enable_testing()
add_executable(test_feed tests/test_feed.cpp)
target_link_libraries(test_feed PRIVATE exsim_feed)
add_test(NAME test_feed COMMAND test_feed)
