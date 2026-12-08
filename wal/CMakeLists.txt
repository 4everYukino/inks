include_directories(
    ${CMAKE_CURRENT_BINARY_DIR}
    ${CMAKE_CURRENT_SOURCE_DIR}
)

find_package(Threads REQUIRED)

add_library(wal SHARED
    wal_record_codec.cpp
    wal_segment.cpp
    wal_segment_scanner.cpp
    wal_core.cpp
    wal_group_commit.cpp
)

target_compile_options(wal PRIVATE
    -fno-exceptions
    -Wall
    -Wextra
    -Werror
)

target_link_libraries(wal PUBLIC Threads::Threads)

set_target_properties(wal PROPERTIES
    INSTALL_RPATH "$ORIGIN"
)

install(TARGETS wal
    RUNTIME DESTINATION "${PRODUCT_INSTALL_ROOT}" COMPONENT Runtime
    LIBRARY DESTINATION "${PRODUCT_INSTALL_ROOT}" COMPONENT Runtime
    ARCHIVE DESTINATION "${PRODUCT_INSTALL_ROOT}" COMPONENT Runtime
)
