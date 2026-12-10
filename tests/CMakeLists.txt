include_directories(
    ${CMAKE_CURRENT_BINARY_DIR}
    ${CMAKE_CURRENT_SOURCE_DIR}
)

add_executable(run_tests
    test_main.cpp

    http_router_matching_test.cpp
    http_uri_parser_test.cpp
    path_normalize_test.cpp
)

target_link_libraries(run_tests
    PRIVATE
        gtest
        gtest_main

        httpd
)

include(GoogleTest)
gtest_discover_tests(run_tests)

if(ENABLE_WAL)
    add_executable(wal_tests
        test_main.cpp

        wal_record_codec_test.cpp
        wal_segment_test.cpp
        wal_core_test.cpp
        wal_group_commit_test.cpp
    )

    target_compile_options(wal_tests PRIVATE
        -Wall
        -Wextra
        -Werror
    )

    target_link_libraries(wal_tests
        PRIVATE
            gtest
            gtest_main

            wal
    )

    gtest_discover_tests(wal_tests)
endif()

if(ENABLE_PROCESS)
    add_executable(process_tests
        test_main.cpp

        process_io_test.cpp
        process_lifecycle_test.cpp
    )

    target_compile_options(process_tests PRIVATE
        -Wall
        -Wextra
        -Werror
    )

    target_link_libraries(process_tests
        PRIVATE
            gtest
            gtest_main

            process
    )

    gtest_discover_tests(process_tests)
endif()
