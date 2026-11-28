cmake_minimum_required(VERSION 3.20)
project(ColumnarJoin LANGUAGES CXX)
find_package(Python3 REQUIRED COMPONENTS Interpreter)
execute_process(
  COMMAND ${Python3_EXECUTABLE} -c "from pathlib import Path; import pyarrow as p; d = Path(p.get_library_dirs()[0]); print(p.get_include()); print(next(d.glob('libarrow.so.*'))); print(next(d.glob('libparquet.so.*')))"
  OUTPUT_VARIABLE ARROW_FILES OUTPUT_STRIP_TRAILING_WHITESPACE COMMAND_ERROR_IS_FATAL ANY)
string(REPLACE "\n" ";" ARROW_FILES "${ARROW_FILES}")
list(GET ARROW_FILES 0 ARROW_INCLUDE)
list(GET ARROW_FILES 1 ARROW_LIB)
list(GET ARROW_FILES 2 PARQUET_LIB)
add_executable(columnar src/main.cpp)
target_compile_features(columnar PRIVATE cxx_std_20)
target_include_directories(columnar SYSTEM PRIVATE "${ARROW_INCLUDE}")
target_link_libraries(columnar PRIVATE "${PARQUET_LIB}" "${ARROW_LIB}")
target_compile_options(columnar PRIVATE -Wall -Wextra)
enable_testing()
add_test(NAME reconcile COMMAND ${Python3_EXECUTABLE}
  "${CMAKE_SOURCE_DIR}/test/reconcile.py" $<TARGET_FILE:columnar> "${CMAKE_SOURCE_DIR}/out")
