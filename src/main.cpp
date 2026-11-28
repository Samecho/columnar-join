#include <arrow/api.h>
#include <parquet/arrow/reader.h>

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <map>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace {
namespace fs = std::filesystem;
using Clock = std::chrono::steady_clock;

void check(arrow::Status status) {
    if (!status.ok()) {
        throw std::runtime_error(status.ToString());
    }
}

template <class T>
T unwrap(arrow::Result<T> result) {
    check(result.status());
    return std::move(result).ValueOrDie();
}

using Row = std::array<int64_t, 3>;  // key, payload, and payload validity
using Columns = std::vector<std::pair<std::string, arrow::Type::type>>;

constexpr int partitions = 16;
constexpr int64_t batch_size = 8192;

const Columns dimension_columns{{"key", arrow::Type::INT64}, {"grp", arrow::Type::INT64}};
const Columns fact_columns{{"key", arrow::Type::INT64}, {"amount", arrow::Type::INT64}, {"accepted", arrow::Type::BOOL}};

class Scan {
public:
    Scan(const fs::path& path, const Columns& expected) {
        parquet::arrow::FileReaderBuilder builder;
        check(builder.OpenFile(path.string(), false));
        reader = unwrap(builder.Build());
        reader->set_batch_size(batch_size);
        std::shared_ptr<arrow::Schema> schema;
        check(reader->GetSchema(&schema));
        if (schema->num_fields() != static_cast<int>(expected.size())) {
            throw std::runtime_error("wrong number of columns in " + path.string());
        }
        for (int i = 0; i < schema->num_fields(); ++i) {
            const auto& [name, type] = expected[i];
            if (schema->field(i)->name() != name || schema->field(i)->type()->id() != type) {
                throw std::runtime_error("unexpected column in " + path.string() + ": " + name);
            }
        }
    }

    int64_t rows() const {
        return reader->parquet_reader()->metadata()->num_rows();
    }

    template <class Emit>
    void visit(bool scalar, bool fact, Emit emit) {
        auto stream = unwrap(reader->GetRecordBatchReader());
        for (auto batch = unwrap(stream->Next()); batch; batch = unwrap(stream->Next())) {
            if (scalar) {
                visit_scalars(*batch, fact, emit);
            } else {
                visit_arrays(*batch, fact, emit);
            }
        }
    }

private:
    std::unique_ptr<parquet::arrow::FileReader> reader;

    template <class Emit>
    static void visit_scalars(arrow::RecordBatch& batch, bool fact, Emit& emit) {
        for (int64_t i = 0; i < batch.num_rows(); ++i) {
            if (fact) {
                auto keep = unwrap(batch.column(2)->GetScalar(i));
                if (!keep->is_valid || !static_cast<arrow::BooleanScalar&>(*keep).value) {
                    continue;
                }
            }
            auto key = unwrap(batch.column(0)->GetScalar(i));
            if (key->is_valid) {
                auto payload = unwrap(batch.column(1)->GetScalar(i));
                emit(Row{static_cast<arrow::Int64Scalar&>(*key).value,
                         payload->is_valid ? static_cast<arrow::Int64Scalar&>(*payload).value : 0,
                         payload->is_valid});
            }
        }
    }

    template <class Emit>
    static void visit_arrays(arrow::RecordBatch& batch, bool fact, Emit& emit) {
        const auto& keys = static_cast<const arrow::Int64Array&>(*batch.column(0));
        const auto& payload = static_cast<const arrow::Int64Array&>(*batch.column(1));
        const auto* keep = fact ? static_cast<const arrow::BooleanArray*>(batch.column(2).get()) : nullptr;
        for (int64_t i = 0; i < batch.num_rows(); ++i) {
            if (keys.IsNull(i) || (keep && (keep->IsNull(i) || !keep->Value(i)))) {
                continue;
            }
            bool valid = payload.IsValid(i);
            emit(Row{keys.Value(i), valid ? payload.Value(i) : 0, valid});
        }
    }
};

uint64_t hash_key(int64_t key) {
    auto value = static_cast<uint64_t>(key);
    value = (value ^ (value >> 30)) * UINT64_C(0xbf58476d1ce4e5b9);
    value = (value ^ (value >> 27)) * UINT64_C(0x94d049bb133111eb);
    return value ^ (value >> 31);
}

struct Cell {
    Row row;
    int32_t next;
};

class Index {
public:
    static constexpr size_t bytes_per_row = sizeof(Cell) + sizeof(int32_t);

    explicit Index(size_t capacity)
        : cells(capacity), heads(capacity, -1) {}

    bool full() const { return used == cells.size(); }
    bool empty() const { return used == 0; }
    size_t allocated_bytes() const {
        return cells.capacity() * sizeof(Cell) + heads.capacity() * sizeof(int32_t);
    }

    void reset() {
        used = 0;
        std::fill(heads.begin(), heads.end(), -1);
    }

    void add(const Row& row) {
        if (full()) {
            throw std::runtime_error("join build index is full");
        }
        auto bucket = hash_key(row[0]) % heads.size();
        cells[used] = {row, heads[bucket]};
        heads[bucket] = static_cast<int32_t>(used++);
    }

    template <class Match>
    void find(int64_t key, Match match) const {
        for (int32_t i = heads[hash_key(key) % heads.size()]; i >= 0; i = cells[i].next) {
            if (cells[i].row[0] == key) {
                match(cells[i].row);
            }
        }
    }

private:
    std::vector<Cell> cells;
    std::vector<int32_t> heads;
    size_t used = 0;
};

struct Aggregate {
    uint64_t rows = 0;
    uint64_t valued = 0;
    int64_t cents = 0;
};

using Groups = std::map<std::optional<int64_t>, Aggregate>;

void add_matches(const Index& index, const Row& probe, Groups& groups) {
    index.find(probe[0], [&](const Row& build) {
        auto group = build[2] ? std::optional(build[1]) : std::nullopt;
        auto& total = groups[group];
        ++total.rows;
        if (probe[2]) {
            int64_t sum;
            if (__builtin_add_overflow(total.cents, probe[1], &sum)) {
                throw std::runtime_error("group sum exceeds int64");
            }
            total.cents = sum;
            ++total.valued;
        }
    });
}

class Spill {
public:
    Spill() {
        auto pattern = (fs::temp_directory_path() / "columnar-join-XXXXXX").string();
        if (!mkdtemp(pattern.data())) {
            throw std::runtime_error("could not make spill directory");
        }
        dir = pattern;
    }

    ~Spill() {
        std::error_code error;
        fs::remove_all(dir, error);
    }

    Spill(const Spill&) = delete;
    Spill& operator=(const Spill&) = delete;

    fs::path path(bool facts, int partition) const {
        return dir / (std::string(facts ? "probe-" : "build-") + std::to_string(partition));
    }

    uint64_t write(Scan& scan, bool facts) {
        std::array<std::ofstream, partitions> streams;
        for (int i = 0; i < partitions; ++i) {
            streams[i].exceptions(std::ios::badbit | std::ios::failbit);
            streams[i].open(path(facts, i), std::ios::binary);
        }
        uint64_t written = 0;
        scan.visit(false, facts, [&](const Row& row) {
            auto& output = streams[hash_key(row[0]) % partitions];
            output.write(reinterpret_cast<const char*>(row.data()), sizeof(row));
            written += sizeof(row);
        });
        for (auto& stream : streams) {
            stream.close();
        }
        return written;
    }

private:
    fs::path dir;
};

std::ifstream open_rows(const fs::path& path) {
    std::ifstream input(path, std::ios::binary);
    if (!input) {
        throw std::runtime_error("could not read " + path.string());
    }
    return input;
}

bool next_row(std::ifstream& input, Row& row) {
    if (input.read(reinterpret_cast<char*>(row.data()), sizeof(row))) {
        return true;
    }
    if (!input.eof() || input.gcount() != 0) {
        throw std::runtime_error("truncated or unreadable spill row");
    }
    return false;
}

struct SpillStats {
    uint64_t written = 0;
    uint64_t probe_passes = 0;
};

SpillStats join_spilled(Scan& dimension, Scan& facts, Index& index, Groups& groups) {
    Spill spill;
    SpillStats stats;
    stats.written = spill.write(dimension, false) + spill.write(facts, true);
    Row row;
    for (int i = 0; i < partitions; ++i) {
        auto build = open_rows(spill.path(false, i));
        while (true) {
            index.reset();
            while (!index.full() && next_row(build, row)) {
                index.add(row);
            }
            if (index.empty()) {
                break;
            }
            ++stats.probe_passes;
            auto probe = open_rows(spill.path(true, i));
            while (next_row(probe, row)) {
                add_matches(index, row, groups);
            }
        }
    }
    return stats;
}

size_t number(std::string_view text) {
    size_t value;
    auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
    if (error != std::errc() || end != text.data() + text.size()) {
        throw std::invalid_argument("invalid byte budget");
    }
    return value;
}

uint64_t peak_rss_kib() {
    std::ifstream status("/proc/self/status");
    for (std::string line; std::getline(status, line); ) {
        if (line.starts_with("VmHWM:")) {
            return std::stoull(line.substr(6));
        }
    }
    throw std::runtime_error("could not measure peak RSS");
}

void print(const Groups& groups) {
    std::cout << "grp,count_all,count_amount,sum_amount\n";
    for (const auto& [group, count] : groups) {
        if (group) {
            std::cout << *group;
        }
        std::cout << ',' << count.rows << ',' << count.valued << ',';
        if (count.valued) {
            std::cout << count.cents;
        }
        std::cout << '\n';
    }
}

int run(int argc, char** argv) {
    if (argc < 4) {
        throw std::invalid_argument("usage: columnar row|batch|spill DIMENSION.parquet FACT.parquet [BUDGET_BYTES]");
    }
    std::string_view mode = argv[1];
    bool scalar = mode == "row";
    bool spill = mode == "spill";
    if ((!scalar && !spill && mode != "batch") || argc != (spill ? 5 : 4)) {
        throw std::invalid_argument("row and batch take two paths; spill also takes a byte budget");
    }
    size_t budget = spill ? number(argv[4]) : std::numeric_limits<size_t>::max();
    auto started = Clock::now();
    Scan dim(argv[2], dimension_columns);
    Scan fact(argv[3], fact_columns);
    auto capacity = std::min(static_cast<size_t>(std::max<int64_t>(1, dim.rows())), budget / Index::bytes_per_row);
    if (capacity == 0 || capacity > std::numeric_limits<int32_t>::max()) {
        throw std::runtime_error("join index capacity is outside its supported range");
    }
    Index index(capacity);
    if (index.allocated_bytes() > budget) {
        throw std::runtime_error("join index exceeds the configured budget");
    }
    Groups groups;
    SpillStats stats;
    if (spill) {
        stats = join_spilled(dim, fact, index, groups);
    } else {
        dim.visit(scalar, false, [&](const Row& row) { index.add(row); });
        fact.visit(scalar, true, [&](const Row& row) { add_matches(index, row, groups); });
    }
    auto ms = std::chrono::duration<double, std::milli>(Clock::now() - started).count();
    std::cerr << "{\"elapsed_ms\":" << ms << ",\"peak_rss_kib\":" << peak_rss_kib()
              << ",\"index_bytes\":" << index.allocated_bytes() << ",\"spill_bytes\":" << stats.written
              << ",\"probe_passes\":" << stats.probe_passes << "}\n";
    print(groups);
    return 0;
}
}  // namespace

int main(int argc, char** argv) {
    try {
        return run(argc, argv);
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
