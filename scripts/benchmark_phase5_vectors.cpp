// Build: c++ -O3 -std=c++20 -pthread scripts/benchmark_phase5_vectors.cpp -o /tmp/relaydb-vectors
#include <algorithm>
#include <array>
#include <bit>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <numeric>
#include <random>
#include <string_view>
#include <thread>
#include <vector>

#if defined(__aarch64__) && defined(__ARM_NEON)
#include <arm_neon.h>
#endif

namespace {
constexpr int rows = 1024;
constexpr int queries = 96;
constexpr int k = 10;
constexpr int clusters = 32;
using Clock = std::chrono::steady_clock;
using Index = std::array<int, k>;

enum class Format { Float32, Float16, Int8, Binary, Neon };

struct Result {
    Index ids;
    double micros;
};

template<typename T, typename U>
double dot(const T* a, const U* b, int dimensions) {
    double sum = 0;
    for (int i = 0; i < dimensions; ++i) {
        sum += static_cast<double>(a[i]) * static_cast<double>(b[i]);
    }
    return sum;
}

#if defined(__aarch64__) && defined(__ARM_NEON)
float neon(const float* a, const float* b, int dimensions) {
    float32x4_t total = vdupq_n_f32(0);
    for (int i = 0; i < dimensions; i += 4) {
        total = vfmaq_f32(total, vld1q_f32(a + i), vld1q_f32(b + i));
    }
    return vaddvq_f32(total);
}
#endif

struct Corpus {
    int dimensions;
    std::vector<float> source;
    std::vector<float> query;
    std::vector<_Float16> half;
    std::vector<int8_t> integer;
    std::vector<uint64_t> binary;
    std::vector<uint64_t> query_binary;
    std::vector<double> norms;
    std::vector<double> half_norms;
    std::vector<double> integer_norms;
    std::vector<double> query_norms;

    explicit Corpus(int dim)
        : dimensions(dim), source(rows * dim), query(queries * dim),
          half(rows * dim), integer(rows * dim), binary(rows * dim / 64),
          query_binary(queries * dim / 64), norms(rows), half_norms(rows),
          integer_norms(rows), query_norms(queries) {
        std::mt19937 random(7108 + dim);
        std::normal_distribution<float> normal;
        std::vector<float> centers(clusters * dim);
        for (auto& x : centers) {
            x = normal(random);
        }
        auto fill = [&](std::vector<float>& vectors, int count, float noise) {
            for (int r = 0; r < count; ++r) {
                for (int d = 0; d < dim; ++d) {
                    vectors[r * dim + d] = centers[(r % clusters) * dim + d] + noise * normal(random);
                }
            }
        };
        fill(source, rows, 0.85f);
        fill(query, queries, 0.65f);
        for (int r = 0; r < rows; ++r) {
            const auto offset = r * dim;
            float peak = 0;
            for (int d = 0; d < dim; ++d) {
                peak = std::max(peak, std::abs(source[offset + d]));
            }
            for (int d = 0; d < dim; ++d) {
                const int i = offset + d;
                half[i] = static_cast<_Float16>(source[i]);
                integer[i] = static_cast<int8_t>(std::round(source[i] * 127 / peak));
                binary[i / 64] |= static_cast<uint64_t>(source[i] >= 0) << (i % 64);
            }
            norms[r] = inverse_norm(source.data() + offset);
            half_norms[r] = inverse_norm(half.data() + offset);
            integer_norms[r] = inverse_norm(integer.data() + offset);
        }
        for (int i = 0; i < queries * dim; ++i) {
            query_binary[i / 64] |= static_cast<uint64_t>(query[i] >= 0) << (i % 64);
        }
        for (int q = 0; q < queries; ++q) {
            query_norms[q] = inverse_norm(query.data() + q * dim);
        }
    }

    template<typename T>
    double inverse_norm(const T* values) const {
        return 1.0 / std::sqrt(dot(values, values, dimensions));
    }

    double similarity(Format format, int r, int q) const {
        const auto dim = dimensions;
        const float* target = query.data() + q * dim;
        switch (format) {
            case Format::Float32:
                return dot(source.data() + r * dim, target, dim) * norms[r] * query_norms[q];
            case Format::Float16:
                return dot(half.data() + r * dim, target, dim) * half_norms[r] * query_norms[q];
            case Format::Int8:
                return dot(integer.data() + r * dim, target, dim) * integer_norms[r] * query_norms[q];
            case Format::Binary: {
                int hamming = 0;
                for (int d = 0; d < dim / 64; ++d) {
                    hamming += std::popcount(binary[r * dim / 64 + d] ^ query_binary[q * dim / 64 + d]);
                }
                return -hamming;
            }
            case Format::Neon:
#if defined(__aarch64__) && defined(__ARM_NEON)
                return neon(source.data() + r * dim, target, dim) * norms[r] * query_norms[q];
#else
                std::terminate();
#endif
        }
        std::terminate();
    }

    Result search(Format format, int q, bool filtered) const {
        const auto start = Clock::now();
        std::array<std::pair<double, int>, rows> scores;
        int candidates = 0;
        for (int r = 0; r < rows; ++r) {
            // A fixed 25% selectivity, independent of the cluster label.
            if (!filtered || (r / clusters) % 4 == q % 4) {
                scores[candidates++] = {-similarity(format, r, q), r};
            }
        }
        std::partial_sort(scores.begin(), scores.begin() + k, scores.begin() + candidates);
        Index ids;
        for (int i = 0; i < k; ++i) {
            ids[i] = scores[i].second;
        }
        return {ids, std::chrono::duration<double, std::micro>(Clock::now() - start).count()};
    }
};

void measure(const Corpus& corpus, Format format, std::string_view label, bool filtered,
             int workers, std::vector<uint64_t>* scrub, const std::array<Index, queries>& reference) {
    std::array<Result, queries> results;
    auto run = [&](int worker) {
        for (int q = worker; q < queries; q += workers) {
            if (scrub != nullptr) {
                // Approximate cache eviction without including the scrub in query timing.
                for (size_t cache_line = 0; cache_line < scrub->size(); cache_line += 8) {
                    (*scrub)[cache_line] += q + cache_line;
                }
                [[maybe_unused]] volatile uint64_t observed = (*scrub)[q * 8];
            }
            results[q] = corpus.search(format, q, filtered);
        }
    };
    for (int q = 0; q < queries; ++q) {
        results[q] = corpus.search(format, q, filtered);
    }
    const auto start = Clock::now();
    if (workers == 1) {
        run(0);
    } else {
        std::vector<std::jthread> pool;
        for (int worker = 0; worker < workers; ++worker) {
            pool.emplace_back(run, worker);
        }
    }
    const double seconds = std::chrono::duration<double>(Clock::now() - start).count();
    std::array<double, queries> durations;
    int found = 0;
    for (int q = 0; q < queries; ++q) {
        durations[q] = results[q].micros;
        for (const int id : results[q].ids) {
            found += std::find(reference[q].begin(), reference[q].end(), id) != reference[q].end();
        }
    }
    std::sort(durations.begin(), durations.end());
    int bytes_per_row = corpus.dimensions * sizeof(float) + sizeof(double);
    if (format == Format::Float16) {
        bytes_per_row = corpus.dimensions * sizeof(_Float16) + sizeof(double);
    } else if (format == Format::Int8) {
        bytes_per_row = corpus.dimensions * sizeof(int8_t) + sizeof(double);
    } else if (format == Format::Binary) {
        bytes_per_row = corpus.dimensions / 8;
    }
    std::cout << corpus.dimensions << ',' << label << ',' << (filtered ? 25 : 100) << ','
              << workers << ',' << (scrub ? "scrub" : "warm") << ',' << bytes_per_row * rows
              << ',' << static_cast<double>(found) / (queries * k)
              << ',' << durations[(queries + 1) / 2 - 1] << ',' << durations[(queries * 95 + 99) / 100 - 1]
              << ',' << durations[(queries * 99 + 99) / 100 - 1]
              << ',' << queries / seconds << '\n';
}
}

int main() {
    std::cout << std::fixed << std::setprecision(3)
              << "dimensions,format,candidates_pct,workers,cache,corpus_bytes,recall_at_10,p50_us,p95_us,p99_us,total_qps\n";
    std::vector<uint64_t> scrub(16 * 1024 * 1024 / sizeof(uint64_t));
    std::vector<std::pair<Format, std::string_view>> formats{
        {Format::Float32, "float32"}, {Format::Float16, "float16"},
        {Format::Int8, "int8"}, {Format::Binary, "binary"},
    };
#if defined(__aarch64__) && defined(__ARM_NEON)
    formats.emplace_back(Format::Neon, "float32_neon");
#endif
    for (const int dimensions : {64, 256, 512}) {
        const Corpus corpus(dimensions);
        for (const bool filtered : {false, true}) {
            std::array<Index, queries> reference;
            for (int q = 0; q < queries; ++q) {
                reference[q] = corpus.search(Format::Float32, q, filtered).ids;
            }
            for (const auto& [format, label] : formats) {
                measure(corpus, format, label, filtered, 1, nullptr, reference);
                measure(corpus, format, label, filtered, 4, nullptr, reference);
                if (!filtered) {
                    measure(corpus, format, label, false, 1, &scrub, reference);
                }
            }
        }
    }
}
