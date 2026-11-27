#pragma once
#include <cstdint>
#include <optional>
#include <limits>

// Standalone reader-side candidate. No engine hook is installed by this header.
namespace rsigma::experimental {
enum class Transform { IdentityMicros, Hour, Day, Unsupported };
struct Summary {
    bool data_manifest;
    bool matching_spec_and_field;
    bool contains_null;
    Transform transform;
    std::optional<std::int64_t> lower;
    std::optional<std::int64_t> upper;
};
constexpr std::int64_t floorDivide(std::int64_t value, std::int64_t unit) {
    return value / unit - (value % unit < 0 ? 1 : 0);
}
// True only proves exclusion for an already-bound nonnullable timestamp source
// predicate [begin,end). Missing/unsupported/evolved metadata retains candidates.
constexpr bool canPrune(const Summary & s, std::int64_t begin, std::int64_t end) {
    if (begin >= end || !s.data_manifest || !s.matching_spec_and_field
        || s.contains_null || !s.lower || !s.upper || *s.lower > *s.upper)
        return false;
    std::int64_t unit = 0;
    switch (s.transform) {
        case Transform::IdentityMicros: unit = 1; break;
        case Transform::Hour: unit = 3600000000LL; break;
        case Transform::Day: unit = 86400000000LL; break;
        case Transform::Unsupported: return false;
    }
    if (s.transform != Transform::IdentityMicros
        && (*s.lower < std::numeric_limits<std::int32_t>::min()
            || *s.upper > std::numeric_limits<std::int32_t>::max()))
        return false;
    // end-1 cannot underflow: the interval is nonempty and begin is representable.
    return *s.upper < floorDivide(begin, unit) || *s.lower > floorDivide(end-1, unit);
}
}
