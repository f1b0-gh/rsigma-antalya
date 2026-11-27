#include "TimeSummary.h"
#include <array>
#include <cstdint>
#include <limits>
#include <iostream>
#include <stdexcept>
using rsigma::experimental::Summary;
using rsigma::experimental::Transform;
using rsigma::experimental::canPrune;
int main() {
    auto require = [](bool ok) { if (!ok) throw std::runtime_error("manifest summary mismatch"); };
    const auto minimum = std::numeric_limits<std::int64_t>::min();
    const auto maximum = std::numeric_limits<std::int64_t>::max();
    for (auto transform : {Transform::IdentityMicros,Transform::Hour,Transform::Day}) {
        const std::int64_t unit = transform==Transform::Day ? 86400000000LL : transform==Transform::Hour ? 3600000000LL : 1;
        for (std::int64_t a=-5;a<=5;++a) for (std::int64_t b=a;b<=5;++b) {
            Summary s{true,true,false,transform,a,b};
            for (std::int64_t p=-6;p<=6;++p) for (std::int64_t q=p+1;q<=7;++q) {
                auto begin=p*unit+1, end=q*unit;
                if (begin>=end) continue;
                // Independent interval-overlap oracle in source microseconds.
                const bool overlap = begin < (b+1)*unit && end > a*unit;
                require(canPrune(s,begin,end)==!overlap);
            }
        }
        Summary all{true,true,false,transform,minimum,maximum};
        require(!canPrune(all,minimum,maximum));
        Summary empty{true,true,false,transform,std::nullopt,0};
        require(!canPrune(empty,1,2));
        Summary invalid{true,true,false,transform,1,-1};
        require(!canPrune(invalid,1,2));
        Summary deleted{false,true,false,transform,-3,-2};
        require(!canPrune(deleted,0,1));
        deleted.data_manifest=true; deleted.contains_null=true;
        require(!canPrune(deleted,0,1));
        deleted.contains_null=false; deleted.matching_spec_and_field=false;
        require(!canPrune(deleted,0,1));
    }
    for (auto transform : {Transform::Hour, Transform::Day}) {
        for (auto bound : {minimum, maximum, std::int64_t{2147483648LL}, std::int64_t{-2147483649LL}}) {
            Summary malformed{true,true,false,transform,bound,bound};
            require(!canPrune(malformed,0,1));
        }
    }
    std::cout << "manifest summary boundary/exhaustive controls passed\n";
}
