#pragma once
// Congestion Fabric -- measurement model.
// Every observation carries provenance. DERIVED / SYNTHETIC / ESTIMATED evidence
// must never be presented as a physical MEASURED value.
#include "congestion_fabric/enums.hpp"
#include "congestion_fabric/types.hpp"
#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <string>

namespace congfabric {

// A single typed observation.
struct Measurement {
  MeasurementKind kind{MeasurementKind::UNKNOWN};
  double value{0.0};
  MeasurementProvenance provenance{MeasurementProvenance::UNKNOWN};
  MeasurementGeneration generation;
  std::uint64_t timestamp_ms{0};
  double confidence{1.0};

  bool is_physical() const noexcept {
    return provenance == MeasurementProvenance::MEASURED;
  }
  // Only a balance (deficit, backlog growth) can be negative; a load, a latency,
  // a depth or a rate cannot.
  bool valid() const noexcept {
    if (!measurement_kind_valid(static_cast<std::uint8_t>(kind)) ||
        !provenance_valid(static_cast<std::uint8_t>(provenance)))
      return false;
    const bool signed_kind = kind == MeasurementKind::SERVICE_DEFICIT ||
                             kind == MeasurementKind::BACKLOG_GROWTH_RATE;
    return std::isfinite(value) && (signed_kind || value >= 0.0) && confidence >= 0.0 &&
           confidence <= 1.0;
  }
};

// A bounded, indexed set of measurements keyed by kind (latest wins per kind).
class MeasurementSet {
 public:
  void put(Measurement m) { if (!m.valid()) return; latest_by_kind_[static_cast<size_t>(m.kind)] = m; }
  const Measurement* get(MeasurementKind k) const {
    auto& m = latest_by_kind_[static_cast<size_t>(k)];
    return m.kind == k ? &m : nullptr;
  }
  void drop(MeasurementKind k) { latest_by_kind_[static_cast<size_t>(k)] = Measurement{}; }
  void clear() { latest_by_kind_ = {}; }
  std::size_t size() const {
    std::size_t n = 0;
    for (const Measurement& m : latest_by_kind_) n += m.kind != MeasurementKind::UNKNOWN ? 1u : 0u;
    return n;
  }

 private:
  std::array<Measurement, static_cast<size_t>(MeasurementKind::UNKNOWN) + 1> latest_by_kind_{};
};

}  // namespace congfabric
