#pragma once
// Congestion Fabric -- first-class flow model with a guarded lifecycle and
// exact, checked byte accounting. Every byte mutation is validated against the
// lifecycle state, and the authority (worker/source boot) that owns the flow is
// carried so a stale worker can never mutate current accounting.
#include "congestion_fabric/checked.hpp"
#include "congestion_fabric/enums.hpp"
#include "congestion_fabric/fairness.hpp"
#include "congestion_fabric/types.hpp"
#include <cstdint>
#include <initializer_list>
#include <string>

namespace congfabric {

// Guarded lifecycle transition table. Every transition must be explicit; the
// engine refuses illegal transitions instead of silently coercing state.
constexpr bool flow_transition_allowed(FlowState from, FlowState to) noexcept {
  using F = FlowState;
  switch (from) {
    case F::DECLARED:
      return to == F::VALIDATING || to == F::ADMITTED || to == F::CANCELLED ||
             to == F::FAILED;
    case F::VALIDATING:
      return to == F::ADMITTED || to == F::CANCELLED || to == F::FAILED;
    case F::ADMITTED:
      return to == F::QUEUED || to == F::ACTIVE || to == F::BACKPRESSURED ||
             to == F::THROTTLED || to == F::DRAINING || to == F::CANCELLED ||
             to == F::FAILED || to == F::STALE;
    case F::QUEUED:
      return to == F::ACTIVE || to == F::BACKPRESSURED || to == F::THROTTLED ||
             to == F::DRAINING || to == F::CANCELLED || to == F::FAILED ||
             to == F::STALE;
    case F::ACTIVE:
      return to == F::BACKPRESSURED || to == F::THROTTLED || to == F::DRAINING ||
             to == F::COMPLETED || to == F::CANCELLED || to == F::FAILED ||
             to == F::STALE;
    case F::BACKPRESSURED:
      return to == F::ACTIVE || to == F::THROTTLED || to == F::DRAINING ||
             to == F::COMPLETED || to == F::CANCELLED || to == F::FAILED ||
             to == F::STALE;
    case F::THROTTLED:
      return to == F::ACTIVE || to == F::DRAINING || to == F::COMPLETED ||
             to == F::CANCELLED || to == F::FAILED || to == F::STALE;
    case F::DRAINING:
      return to == F::COMPLETED || to == F::CANCELLED || to == F::FAILED ||
             to == F::STALE;
    // Terminal and sentinel states are immutable except revalidation.
    case F::COMPLETED:
    case F::CANCELLED:
    case F::FAILED:
    case F::SUPERSEDED:
    case F::RETIRED:
      return false;
    case F::STALE:
      return to == F::REVALIDATION_REQUIRED;
    case F::REVALIDATION_REQUIRED:
      return to == F::VALIDATING || to == F::DECLARED;
  }
  return false;
}

struct Flow {
  EntityRef<Flow> ref;                       // id + generation issued at declare
  WorkerId owner_worker;
  WorkerBootId owner_boot;
  SourceId source;
  SourceBootId source_boot;
  EntityRef<Workload> workload;
  EntityRef<Execution> execution;
  TrafficClass traffic_class{TrafficClass::UNKNOWN};
  EntityRef<CongestionDomain> domain;
  EntityRef<Path> path;
  FlowState state{FlowState::DECLARED};

  // ---- exact byte accounting (check anywhere) ----
  checked::ByteCounter expected_bytes;
  checked::ByteCounter submitted_bytes;
  checked::ByteCounter admitted_bytes;
  checked::ByteCounter in_flight_bytes;
  checked::ByteCounter completed_bytes;
  checked::ByteCounter failed_bytes;
  checked::ByteCounter cancelled_bytes;

  // ---- timing / external hints ----
  std::uint64_t declared_ms{0};
  std::uint64_t started_ms{0};
  std::uint64_t last_progress_ms{0};
  double priority{0.0};
  double latency_sensitivity{0.0};
  double throughput_target_bps{0.0};
  double burst_allowance_bytes{0.0};
  double deadline_ms{0.0};

  FairnessConfig fairness;
  MeasurementProvenance provenance{MeasurementProvenance::UNKNOWN};
  std::string description;

  bool is_terminal() const noexcept { return flow_is_terminal(state); }
  bool is_authoritative(const WorkerBootId& boot,
                        const SourceBootId& sboot) const noexcept {
    return owner_boot == boot && source_boot == sboot;
  }

  // Admitted bytes that are neither completed, failed nor cancelled.
  std::uint64_t unsettled_bytes() const noexcept {
    std::uint64_t left = admitted_bytes.value();
    for (const std::uint64_t n : {completed_bytes.value(), failed_bytes.value(), cancelled_bytes.value()})
      left = n < left ? left - n : 0;
    return left;
  }

  // admitted must never exceed submitted (per the accounting semantics the
  // engine enforces), and completed, failed, cancelled and in-flight bytes
  // together never exceed admitted.
  bool accounting_valid() const noexcept {
    if (admitted_bytes.value() > submitted_bytes.value()) return false;
    std::uint64_t left = admitted_bytes.value();
    for (const std::uint64_t n : {completed_bytes.value(), failed_bytes.value(),
                                  cancelled_bytes.value(), in_flight_bytes.value()}) {
      if (n > left) return false;
      left -= n;
    }
    return true;
  }
};

}  // namespace congfabric
