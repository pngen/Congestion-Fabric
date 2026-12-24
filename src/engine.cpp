#include "congestion_fabric/engine.hpp"
#include "congestion_fabric/checked.hpp"
#include "congestion_fabric/persistence.hpp"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <deque>
#include <filesystem>
#include <fstream>
#include <limits>
#include <mutex>
#include <string>
#include <system_error>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#else
#include <unistd.h>
#endif

namespace congfabric {

namespace {

std::uint64_t now_ms() noexcept {
  using namespace std::chrono;
  return static_cast<std::uint64_t>(
      duration_cast<milliseconds>(steady_clock::now().time_since_epoch()).count());
}

// ------- atomic replacement of the state file --------------------------------
bool write_and_flush(const std::filesystem::path& path, const std::vector<std::uint8_t>& data) {
#ifdef _WIN32
  HANDLE h = ::CreateFileW(path.c_str(), GENERIC_WRITE, 0, nullptr, CREATE_ALWAYS, FILE_ATTRIBUTE_NORMAL, nullptr);
  if (h == INVALID_HANDLE_VALUE) return false;
  bool ok = true;
  for (std::size_t done = 0; ok && done < data.size();) {
    const std::size_t left = data.size() - done;
    const DWORD part = left > (1u << 30) ? (1u << 30) : static_cast<DWORD>(left);
    DWORD written = 0;
    ok = ::WriteFile(h, data.data() + done, part, &written, nullptr) != 0 && written == part;
    done += written;
  }
  ok = ok && ::FlushFileBuffers(h) != 0;
  return ::CloseHandle(h) != 0 && ok;
#else
  std::FILE* f = std::fopen(path.c_str(), "wb");
  if (f == nullptr) return false;
  bool ok = data.empty() || std::fwrite(data.data(), 1, data.size(), f) == data.size();
  ok = std::fflush(f) == 0 && ok;
  ok = ::fsync(::fileno(f)) == 0 && ok;
  return std::fclose(f) == 0 && ok;
#endif
}

bool replace(const std::filesystem::path& from, const std::filesystem::path& to) {
#ifdef _WIN32
  for (int attempt = 0; attempt < 200; ++attempt) {
    if (::MoveFileExW(from.c_str(), to.c_str(), MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH) != 0) return true;
    // Another process that has the file open delays the replacement.
    const DWORD code = ::GetLastError();
    if (code != ERROR_SHARING_VIOLATION && code != ERROR_ACCESS_DENIED) return false;
    ::Sleep(10);
  }
  return false;
#else
  std::error_code ec;
  std::filesystem::rename(from, to, ec);
  return !ec;
#endif
}

unsigned long process_number() {
#ifdef _WIN32
  return ::GetCurrentProcessId();
#else
  return static_cast<unsigned long>(::getpid());
#endif
}

// The file is either the previous state or the complete new one, never a part.
bool write_file_atomically(const std::string& path, const std::vector<std::uint8_t>& data) {
  static std::atomic<unsigned long> counter{0};
  const std::filesystem::path target(path);
  std::filesystem::path tmp(target);
  tmp += "." + std::to_string(process_number()) + "-" + std::to_string(++counter) + ".tmp";
  if (write_and_flush(tmp, data) && replace(tmp, target)) return true;
  std::error_code ec;
  std::filesystem::remove(tmp, ec);
  return false;
}

template <class Map>
std::vector<typename Map::key_type> sorted_keys(const Map& m) {
  std::vector<typename Map::key_type> keys;
  keys.reserve(m.size());
  for (const auto& entry : m) keys.push_back(entry.first);
  std::sort(keys.begin(), keys.end());
  return keys;
}

// Byte sums saturate: a wrapped sum would report a full queue as empty.
void add_capped(std::uint64_t& sum, std::uint64_t n) {
  if (!checked::add(sum, n, sum)) sum = std::numeric_limits<std::uint64_t>::max();
}

// ------- persistence primitive (de)serializers -------------------------------
template <class T>
void wr(persist::Writer& w, const Id<T>& id) { w.u64(id.value()); }
template <class T>
void wr(persist::Writer& w, const Generation<T>& g) { w.u64(g.value()); }
template <class T>
void rd(persist::Reader& r, Id<T>& id) { id = Id<T>(r.u64()); }
template <class T>
void rd(persist::Reader& r, Generation<T>& g) { g = Generation<T>(r.u64()); }

void wr_rate(persist::Writer& w, const Rate& x) {
  w.u8(to_u8(x.kind));
  w.u8(to_u8(x.provenance));
  w.f64(x.bytes_per_second);
  wr(w, x.generation);
}
void rd_rate(persist::Reader& r, Rate& x) {
  x.kind = static_cast<BandwidthKind>(r.u8());
  if (!bandwidth_kind_valid(static_cast<std::uint8_t>(x.kind)))
    throw persist::CorruptError("invalid bandwidth kind");
  x.provenance = static_cast<MeasurementProvenance>(r.u8());
  if (!provenance_valid(static_cast<std::uint8_t>(x.provenance)))
    throw persist::CorruptError("invalid bandwidth provenance");
  x.bytes_per_second = r.f64();
  rd(r, x.generation);
  if (!x.is_finite_nonneg()) throw persist::CorruptError("non-finite bandwidth");
}

void wr_capacity(persist::Writer& w, const CapacityProfile& c) {
  wr_rate(w, c.theoretical());
  wr_rate(w, c.configured());
  wr_rate(w, c.measured_service());
  wr_rate(w, c.reserved());
  wr(w, c.generation());
}

void wr_fairness(persist::Writer& w, const FairnessConfig& f) {
  w.u8(to_u8(f.model));
  w.f64(f.weight);
  w.f64(f.minimum_guarantee_bps);
  w.f64(f.cap_bps);
  w.u8(f.latency_critical_protected ? 1 : 0);
  wr(w, f.policy_generation);
}

FlowState rd_flow_state(persist::Reader& r) {
  std::uint8_t u = r.u8();
  if (!flow_state_valid(u)) throw persist::CorruptError("invalid flow state");
  return static_cast<FlowState>(u);
}
DomainKind rd_domain_kind(persist::Reader& r) {
  std::uint8_t u = r.u8();
  if (!domain_kind_valid(u)) throw persist::CorruptError("invalid domain kind");
  return static_cast<DomainKind>(u);
}
TrafficClass rd_traffic_class(persist::Reader& r) {
  std::uint8_t u = r.u8();
  if (!traffic_class_valid(u)) throw persist::CorruptError("invalid traffic class");
  return static_cast<TrafficClass>(u);
}
MeasurementProvenance rd_prov(persist::Reader& r) {
  std::uint8_t u = r.u8();
  if (!provenance_valid(u)) throw persist::CorruptError("invalid provenance");
  return static_cast<MeasurementProvenance>(u);
}

// Byte counters are serialized as raw u64 and validated on load.
void wr_bytes(persist::Writer& w, const checked::ByteCounter& b) { w.u64(b.value()); }
checked::ByteCounter rd_bytes(persist::Reader& r) { return checked::ByteCounter(r.u64()); }

// ------- flow/domain (de)serialization -----------------------------------------
void wr_flow(persist::Writer& w, const Flow& f) {
  wr(w, f.ref.id);
  wr(w, f.ref.generation);
  wr(w, f.owner_worker);
  wr(w, f.owner_boot);
  wr(w, f.source);
  wr(w, f.source_boot);
  wr(w, f.workload.id);
  wr(w, f.workload.generation);
  wr(w, f.execution.id);
  wr(w, f.execution.generation);
  w.u8(to_u8(f.traffic_class));
  wr(w, f.domain.id);
  wr(w, f.domain.generation);
  wr(w, f.path.id);
  wr(w, f.path.generation);
  w.u8(to_u8(f.state));
  wr_bytes(w, f.expected_bytes);
  wr_bytes(w, f.submitted_bytes);
  wr_bytes(w, f.admitted_bytes);
  wr_bytes(w, f.in_flight_bytes);
  wr_bytes(w, f.completed_bytes);
  wr_bytes(w, f.failed_bytes);
  wr_bytes(w, f.cancelled_bytes);
  w.u64(f.declared_ms);
  w.u64(f.started_ms);
  w.u64(f.last_progress_ms);
  w.f64(f.priority);
  w.f64(f.latency_sensitivity);
  w.f64(f.throughput_target_bps);
  w.f64(f.burst_allowance_bytes);
  w.f64(f.deadline_ms);
  wr_fairness(w, f.fairness);
  w.u8(to_u8(f.provenance));
  w.str(f.description);
}

Flow rd_flow(persist::Reader& r) {
  Flow f;
  rd(r, f.ref.id);
  rd(r, f.ref.generation);
  rd(r, f.owner_worker);
  rd(r, f.owner_boot);
  rd(r, f.source);
  rd(r, f.source_boot);
  rd(r, f.workload.id);
  rd(r, f.workload.generation);
  rd(r, f.execution.id);
  rd(r, f.execution.generation);
  f.traffic_class = rd_traffic_class(r);
  rd(r, f.domain.id);
  rd(r, f.domain.generation);
  rd(r, f.path.id);
  rd(r, f.path.generation);
  f.state = rd_flow_state(r);
  f.expected_bytes = rd_bytes(r);
  f.submitted_bytes = rd_bytes(r);
  f.admitted_bytes = rd_bytes(r);
  f.in_flight_bytes = rd_bytes(r);
  f.completed_bytes = rd_bytes(r);
  f.failed_bytes = rd_bytes(r);
  f.cancelled_bytes = rd_bytes(r);
  f.declared_ms = r.u64();
  f.started_ms = r.u64();
  f.last_progress_ms = r.u64();
  f.priority = r.f64();
  f.latency_sensitivity = r.f64();
  f.throughput_target_bps = r.f64();
  f.burst_allowance_bytes = r.f64();
  f.deadline_ms = r.f64();
  f.fairness = FairnessConfig{};
  const std::uint8_t fairness_model = r.u8();
  if (!fairness_model_valid(fairness_model)) throw persist::CorruptError("invalid flow fairness model");
  f.fairness.model = static_cast<FairnessModel>(fairness_model);
  f.fairness.weight = r.f64();
  f.fairness.minimum_guarantee_bps = r.f64();
  f.fairness.cap_bps = r.f64();
  f.fairness.latency_critical_protected = r.u8() != 0;
  rd(r, f.fairness.policy_generation);
  f.provenance = rd_prov(r);
  f.description = r.str();
  return f;
}

void wr_episode(persist::Writer& w, const CongestionEpisode& e) {
  wr(w, e.event_id);
  wr(w, e.generation);
  wr(w, e.domain.id);
  wr(w, e.domain.generation);
  w.u8(to_u8(e.peak_state));
  w.u64(e.start_ms);
  w.u64(e.peak_ms);
  w.u64(e.recovery_start_ms);
  w.u64(e.end_ms);
  w.str(e.trigger);
  w.f64(e.peak_backlog_bytes);
  w.f64(e.service_deficit_bytes);
  w.u64(static_cast<std::uint64_t>(e.affected_flows.size()));
  for (const FlowId& f : e.affected_flows) wr(w, f);
  wr(w, e.bottleneck.id);
  wr(w, e.bottleneck.generation);
  w.u8(to_u8(e.outcome));
  w.u8(e.open ? 1 : 0);
}

void wr_domain(persist::Writer& w, const CongestionDomain& d) {
  wr(w, d.ref.id);
  wr(w, d.ref.generation);
  w.u8(to_u8(d.kind));
  wr_capacity(w, d.capacity);
  wr(w, d.queue.generation);
  w.u8(to_u8(d.state));
  w.u8(to_u8(d.state_provenance));
  wr(w, d.backpressure_generation);
  wr(w, d.recovery_generation);
  wr_fairness(w, d.default_fairness);
  w.f64(d.shaping.rate());
  w.f64(d.shaping.capacity());
  w.f64(d.offered_bps);
  w.u8(to_u8(d.offered_provenance));
  w.f64(d.admitted_bps);
  w.u8(to_u8(d.admitted_provenance));
  w.f64(d.serviced_bps);
  w.u8(to_u8(d.serviced_provenance));
  w.f64(d.utilisation);
  w.u8(to_u8(d.utilisation_provenance));
  w.f64(d.effective_bps);
  w.u8(to_u8(d.effective_provenance));
  w.f64(d.residual_bps);
  w.u8(to_u8(d.residual_provenance));
  w.u64(static_cast<std::uint64_t>(d.flows.size()));
  for (const EntityRef<Flow>& fr : d.flows) {
    wr(w, fr.id);
    wr(w, fr.generation);
  }
  w.u64(static_cast<std::uint64_t>(d.episodes.size()));
  for (const CongestionEpisode& e : d.episodes) wr_episode(w, e);
  wr_episode(w, d.current_episode);
}

}  // namespace

// ---------------------------------------------------------------------------
// Pimpl
// ---------------------------------------------------------------------------
struct CongestionFabric::Impl {
  mutable std::shared_mutex mtx;
  std::mutex save_mtx;  // one save at a time, so an older snapshot never replaces a newer one
  CoordinatorEpoch epoch_;
  std::unordered_map<WorkerId, WorkerBootId> worker_boot_;
  std::unordered_map<SourceId, SourceBootId> source_boot_;
  // Fenced ids: their recorded boot is dead, only a newer one may register.
  std::unordered_set<WorkerId> fenced_workers_;
  std::unordered_set<SourceId> fenced_sources_;
  std::unordered_map<CongestionDomainId, CongestionDomain> domains_;
  std::unordered_map<FlowId, Flow> flows_;
  std::deque<FlowId> flow_history_;  // flows that ended (terminal or stale), oldest first
  std::uint64_t next_domain_{1};
  std::uint64_t next_flow_{1};
  std::uint64_t next_event_{1};
  std::uint64_t next_policy_{1};
  std::uint64_t active_flows_{0};  // indexed count, avoids O(N) per declare
  std::size_t max_history_{0};
  bool recovered_{false};

  bool worker_current(WorkerId w, WorkerBootId boot) const {
    auto it = worker_boot_.find(w);
    return it != worker_boot_.end() && it->second == boot && fenced_workers_.count(w) == 0;
  }
  bool source_current(SourceId s, SourceBootId boot) const {
    auto it = source_boot_.find(s);
    return it != source_boot_.end() && it->second == boot && fenced_sources_.count(s) == 0;
  }

  // Counts an ended flow out and drops the oldest ended flows beyond the
  // history limit. The flow itself may be gone afterwards.
  void flow_ended(FlowId id) {
    if (active_flows_ > 0) --active_flows_;
    flow_history_.push_back(id);
    while (flow_history_.size() > max_history_) {
      auto it = flows_.find(flow_history_.front());
      flow_history_.pop_front();
      if (it == flows_.end()) continue;
      auto dit = domains_.find(it->second.domain.id);
      if (dit != domains_.end()) {
        auto& refs = dit->second.flows;
        refs.erase(std::remove_if(refs.begin(), refs.end(),
                                  [&](const EntityRef<Flow>& r) { return r.id == it->first; }),
                   refs.end());
      }
      flows_.erase(it);
    }
  }

  // A stale flow is taken up again: it counts as live until it ends.
  void flow_returns(Flow& f) {
    f.state = FlowState::REVALIDATION_REQUIRED;
    flow_history_.erase(std::remove(flow_history_.begin(), flow_history_.end(), f.ref.id),
                        flow_history_.end());
    ++active_flows_;
  }

  template <class Owned>
  void stale_flows(Owned owned) {
    std::vector<FlowId> ended;
    for (auto& [fid, f] : flows_) {
      if (owned(f) && !f.is_terminal() && !flow_is_stale_or_superseded(f.state)) {
        f.state = FlowState::STALE;
        ended.push_back(fid);
      }
    }
    std::sort(ended.begin(), ended.end());
    for (FlowId id : ended) flow_ended(id);
  }

  // Withdraws the current value of one measurement kind.
  static void withdraw(CongestionDomain& d, MeasurementKind kind) {
    d.measurements.drop(kind);
    d.publishers[static_cast<std::size_t>(kind)] = {};
    switch (kind) {
      case MeasurementKind::OFFERED_BYTES_PER_SEC:
        d.offered_bps = 0.0;
        d.offered_provenance = MeasurementProvenance::UNKNOWN;
        d.offered_owner = WorkerId(0);
        d.offered_owner_boot = WorkerBootId(0);
        break;
      case MeasurementKind::ADMITTED_BYTES_PER_SEC:
        d.admitted_bps = 0.0;
        d.admitted_provenance = MeasurementProvenance::UNKNOWN;
        break;
      case MeasurementKind::COMPLETED_BYTES_PER_SEC:
        d.serviced_bps = 0.0;
        d.serviced_provenance = MeasurementProvenance::UNKNOWN;
        d.serviced_owner = WorkerId(0);
        d.serviced_owner_boot = WorkerBootId(0);
        break;
      case MeasurementKind::UTILIZATION:
        d.utilisation = 0.0;
        d.utilisation_provenance = MeasurementProvenance::UNKNOWN;
        break;
      case MeasurementKind::EFFECTIVE_BANDWIDTH:
        d.effective_bps = 0.0;
        d.effective_provenance = MeasurementProvenance::UNKNOWN;
        break;
      default:
        break;
    }
  }

  static void require_revalidation(CongestionDomain& d) {
    d.queue.generation = d.queue.generation.next();
    d.state = CongestionState::REVALIDATION_REQUIRED;
    d.state_provenance = MeasurementProvenance::UNKNOWN;
  }

  // Everything an incarnation of a worker owned stops being authoritative: its
  // live flows become stale and its evidence is withdrawn. A domain that lost
  // offered or serviced load needs revalidation, so that it is never silently
  // healthy because a worker died.
  void withdraw_worker(WorkerId w, WorkerBootId boot) {
    stale_flows([&](const Flow& f) { return f.owner_worker == w && f.owner_boot == boot; });
    for (auto& [did, d] : domains_) {
      (void)did;
      // Per domain: only a domain that held the dead worker's evidence changes.
      bool lost_load = false;
      for (std::size_t k = 0; k < d.publishers.size(); ++k) {
        if (!d.publishers[k].worker.is_valid() || d.publishers[k].worker != w ||
            d.publishers[k].boot != boot)
          continue;
        const auto kind = static_cast<MeasurementKind>(k);
        withdraw(d, kind);
        lost_load = lost_load || kind == MeasurementKind::OFFERED_BYTES_PER_SEC ||
                    kind == MeasurementKind::COMPLETED_BYTES_PER_SEC;
      }
      if (lost_load) require_revalidation(d);
    }
  }
  void withdraw_source(SourceId s, SourceBootId boot) {
    stale_flows([&](const Flow& f) { return f.source == s && f.source_boot == boot; });
  }

  bool worker_may_register(WorkerId w, WorkerBootId boot) const {
    auto it = worker_boot_.find(w);
    return w.is_valid() && boot.is_valid() && (it == worker_boot_.end() || it->second < boot);
  }
  bool source_may_register(SourceId s, SourceBootId boot) const {
    auto it = source_boot_.find(s);
    return s.is_valid() && boot.is_valid() && (it == source_boot_.end() || it->second < boot);
  }
  // A newer boot replaces the recorded one; what the old one owned is stale.
  void enter_worker(WorkerId w, WorkerBootId boot) {
    auto it = worker_boot_.find(w);
    if (it != worker_boot_.end() && fenced_workers_.erase(w) == 0) withdraw_worker(w, it->second);
    worker_boot_[w] = boot;
  }
  void enter_source(SourceId s, SourceBootId boot) {
    auto it = source_boot_.find(s);
    if (it != source_boot_.end() && fenced_sources_.erase(s) == 0) withdraw_source(s, it->second);
    source_boot_[s] = boot;
  }

  // Conservative recovery: durable history and configuration survive, but
  // dynamic facts (live queue depth, current rates, active flow progress, an
  // action applied on that evidence) do not remain authoritative. Fresh evidence
  // must be republished before current congestion is asserted.
  void recover() {
    recovered_ = true;
    for (auto& [id, d] : domains_) {
      (void)id;
      const bool had_evidence = d.state != CongestionState::UNKNOWN ||
                                d.offered_provenance != MeasurementProvenance::UNKNOWN ||
                                d.serviced_provenance != MeasurementProvenance::UNKNOWN;
      for (std::size_t k = 0; k < d.publishers.size(); ++k) withdraw(d, static_cast<MeasurementKind>(k));
      d.shaping_intent = ActionIntent::NO_ACTION;
      d.shaping_until_ms = 0;
      if (!had_evidence) continue;
      require_revalidation(d);
      d.recovery_generation = d.recovery_generation.next();
    }
    for (auto& [id, f] : flows_) {
      (void)id;
      if (!f.is_terminal() && !flow_is_stale_or_superseded(f.state))
        f.state = FlowState::REVALIDATION_REQUIRED;
    }
  }
};

CongestionFabric::CongestionFabric(EngineLimits limits) : impl_(new Impl), limits_(limits) {
  impl_->epoch_ = CoordinatorEpoch(1);
  impl_->max_history_ = limits.max_flow_history;
}
CongestionFabric::CongestionFabric(CongestionFabric&&) noexcept = default;
CongestionFabric& CongestionFabric::operator=(CongestionFabric&&) noexcept = default;
CongestionFabric::~CongestionFabric() = default;

CoordinatorEpoch CongestionFabric::epoch() const {
  std::shared_lock lk(impl_->mtx);
  return impl_->epoch_;
}

bool CongestionFabric::advance_epoch(CoordinatorEpoch next) {
  std::unique_lock lk(impl_->mtx);
  if (!next.is_valid() || next.value() <= impl_->epoch_.value()) return false;
  impl_->epoch_ = next;
  return true;
}

bool CongestionFabric::register_worker(WorkerId w, WorkerBootId boot) {
  std::unique_lock lk(impl_->mtx);
  if (!impl_->worker_may_register(w, boot)) return false;
  impl_->enter_worker(w, boot);
  return true;
}

bool CongestionFabric::register_source(SourceId s, SourceBootId boot) {
  std::unique_lock lk(impl_->mtx);
  if (!impl_->source_may_register(s, boot)) return false;
  impl_->enter_source(s, boot);
  return true;
}

bool CongestionFabric::register_incarnation(WorkerId w, WorkerBootId boot, SourceId s,
                                            SourceBootId sboot) {
  std::unique_lock lk(impl_->mtx);
  if (!impl_->worker_may_register(w, boot) || !impl_->source_may_register(s, sboot)) return false;
  impl_->enter_worker(w, boot);
  impl_->enter_source(s, sboot);
  return true;
}

bool CongestionFabric::fence_worker(WorkerId w, WorkerBootId dead_boot) {
  std::unique_lock lk(impl_->mtx);
  if (!impl_->worker_current(w, dead_boot)) return false;
  impl_->fenced_workers_.insert(w);
  impl_->withdraw_worker(w, dead_boot);
  return true;
}

bool CongestionFabric::fence_source(SourceId s, SourceBootId dead_boot) {
  std::unique_lock lk(impl_->mtx);
  if (!impl_->source_current(s, dead_boot)) return false;
  impl_->fenced_sources_.insert(s);
  impl_->withdraw_source(s, dead_boot);
  return true;
}

EntityRef<CongestionDomain> CongestionFabric::create_domain(DomainKind kind,
                                                            const CapacityProfile& capacity) {
  std::unique_lock lk(impl_->mtx);
  EntityRef<CongestionDomain> invalid;
  if (impl_->domains_.size() >= limits_.max_domains) return invalid;
  if (!domain_kind_valid(to_u8(kind)) || !capacity.valid()) return invalid;
  CongestionDomainId id(impl_->next_domain_++);
  CongestionDomain d;
  d.ref.id = id;
  d.ref.generation = Generation<CongestionDomainTag>(1);
  d.kind = kind;
  d.capacity = capacity;
  d.queue.generation = QueueGeneration(1);
  d.state = CongestionState::UNKNOWN;
  d.state_provenance = MeasurementProvenance::UNKNOWN;
  d.residual_bps = capacity.residual(0.0).value_or(0.0);
  impl_->domains_.emplace(id, std::move(d));
  return impl_->domains_.find(id)->second.ref;
}

bool CongestionFabric::remove_domain(CongestionDomainId id) {
  std::unique_lock lk(impl_->mtx);
  return impl_->domains_.erase(id) != 0;
}

const CongestionDomain* CongestionFabric::domain(CongestionDomainId id) const {
  std::shared_lock lk(impl_->mtx);
  auto it = impl_->domains_.find(id);
  return it == impl_->domains_.end() ? nullptr : &it->second;
}

std::size_t CongestionFabric::domain_count() const {
  std::shared_lock lk(impl_->mtx);
  return impl_->domains_.size();
}

std::vector<CongestionDomainId> CongestionFabric::domain_ids() const {
  std::shared_lock lk(impl_->mtx);
  return sorted_keys(impl_->domains_);
}

namespace {
// What a flow declares must be storable and loadable again.
bool options_valid(const FlowOptions& o) {
  if (!traffic_class_valid(to_u8(o.traffic_class)) || !provenance_valid(to_u8(o.provenance)) ||
      !o.fairness.valid() || o.description.size() > persist::kMaxStringBytes)
    return false;
  if (!std::isfinite(o.priority) || !std::isfinite(o.latency_sensitivity)) return false;
  for (const double v : {o.throughput_target_bps, o.burst_allowance_bytes, o.deadline_ms})
    if (!std::isfinite(v) || v < 0.0) return false;
  return true;
}
}  // namespace

EntityRef<Flow> CongestionFabric::declare_flow(const FlowOptions& opts) {
  std::unique_lock lk(impl_->mtx);
  EntityRef<Flow> invalid;
  if (!options_valid(opts)) return invalid;
  if (!impl_->worker_current(opts.owner_worker, opts.owner_boot)) return invalid;
  if (!impl_->source_current(opts.source, opts.source_boot)) return invalid;
  // The flow is declared against the domain generation that is current.
  auto dit = impl_->domains_.find(opts.domain.id);
  if (dit == impl_->domains_.end() || dit->second.ref != opts.domain) return invalid;

  if (impl_->active_flows_ >= static_cast<std::uint64_t>(limits_.max_active_flows)) return invalid;

  Flow f;
  FlowId id(impl_->next_flow_++);
  f.ref.id = id;
  f.ref.generation = FlowGeneration(1);
  f.owner_worker = opts.owner_worker;
  f.owner_boot = opts.owner_boot;
  f.source = opts.source;
  f.source_boot = opts.source_boot;
  f.workload = opts.workload;
  f.execution = opts.execution;
  f.traffic_class = opts.traffic_class;
  f.domain = opts.domain;
  f.path = opts.path;
  f.state = FlowState::DECLARED;
  f.expected_bytes = checked::ByteCounter(opts.expected_bytes);
  f.submitted_bytes = checked::ByteCounter(opts.submitted_bytes);
  f.priority = opts.priority;
  f.latency_sensitivity = opts.latency_sensitivity;
  f.throughput_target_bps = opts.throughput_target_bps;
  f.burst_allowance_bytes = opts.burst_allowance_bytes;
  f.deadline_ms = opts.deadline_ms;
  f.fairness = opts.fairness;
  f.provenance = opts.provenance;
  f.description = opts.description;
  f.declared_ms = now_ms();
  impl_->flows_.emplace(id, std::move(f));
  ++impl_->active_flows_;
  return impl_->flows_.find(id)->second.ref;
}

namespace {
const Flow* find_flow(const std::unordered_map<FlowId, Flow>& fm,
                      const EntityRef<Flow>& ref) {
  auto it = fm.find(ref.id);
  if (it == fm.end()) return nullptr;
  if (it->second.ref.generation != ref.generation) return nullptr;
  return &it->second;
}
Flow* find_flow_mut(std::unordered_map<FlowId, Flow>& fm,
                    const EntityRef<Flow>& ref) {
  auto it = fm.find(ref.id);
  if (it == fm.end()) return nullptr;
  if (it->second.ref.generation != ref.generation) return nullptr;
  return &it->second;
}
}  // namespace

namespace {
// Applies the action that currently bounds admission to the domain, if any.
bool shaping_admits(CongestionDomain& d, std::uint64_t bytes, std::uint64_t now) {
  if (!intent_is_restrictive(d.shaping_intent)) return true;
  if (d.shaping_until_ms != 0 && now >= d.shaping_until_ms) {
    d.shaping_intent = ActionIntent::NO_ACTION;
    return true;
  }
  if (d.shaping_intent == ActionIntent::PAUSE_NEW_TRAFFIC || d.shaping_intent == ActionIntent::DEFER ||
      d.shaping_intent == ActionIntent::DRAIN)
    return false;
  d.shaping.refill(static_cast<double>(now) / 1000.0);
  // A flow larger than the whole envelope takes all of it.
  const double need = std::min(static_cast<double>(bytes), d.shaping.capacity());
  return (bytes == 0 || d.shaping.capacity() > 0.0) && d.shaping.try_consume(need);
}
}  // namespace

bool CongestionFabric::flow_belongs_to(const EntityRef<Flow>& ref, WorkerId w,
                                       WorkerBootId boot) const {
  std::shared_lock lk(impl_->mtx);
  const Flow* f = find_flow(impl_->flows_, ref);
  return f != nullptr && f->owner_worker == w && f->owner_boot == boot;
}

bool CongestionFabric::admit_flow(const EntityRef<Flow>& ref) {
  std::unique_lock lk(impl_->mtx);
  Flow* f = find_flow_mut(impl_->flows_, ref);
  if (!f) return false;
  if (!flow_transition_allowed(f->state, FlowState::ADMITTED)) return false;
  auto dit = impl_->domains_.find(f->domain.id);
  if (dit == impl_->domains_.end()) return false;
  CongestionDomain& d = dit->second;
  if (!shaping_admits(d, f->unsettled_bytes() + (f->submitted_bytes.value() - f->admitted_bytes.value()), now_ms()))
    return false;
  // A flow is bound to its domain once, at its first admission; only a flow that
  // was revalidated can be in the list already.
  const bool bound = f->state == FlowState::VALIDATING &&
                     std::find(d.flows.begin(), d.flows.end(), ref) != d.flows.end();
  f->admitted_bytes = f->submitted_bytes;
  f->state = FlowState::ADMITTED;
  if (!bound) d.flows.push_back(ref);
  return true;
}

bool CongestionFabric::queue_flow(const EntityRef<Flow>& ref) {
  std::unique_lock lk(impl_->mtx);
  Flow* f = find_flow_mut(impl_->flows_, ref);
  if (!f) return false;
  if (!flow_transition_allowed(f->state, FlowState::QUEUED)) return false;
  auto dit = impl_->domains_.find(f->domain.id);
  if (dit == impl_->domains_.end()) return false;
  CongestionDomain& d = dit->second;
  std::uint64_t queued = 0;
  std::uint64_t queued_bytes = f->unsettled_bytes();
  for (const EntityRef<Flow>& r : d.flows) {
    if (const Flow* q = find_flow(impl_->flows_, r)) {
      if (q->state == FlowState::QUEUED) {
        queued += 1;
        add_capped(queued_bytes, q->unsettled_bytes());
      }
    }
  }
  if (queued + 1 > static_cast<std::uint64_t>(limits_.max_queue_depth_ops) ||
      queued_bytes > limits_.max_queued_bytes)
    return false;
  f->state = FlowState::QUEUED;
  return true;
}

bool CongestionFabric::start_flow(const EntityRef<Flow>& ref, WorkerBootId boot) {
  std::unique_lock lk(impl_->mtx);
  Flow* f = find_flow_mut(impl_->flows_, ref);
  if (!f) return false;
  if (f->owner_boot != boot) return false;
  if (flow_is_stale_or_superseded(f->state)) return false;
  if (f->state != FlowState::QUEUED && f->state != FlowState::ADMITTED) return false;
  f->state = FlowState::ACTIVE;
  f->in_flight_bytes = checked::ByteCounter(f->unsettled_bytes());
  f->started_ms = now_ms();
  f->last_progress_ms = f->started_ms;
  // Starting a flow republishes none of the domain's offered/serviced evidence,
  // so a revalidation requirement on the domain stays in place.
  return true;
}

bool CongestionFabric::flow_progress(const EntityRef<Flow>& ref, WorkerBootId boot,
                                     std::uint64_t completed_delta) {
  std::unique_lock lk(impl_->mtx);
  Flow* f = find_flow_mut(impl_->flows_, ref);
  if (!f) return false;
  if (f->owner_boot != boot) return false;
  if (flow_is_stale_or_superseded(f->state)) return false;
  if (!flow_can_progress(f->state)) return false;
  std::uint64_t new_completed = 0;
  if (!checked::add(f->completed_bytes.value(), completed_delta, new_completed))
    return false;
  if (new_completed > f->admitted_bytes.value()) return false;
  // Only bytes that are in flight can complete.
  std::uint64_t new_inflight = 0;
  if (!checked::sub(f->in_flight_bytes.value(), completed_delta, new_inflight)) return false;
  f->completed_bytes = checked::ByteCounter(new_completed);
  f->in_flight_bytes = checked::ByteCounter(new_inflight);
  f->last_progress_ms = now_ms();
  return true;
}

bool CongestionFabric::flow_complete(const EntityRef<Flow>& ref, WorkerBootId boot) {
  std::unique_lock lk(impl_->mtx);
  Flow* f = find_flow_mut(impl_->flows_, ref);
  if (!f) return false;
  if (f->owner_boot != boot) return false;
  if (f->state == FlowState::CANCELLED || f->state == FlowState::FAILED ||
      f->state == FlowState::COMPLETED)
    return false;
  if (!flow_transition_allowed(f->state, FlowState::COMPLETED)) return false;
  if (!f->completed_bytes.add(f->unsettled_bytes())) return false;
  f->in_flight_bytes = checked::ByteCounter(0);
  f->state = FlowState::COMPLETED;
  f->last_progress_ms = now_ms();
  impl_->flow_ended(ref.id);
  return true;
}

bool CongestionFabric::flow_cancel(const EntityRef<Flow>& ref, WorkerBootId boot,
                                   std::uint64_t cancelled_so_far) {
  std::unique_lock lk(impl_->mtx);
  Flow* f = find_flow_mut(impl_->flows_, ref);
  if (!f) return false;
  if (f->owner_boot != boot) return false;
  if (flow_is_stale_or_superseded(f->state)) return false;
  if (!flow_transition_allowed(f->state, FlowState::CANCELLED)) return false;
  // The flow ends here, so every admitted byte that did not complete is
  // cancelled, also when the caller had counted fewer of them so far.
  (void)cancelled_so_far;
  if (!f->cancelled_bytes.add(f->unsettled_bytes())) return false;
  f->in_flight_bytes = checked::ByteCounter(0);
  f->state = FlowState::CANCELLED;
  f->last_progress_ms = now_ms();
  impl_->flow_ended(ref.id);
  return true;
}

bool CongestionFabric::flow_fail(const EntityRef<Flow>& ref, WorkerBootId boot) {
  std::unique_lock lk(impl_->mtx);
  Flow* f = find_flow_mut(impl_->flows_, ref);
  if (!f) return false;
  if (f->owner_boot != boot) return false;
  if (!flow_transition_allowed(f->state, FlowState::FAILED)) return false;
  if (!f->failed_bytes.add(f->unsettled_bytes())) return false;
  f->in_flight_bytes = checked::ByteCounter(0);
  f->state = FlowState::FAILED;
  f->last_progress_ms = now_ms();
  impl_->flow_ended(ref.id);
  return true;
}

bool CongestionFabric::advance_flow_generation(const EntityRef<Flow>& ref,
                                               FlowGeneration next) {
  std::unique_lock lk(impl_->mtx);
  Flow* f = find_flow_mut(impl_->flows_, ref);
  if (!f) return false;  // a stale reference cannot move the generation
  if (f->is_terminal() || !next.is_valid() || next <= f->ref.generation) return false;
  auto dit = impl_->domains_.find(f->domain.id);
  if (dit != impl_->domains_.end()) {
    // The domain keeps accounting the flow under its new generation.
    for (EntityRef<Flow>& r : dit->second.flows)
      if (r == f->ref) r.generation = next;
  }
  f->ref.generation = next;
  if (f->state == FlowState::STALE) impl_->flow_returns(*f);
  return true;
}

bool CongestionFabric::revalidate_flow(const EntityRef<Flow>& ref, WorkerBootId boot) {
  std::unique_lock lk(impl_->mtx);
  Flow* f = find_flow_mut(impl_->flows_, ref);
  if (!f) return false;
  if (f->owner_boot != boot || !impl_->worker_current(f->owner_worker, boot)) return false;
  if (f->state == FlowState::REVALIDATION_REQUIRED) {
    if (!impl_->source_current(f->source, f->source_boot)) return false;
    f->state = FlowState::VALIDATING;
    f->in_flight_bytes = checked::ByteCounter(0);
    return true;
  }
  if (!flow_transition_allowed(f->state, FlowState::REVALIDATION_REQUIRED))
    return false;
  impl_->flow_returns(*f);
  return true;
}

const Flow* CongestionFabric::flow(FlowId id) const {
  std::shared_lock lk(impl_->mtx);
  auto it = impl_->flows_.find(id);
  return it == impl_->flows_.end() ? nullptr : &it->second;
}

std::uint64_t CongestionFabric::live_flow_count() const {
  std::shared_lock lk(impl_->mtx);
  return impl_->active_flows_;
}

bool CongestionFabric::publish_measurement(CongestionDomainId domain, Measurement m,
                                           WorkerId owner, WorkerBootId owner_boot) {
  if (!m.valid()) return false;
  std::unique_lock lk(impl_->mtx);
  auto it = impl_->domains_.find(domain);
  if (it == impl_->domains_.end()) return false;
  CongestionDomain& d = it->second;
  // Authority gate: an owned measurement must come from the current boot of its
  // worker. A stale boot is rejected so old worker evidence cannot be republished
  // as fresh after the worker was fenced / restarted.
  if (owner.is_valid() && !impl_->worker_current(owner, owner_boot)) return false;
  // An older measurement generation never replaces a newer one.
  const Measurement* current = d.measurements.get(m.kind);
  if (current != nullptr && m.generation < current->generation) return false;
  // Fresh evidence republished after conservative recovery clears the
  // revalidation requirement so the domain can be re-evaluated.
  // Only republished offered or serviced load (the evidence a fence or a restart
  // invalidates) clears the requirement; any other measurement would let the
  // domain be classified from evidence that was never republished.
  if ((d.state == CongestionState::REVALIDATION_REQUIRED || d.state == CongestionState::STALE) &&
      (m.kind == MeasurementKind::OFFERED_BYTES_PER_SEC ||
       m.kind == MeasurementKind::COMPLETED_BYTES_PER_SEC))
    d.state = CongestionState::UNKNOWN;
  d.measurements.put(m);
  d.publishers[static_cast<std::size_t>(m.kind)] = {owner, owner_boot};
  switch (m.kind) {
    case MeasurementKind::OFFERED_BYTES_PER_SEC:
      d.offered_bps = m.value;
      d.offered_provenance = m.provenance;
      d.offered_owner = owner;
      d.offered_owner_boot = owner_boot;
      break;
    case MeasurementKind::ADMITTED_BYTES_PER_SEC:
      d.admitted_bps = m.value;
      d.admitted_provenance = m.provenance;
      break;
    case MeasurementKind::COMPLETED_BYTES_PER_SEC:
      d.serviced_bps = m.value;
      d.serviced_provenance = m.provenance;
      d.serviced_owner = owner;
      d.serviced_owner_boot = owner_boot;
      break;
    case MeasurementKind::UTILIZATION:
      d.utilisation = m.value;
      d.utilisation_provenance = m.provenance;
      break;
    case MeasurementKind::EFFECTIVE_BANDWIDTH:
      d.effective_bps = m.value;
      d.effective_provenance = m.provenance;
      break;
    default:
      break;
  }
  return true;
}

bool CongestionFabric::publish_measurement(CongestionDomainId domain, Measurement m) {
  // Non-authority API used by the engine API / tests: records the measurement as
  // unowned (never invalidated automatically).
  return publish_measurement(domain, m, WorkerId(0), WorkerBootId(0));
}

// The classify helper (deterministic, evidence-based).
namespace {
struct Aggregate {
  std::uint64_t queued_bytes{0}, queued_ops{0}, in_flight_bytes{0}, in_flight_ops{0};
  std::uint64_t completed_bytes{0}, cancelled_bytes{0}, failed_bytes{0};
  std::uint64_t active_flows{0};
};

Aggregate aggregate_domain(const CongestionDomain& d,
                           const std::unordered_map<FlowId, Flow>& flows) {
  Aggregate agg;
  for (const EntityRef<Flow>& fr : d.flows) {
    const Flow* f = find_flow(flows, fr);
    if (!f || flow_is_stale_or_superseded(f->state)) continue;
    if (f->state == FlowState::QUEUED) {
      agg.queued_ops += 1;
      add_capped(agg.queued_bytes, f->unsettled_bytes());
    } else if (flow_can_progress(f->state)) {
      agg.in_flight_ops += 1;
      add_capped(agg.in_flight_bytes, f->in_flight_bytes.value());
    }
    add_capped(agg.completed_bytes, f->completed_bytes.value());
    add_capped(agg.cancelled_bytes, f->cancelled_bytes.value());
    add_capped(agg.failed_bytes, f->failed_bytes.value());
    if (!f->is_terminal()) agg.active_flows += 1;
  }
  return agg;
}

bool needs_revalidation(const CongestionDomain& d) {
  return d.state == CongestionState::REVALIDATION_REQUIRED || d.state == CongestionState::STALE;
}
bool offered_known(const CongestionDomain& d) {
  return d.offered_provenance != MeasurementProvenance::UNKNOWN;
}
bool serviced_known(const CongestionDomain& d) {
  return d.serviced_provenance != MeasurementProvenance::UNKNOWN;
}
// offered - serviced; 0 unless both have been published.
double load_deficit(const CongestionDomain& d) {
  return offered_known(d) && serviced_known(d) ? d.offered_bps - d.serviced_bps : 0.0;
}
// A result is only as good as its weakest input (the enumerators are ordered
// from MEASURED downwards); an input that was never published does not count.
MeasurementProvenance load_provenance(const CongestionDomain& d) {
  if (!offered_known(d)) return d.serviced_provenance;
  if (!serviced_known(d)) return d.offered_provenance;
  return std::max(d.offered_provenance, d.serviced_provenance);
}
// load / capacity; any load on a path without usable capacity exceeds it.
double load_ratio(double load, double capacity) {
  if (capacity > 0.0) return load / capacity;
  return load > 0.0 ? std::numeric_limits<double>::infinity() : 0.0;
}

CongestionAssessment classify(const CongestionDomain& d, const Aggregate& agg,
                              const std::unordered_map<FlowId, Flow>& flows,
                              bool revalidation) {
  CongestionAssessment a;
  double eff = 0.0;
  bool has_eff = false;
  if (auto e = d.capacity.effective()) {
    eff = *e;
    has_eff = true;
  }
  if (revalidation) {
    a.state = CongestionState::REVALIDATION_REQUIRED;
    a.provenance = MeasurementProvenance::UNKNOWN;
    a.authoritative = false;
    a.evidence.push_back({"revalidation_required", 0.0,
                          "Dynamic evidence not republished since recovery"});
    return a;
  }
  if (!has_eff) {
    a.state = CongestionState::UNKNOWN;
    a.provenance = MeasurementProvenance::UNKNOWN;
    a.authoritative = false;
    a.evidence.push_back({"no_capacity_bound", 0.0,
                          "No valid effective capacity to classify against"});
    return a;
  }

  if (!offered_known(d) && !serviced_known(d) && agg.queued_ops == 0) {
    a.state = CongestionState::UNKNOWN;
    a.provenance = MeasurementProvenance::UNKNOWN;
    a.authoritative = false;
    a.evidence.push_back({"no_load_evidence", 0.0,
                          "Neither offered nor serviced load has been published"});
    return a;
  }

  double offered = d.offered_bps;
  double serviced = d.serviced_bps;
  bool no_traffic =
      offered <= 0.0 && serviced <= 0.0 && agg.queued_ops == 0 && agg.in_flight_ops == 0;
  if (no_traffic) {
    a.state = CongestionState::IDLE;
    a.authoritative = true;
    a.provenance = load_provenance(d);
    a.evidence.push_back({"idle", 0.0, "No offered or in-flight traffic"});
    return a;
  }

  double sat = load_ratio(offered, eff);
  double serv_ratio = load_ratio(serviced, eff);
  double deficit = load_deficit(d);
  // Backlog (queued bytes) is the genuine queue signal. In-flight bytes are
  // active work, not queueing. Distinguish healthy high utilization from real
  // backlog/congestion.
  bool has_queue = agg.queued_bytes > 0;
  bool queue_growing = deficit > 1e-9;
  bool queue_draining = deficit < -1e-9 && has_queue;

  // Latency is inflated by the time spent waiting relative to being served.
  double latency_inflation = 1.0;
  const Measurement* service = d.measurements.get(MeasurementKind::SERVICE_LATENCY);
  const Measurement* waiting = d.measurements.get(MeasurementKind::QUEUEING_LATENCY);
  if (service != nullptr && waiting != nullptr && service->value > 0.0)
    latency_inflation = 1.0 + waiting->value / service->value;
  bool latency_high = latency_inflation > 2.0;

  a.provenance = load_provenance(d);

  double score = 0.0;
  score += std::clamp(sat, 0.0, 1.0) * 0.40;
  score += std::clamp(serv_ratio, 0.0, 1.0) * 0.20;
  score += std::clamp(static_cast<double>(agg.queued_bytes) /
                          (eff > 0.0 ? eff : 1.0), 0.0, 1.0) * 0.20;
  if (deficit > 0.0) score += std::clamp(load_ratio(deficit, eff), 0.0, 1.0) * 0.20;
  a.score = std::clamp(score, 0.0, 1.0);
  a.authoritative = true;

  bool high_demand = sat >= 0.9;
  bool over_demand = sat > 1.0;
  bool saturated = serv_ratio >= 0.95 && high_demand;

  // Starvation: at least one live flow made no progress while another did.
  bool starvation = false;
  std::uint64_t max_completed = 0;
  bool any_live_flow = false;
  for (const EntityRef<Flow>& fr : d.flows) {
    const Flow* f = find_flow(flows, fr);
    if (!f || f->is_terminal() || flow_is_stale_or_superseded(f->state)) continue;
    any_live_flow = true;
    max_completed = std::max(max_completed, f->completed_bytes.value());
  }
  if (any_live_flow) {
    for (const EntityRef<Flow>& fr : d.flows) {
      const Flow* f = find_flow(flows, fr);
      if (!f || f->is_terminal() || flow_is_stale_or_superseded(f->state)) continue;
      if (f->completed_bytes.value() == 0 && f->in_flight_bytes.value() > 0 &&
          max_completed > 0) {
        starvation = true;
        break;
      }
    }
  }

  if (has_queue && queue_growing && (latency_high || starvation)) {
    a.state = CongestionState::SEVERELY_CONGESTED;
  } else if (has_queue && queue_growing && (deficit > 0.2 * eff || latency_high)) {
    a.state = CongestionState::CONGESTED;
  } else if (has_queue && queue_growing) {
    a.state = CongestionState::QUEUEING;
  } else if (over_demand && !has_queue) {
    a.state = CongestionState::SATURATED;
  } else if (saturated && !has_queue) {
    a.state = CongestionState::APPROACHING_SATURATION;
  } else if (has_queue && queue_draining) {
    a.state = CongestionState::RECOVERING;
  } else if (has_queue) {
    a.state = CongestionState::QUEUEING;
  } else if (sat >= 0.8) {
    a.state = CongestionState::BUSY;
  } else {
    a.state = CongestionState::HEALTHY;
  }

  auto note = [&](const char* name, double v, const char* detail) {
    a.evidence.push_back({name, v, detail});
  };
  note("offered_bps", offered, "Offered load");
  note("serviced_bps", serviced, "Serviced load");
  note("effective_bps", eff, "Effective capacity");
  note("queue_bytes", static_cast<double>(agg.queued_bytes), "Queued backlog");
  note("deficit_bps", deficit, "offered - serviced");
  note("starvation", starvation ? 1.0 : 0.0, "A live flow made no progress");
  return a;
}

const char* episode_trigger(CongestionState s) {
  switch (s) {
    case CongestionState::SATURATED: return "offered load exceeded effective capacity";
    case CongestionState::APPROACHING_SATURATION: return "serviced load approached effective capacity";
    case CongestionState::QUEUEING: return "traffic is queued";
    default: return "traffic is queued while offered load exceeds serviced load";
  }
}

// The live flow with the most bytes in flight; nullptr when nothing is.
const Flow* dominant_flow(const CongestionDomain& d, const std::unordered_map<FlowId, Flow>& flows) {
  const Flow* dominant = nullptr;
  for (const EntityRef<Flow>& fr : d.flows) {
    const Flow* f = find_flow(flows, fr);
    if (!f || !flow_can_progress(f->state)) continue;
    if (f->in_flight_bytes.value() > (dominant ? dominant->in_flight_bytes.value() : 0)) dominant = f;
  }
  return dominant;
}

}  // namespace

CongestionAssessment CongestionFabric::assess_congestion(CongestionDomainId domain) const {
  std::shared_lock lk(impl_->mtx);
  auto it = impl_->domains_.find(domain);
  if (it == impl_->domains_.end()) return CongestionAssessment{};
  auto agg = aggregate_domain(it->second, impl_->flows_);
  return classify(it->second, agg, impl_->flows_, needs_revalidation(it->second));
}

CongestionAssessment CongestionFabric::recompute_domain(CongestionDomainId domain) {
  std::unique_lock lk(impl_->mtx);
  auto it = impl_->domains_.find(domain);
  if (it == impl_->domains_.end()) return CongestionAssessment{};
  CongestionDomain& d = it->second;
  auto agg = aggregate_domain(d, impl_->flows_);
  const bool reval = needs_revalidation(d);
  CongestionAssessment a = classify(d, agg, impl_->flows_, reval);
  d.state = a.state;
  d.state_provenance = a.provenance;
  d.queue.queued_bytes = checked::ByteCounter(agg.queued_bytes);
  d.queue.queued_ops = agg.queued_ops;
  d.queue.in_flight_bytes = checked::ByteCounter(agg.in_flight_bytes);
  d.queue.in_flight_ops = agg.in_flight_ops;
  d.queue.completed_bytes = checked::ByteCounter(agg.completed_bytes);
  d.queue.cancelled_bytes = checked::ByteCounter(agg.cancelled_bytes);
  d.queue.failed_bytes = checked::ByteCounter(agg.failed_bytes);
  d.residual_bps = reval ? 0.0 : d.capacity.residual(d.offered_bps).value_or(0.0);
  d.residual_provenance = a.provenance;
  // Without current evidence nothing says that an open episode is over.
  if (!a.authoritative) return a;

  bool congested_now =
      (a.state == CongestionState::CONGESTED ||
       a.state == CongestionState::SEVERELY_CONGESTED ||
       a.state == CongestionState::QUEUEING ||
       a.state == CongestionState::SATURATED ||
       a.state == CongestionState::APPROACHING_SATURATION);
  CongestionEpisode& ep = d.current_episode;
  if (congested_now && !ep.open) {
    ep = CongestionEpisode{};
    ep.event_id = CongestionEventId(impl_->next_event_++);
    ep.generation = CongestionEventGeneration(1);
    ep.domain = d.ref;
    ep.start_ms = now_ms();
    ep.peak_ms = ep.start_ms;
    ep.peak_state = a.state;
    ep.peak_backlog_bytes = static_cast<double>(agg.queued_bytes);
    ep.trigger = episode_trigger(a.state);
    ep.open = true;
  } else if (congested_now && ep.open) {
    if (a.state > ep.peak_state) {  // the congested states are ordered by severity
      ep.peak_state = a.state;
      ep.peak_ms = std::max(ep.start_ms, now_ms());
    }
    ep.peak_backlog_bytes =
        std::max(ep.peak_backlog_bytes, static_cast<double>(agg.queued_bytes));
  } else if (!congested_now && ep.open) {
    // The clock starts again with the machine; an episode never ends before it began.
    ep.end_ms = std::max(ep.start_ms, now_ms());
    ep.outcome = a.state;
    ep.open = false;
    d.episodes.push_back(ep);
    if (d.episodes.size() > limits_.max_episode_history_per_domain)
      d.episodes.erase(d.episodes.begin());
    d.current_episode = CongestionEpisode{};
  }
  return a;
}

BottleneckResult CongestionFabric::identify_bottleneck(
    std::vector<CongestionDomainId> path) const {
  std::shared_lock lk(impl_->mtx);
  BottleneckResult best;
  best.domain.id = CongestionDomainId(0);
  if (path.size() > limits_.max_path_length) {
    best.explanation = "Not evaluated: the path has " + std::to_string(path.size()) +
                       " domains, the limit is " + std::to_string(limits_.max_path_length) + ".";
    return best;
  }
  double worst = 0.0;
  std::size_t without_evidence = 0;
  for (CongestionDomainId id : path) {
    auto it = impl_->domains_.find(id);
    if (it == impl_->domains_.end()) {
      ++without_evidence;
      continue;
    }
    const CongestionDomain& d = it->second;
    auto agg = aggregate_domain(d, impl_->flows_);
    double eff = d.capacity.effective().value_or(0.0);
    double deficit = std::max(0.0, load_deficit(d));
    double backlog = static_cast<double>(agg.queued_bytes);
    if (needs_revalidation(d) ||
        (backlog <= 0.0 && !(offered_known(d) && serviced_known(d)))) {
      ++without_evidence;
      continue;
    }
    double pressure = deficit + backlog;
    if (pressure > worst) {
      worst = pressure;
      best.deficit_bps = deficit;
      best.domain = d.ref;
      best.upstream = false;
      best.cause = deficit > 0.0 && backlog > 0.0 ? "offered exceeds serviced; traffic is queued"
                   : deficit > 0.0               ? "offered exceeds serviced"
                                                 : "traffic is queued";
      best.explanation =
          "Bottleneck at domain " + std::to_string(d.ref.id.value()) +
          " (" + std::to_string(static_cast<int>(d.kind)) +
          "): offered=" + std::to_string(d.offered_bps) +
          ", serviced=" + std::to_string(d.serviced_bps) +
          ", effective=" + std::to_string(eff) + ", backlog=" +
          std::to_string(backlog) + ".";
    }
  }
  if (!best.domain.id.is_valid()) {
    best.explanation = without_evidence == 0
                           ? "No bottleneck: all path domains are within capacity."
                           : "No bottleneck found, but " + std::to_string(without_evidence) + " of " +
                                 std::to_string(path.size()) + " path domains have no current evidence.";
  }
  if (best.explanation.size() > limits_.max_explanation_chars)
    best.explanation.resize(limits_.max_explanation_chars);
  return best;
}

ResidualCapacityResult CongestionFabric::query_residual_capacity(
    CongestionDomainId domain, double offered_bps) const {
  std::shared_lock lk(impl_->mtx);
  ResidualCapacityResult r;
  auto it = impl_->domains_.find(domain);
  if (it == impl_->domains_.end()) return r;
  const CongestionDomain& d = it->second;
  auto eff = d.capacity.effective();
  if (!eff) return r;
  r.effective_bps = *eff;
  if (const Rate* binding = d.capacity.binding()) {
    r.kind = binding->kind;
    r.provenance = binding->provenance;
  }
  auto res = d.capacity.residual(offered_bps);
  if (!res) return r;  // no residual for a load that is not a load
  r.residual_bps = *res;
  r.utilised_bps = offered_bps;
  r.utilization = *eff > 0.0 ? offered_bps / *eff : 0.0;
  r.has_capacity = true;
  return r;
}

namespace {
// The bandwidth each flow is entitled to. Guarantees come first; together the
// shares never exceed the effective capacity.
std::vector<double> fair_targets(const std::vector<const Flow*>& parts,
                                 const std::vector<FairnessModel>& models, double eff) {
  const double equal = eff / static_cast<double>(parts.size());
  double total_weight = 0.0;
  for (const Flow* f : parts) total_weight += f->fairness.weight;
  std::vector<double> target(parts.size(), equal);
  std::vector<bool> guaranteed(parts.size(), false);
  double sum = 0.0, sum_guaranteed = 0.0;
  for (std::size_t i = 0; i < parts.size(); ++i) {
    const FairnessConfig& c = parts[i]->fairness;
    switch (models[i]) {
      case FairnessModel::WEIGHTED_SHARE:
      case FairnessModel::CALLER_WEIGHTS:
        target[i] = eff * (c.weight / total_weight);
        break;
      case FairnessModel::PROTECTED_LATENCY_CRITICAL_SHARE:
        if (!c.latency_critical_protected && parts[i]->traffic_class != TrafficClass::LATENCY_CRITICAL) break;
        [[fallthrough]];
      case FairnessModel::MINIMUM_GUARANTEED_SHARE:
        guaranteed[i] = c.minimum_guarantee_bps > equal;
        target[i] = std::max(c.minimum_guarantee_bps, equal);
        break;
      case FairnessModel::CAPPED_SHARE:
        if (c.cap_bps > 0.0) target[i] = std::min(equal, c.cap_bps);
        break;
      default:
        break;
    }
    sum += target[i];
    if (guaranteed[i]) sum_guaranteed += target[i];
  }
  if (sum <= eff) return target;
  const double kept = std::min(sum_guaranteed, eff);
  const double guaranteed_scale = sum_guaranteed > 0.0 ? kept / sum_guaranteed : 0.0;
  const double other_scale = sum > sum_guaranteed ? (eff - kept) / (sum - sum_guaranteed) : 0.0;
  for (std::size_t i = 0; i < target.size(); ++i)
    target[i] *= guaranteed[i] ? guaranteed_scale : std::min(1.0, other_scale);
  return target;
}
}  // namespace

FairnessReport CongestionFabric::evaluate_fairness(CongestionDomainId domain) const {
  std::shared_lock lk(impl_->mtx);
  FairnessReport rep;
  rep.domain = domain;
  auto it = impl_->domains_.find(domain);
  if (it == impl_->domains_.end()) return rep;
  const CongestionDomain& d = it->second;
  rep.model = d.default_fairness.model;
  double eff = d.capacity.effective().value_or(0.0);

  // Gather live participants. A model set for the domain applies to all of them,
  // otherwise each flow states its own.
  std::vector<const Flow*> parts;
  std::vector<FairnessModel> models;
  double total_completed = 0.0;
  for (const EntityRef<Flow>& fr : d.flows) {
    const Flow* f = find_flow(impl_->flows_, fr);
    if (!f || (f->state != FlowState::ADMITTED && !flow_can_progress(f->state))) continue;
    parts.push_back(f);
    models.push_back(d.default_fairness.model != FairnessModel::EQUAL_SHARE ? d.default_fairness.model
                                                                            : f->fairness.model);
    total_completed += static_cast<double>(f->completed_bytes.value());
  }
  if (parts.empty()) return rep;
  rep.model = std::all_of(models.begin(), models.end(), [&](FairnessModel m) { return m == models[0]; })
                  ? models[0]
                  : FairnessModel::UNKNOWN;
  const std::size_t n = parts.size();
  const std::vector<double> targets = fair_targets(parts, models, eff);
  for (std::size_t i = 0; i < n; ++i) {
    const Flow* f = parts[i];
    FairnessShare s;
    s.flow = f->ref.id;
    s.flow_generation = f->ref.generation;
    s.config = f->fairness;
    s.config.model = models[i];
    // Observed share: distribute serviced proportionally to completed bytes.
    double observed = total_completed > 0.0
                          ? d.serviced_bps * (static_cast<double>(f->completed_bytes.value()) / total_completed)
                          : d.serviced_bps / static_cast<double>(n);
    s.target_share_bps = targets[i];
    s.observed_share_bps = observed;
    s.fairness_deficit_bps = std::max(0.0, targets[i] - observed);
    s.starved = observed < 0.05 * targets[i] && d.serviced_bps > 0.0;
    s.provenance = MeasurementProvenance::DERIVED;
    rep.shares.push_back(s);
  }
  return rep;
}

BackpressureAction CongestionFabric::eval_backpressure(CongestionDomainId domain) const {
  std::shared_lock lk(impl_->mtx);
  BackpressureAction action;
  auto it = impl_->domains_.find(domain);
  if (it == impl_->domains_.end()) return action;
  const CongestionDomain& d = it->second;
  if (needs_revalidation(d)) {
    // The evidence behind any other action is gone; ask for it first.
    action.intent = ActionIntent::REVALIDATE;
    action.target_domain = d.ref;
    action.cause = "offered or serviced load must be republished";
    action.epoch = impl_->epoch_;
    return action;
  }
  // The evidence that is published now decides, not the state cached before it.
  const CongestionState state =
      classify(d, aggregate_domain(d, impl_->flows_), impl_->flows_, false).state;
  // SATURATED / QUEUEING / CONGESTED / ... all warrant bounded backpressure.
  const double deficit = load_deficit(d);
  if (state < CongestionState::SATURATED || deficit <= 0.0) {
    action.intent = ActionIntent::NO_ACTION;
    return action;
  }
  // Dominant contributor = largest in-flight flow.
  const Flow* dominant = dominant_flow(d, impl_->flows_);
  action.intent = (state == CongestionState::SEVERELY_CONGESTED)
                      ? ActionIntent::PAUSE_NEW_TRAFFIC
                      : (state == CongestionState::CONGESTED
                             ? ActionIntent::THROTTLE
                             : ActionIntent::ADMIT_LIMITED);
  if (dominant) {
    action.target_flow.id = dominant->ref.id;
    action.target_flow.generation = dominant->ref.generation;
  }
  action.target_domain = d.ref;
  action.cause = "offered exceeds serviced load; deficit=" +
                 std::to_string(deficit);
  action.expected_benefit_bps = std::max(0.0, deficit);
  action.estimated_cost_bps = dominant ? dominant->throughput_target_bps : 0.0;
  action.cost_ms = 1.0;
  action.policy_generation = d.default_fairness.policy_generation;
  action.generation = d.backpressure_generation.next();
  action.provenance = std::max(MeasurementProvenance::DERIVED, load_provenance(d));
  action.epoch = impl_->epoch_;
  action.validity_window_ms = 1000.0;
  action.preconditions.push_back("flow generation current");
  action.preconditions.push_back("domain congestion current");
  return action;
}

bool CongestionFabric::apply_local_shaping(CongestionDomainId domain,
                                           const BackpressureAction& action) {
  if (!action.valid()) return false;
  const bool lifts = action.intent == ActionIntent::ALLOW;
  if (!lifts && !intent_is_restrictive(action.intent)) return true;  // no-op bounding
  std::unique_lock lk(impl_->mtx);
  auto it = impl_->domains_.find(domain);
  if (it == impl_->domains_.end()) return false;
  CongestionDomain& d = it->second;
  // The action must have been made for this domain and epoch, and must be newer
  // than the one applied last: a repeated or older action changes nothing.
  if (action.target_domain.id.is_valid() && action.target_domain != d.ref) return false;
  if (action.epoch.is_valid() && action.epoch != impl_->epoch_) return false;
  if (action.generation <= d.backpressure_generation) return false;
  if (lifts) {
    d.shaping_intent = ActionIntent::NO_ACTION;
    d.shaping_until_ms = 0;
    d.backpressure_generation = action.generation;
    return true;
  }
  if (needs_revalidation(d)) return false;  // the evidence it was made on is gone
  // Bounded local software shaping only: reduce the admitted envelope.
  double eff = d.capacity.effective().value_or(d.serviced_bps);
  double deficit = std::max(0.0, load_deficit(d));
  double allowed = std::max(0.0, eff - deficit);
  const std::uint64_t now = now_ms();
  d.shaping = TokenBucket(allowed, allowed);
  d.shaping.refill(static_cast<double>(now) / 1000.0);
  d.shaping_intent = action.intent;
  d.shaping_until_ms =
      action.validity_window_ms > 0.0
          ? now + static_cast<std::uint64_t>(std::clamp(std::ceil(action.validity_window_ms), 1.0, 1e15))
          : 0;
  d.backpressure_generation = action.generation;
  return true;
}

DomainSnapshot CongestionFabric::snapshot(CongestionDomainId domain) const {
  std::shared_lock lk(impl_->mtx);
  DomainSnapshot s;
  auto it = impl_->domains_.find(domain);
  if (it == impl_->domains_.end()) return s;
  const CongestionDomain& d = it->second;
  s.ref = d.ref;
  s.kind = d.kind;
  const bool reval = needs_revalidation(d);
  auto agg = aggregate_domain(d, impl_->flows_);
  CongestionAssessment a = classify(d, agg, impl_->flows_, reval);
  s.state = a.state;
  s.provenance = a.provenance;
  s.offered_bps = d.offered_bps;
  s.serviced_bps = d.serviced_bps;
  s.effective_bps = d.capacity.effective().value_or(0.0);
  // No capacity is reported as free while the load is not known.
  s.residual_bps = reval ? 0.0 : d.capacity.residual(d.offered_bps).value_or(0.0);
  s.utilization = s.effective_bps > 0.0 ? d.offered_bps / s.effective_bps : 0.0;
  s.queued_bytes = agg.queued_bytes;
  s.queued_ops = agg.queued_ops;
  s.in_flight_bytes = agg.in_flight_bytes;

  // Dominant contributor (largest in-flight live flow).
  if (const Flow* f = dominant_flow(d, impl_->flows_)) {
    s.dominant_contributor = f->ref.id;
    s.dominant_class = f->traffic_class;
  }
  // Identify an upstream bottleneck if any upstream domain is more congested.
  for (CongestionDomainId up : d.upstream_domains) {
    auto uit = impl_->domains_.find(up);
    if (uit == impl_->domains_.end()) continue;
    const CongestionDomain& u = uit->second;
    if (u.state == CongestionState::CONGESTED || u.state == CongestionState::SEVERELY_CONGESTED) {
      s.upstream_bottleneck = u.ref.id;
      break;
    }
  }
  s.summary = "domain " + std::to_string(d.ref.id.value()) + " state=" +
             std::to_string(static_cast<int>(a.state));
  return s;
}

const CongestionEpisode* CongestionFabric::current_episode(CongestionDomainId domain) const {
  std::shared_lock lk(impl_->mtx);
  auto it = impl_->domains_.find(domain);
  if (it == impl_->domains_.end()) return nullptr;
  return &it->second.current_episode;
}

std::vector<CongestionEpisode> CongestionFabric::episode_history(CongestionDomainId domain) const {
  std::shared_lock lk(impl_->mtx);
  std::vector<CongestionEpisode> out;
  auto it = impl_->domains_.find(domain);
  if (it != impl_->domains_.end()) out = it->second.episodes;
  return out;
}

void CongestionFabric::recover_dynamic_evidence() {
  std::unique_lock lk(impl_->mtx);
  impl_->recover();
}

// ---------------------------------------------------------------------------
// Persistence save / load
// ---------------------------------------------------------------------------
bool CongestionFabric::save(const std::string& path) const {
  using namespace persist;
  std::lock_guard<std::mutex> one_save(impl_->save_mtx);
  // Consistent snapshot under shared lock: concurrent readers go on, writers wait
  // only while the state is encoded, not while the file is written. Entries are
  // written in id order, so the same state always gives the same bytes.
  Writer payload;
  {
    std::shared_lock lk(impl_->mtx);
    for (const std::size_t n : {impl_->worker_boot_.size(), impl_->source_boot_.size(),
                                impl_->domains_.size(), impl_->flows_.size()})
      if (n > kMaxCollectionCount) return false;
    payload.u64(impl_->epoch_.value());
    // worker boots
    payload.u32(static_cast<std::uint32_t>(impl_->worker_boot_.size()));
    for (const WorkerId w : sorted_keys(impl_->worker_boot_)) {
      payload.u64(w.value());
      payload.u64(impl_->worker_boot_.at(w).value());
    }
    payload.u32(static_cast<std::uint32_t>(impl_->source_boot_.size()));
    for (const SourceId s : sorted_keys(impl_->source_boot_)) {
      payload.u64(s.value());
      payload.u64(impl_->source_boot_.at(s).value());
    }
    // domains
    payload.u32(static_cast<std::uint32_t>(impl_->domains_.size()));
    for (const CongestionDomainId id : sorted_keys(impl_->domains_)) {
      wr(payload, id);
      wr_domain(payload, impl_->domains_.at(id));
    }
    // flows
    payload.u32(static_cast<std::uint32_t>(impl_->flows_.size()));
    for (const FlowId id : sorted_keys(impl_->flows_)) {
      wr(payload, id);
      wr_flow(payload, impl_->flows_.at(id));
    }
    payload.u64(impl_->next_domain_);
    payload.u64(impl_->next_flow_);
    payload.u64(impl_->next_event_);
    payload.u64(impl_->next_policy_);
    // since version 2: which of the boots above are dead
    std::vector<WorkerId> workers(impl_->fenced_workers_.begin(), impl_->fenced_workers_.end());
    std::sort(workers.begin(), workers.end());
    payload.u32(static_cast<std::uint32_t>(workers.size()));
    for (const WorkerId w : workers) wr(payload, w);
    std::vector<SourceId> sources(impl_->fenced_sources_.begin(), impl_->fenced_sources_.end());
    std::sort(sources.begin(), sources.end());
    payload.u32(static_cast<std::uint32_t>(sources.size()));
    for (const SourceId s : sources) wr(payload, s);
  }

  // Envelope: magic + version + payload_len + len_crc + payload + payload_crc.
  Writer env;
  env.raw(reinterpret_cast<const std::uint8_t*>(kMagic), 8);
  env.u32(kVersion);
  env.u64(static_cast<std::uint64_t>(payload.size()));
  std::uint64_t len = static_cast<std::uint64_t>(payload.size());
  std::uint32_t len_crc = crc32(reinterpret_cast<const std::uint8_t*>(&len), sizeof(len));
  env.u32(len_crc);
  env.bytes(payload.data());
  env.u32(payload.crc());

  if (env.size() > kMaxPayloadBytes) return false;  // load would refuse it
  return write_file_atomically(path, env.data());
}

bool CongestionFabric::load(const std::string& path) {
  using namespace persist;
  std::ifstream infile(path, std::ios::binary);
  if (!infile) return false;
  infile.seekg(0, std::ios::end);
  std::streamoff filelen = infile.tellg();
  infile.seekg(0, std::ios::beg);
  if (filelen <= 0 || static_cast<std::uint64_t>(filelen) > (1ULL << 30)) return false;
  std::vector<std::uint8_t> buf(static_cast<std::size_t>(filelen));
  if (!infile.read(reinterpret_cast<char*>(buf.data()), static_cast<std::streamsize>(filelen)))
    return false;

  try {
    Reader env(buf);
    std::uint8_t magic[8];
    env.raw(magic, 8);
    if (std::memcmp(magic, kMagic, 8) != 0) throw CorruptError("bad magic");
    std::uint32_t version = env.u32();
    if (version < kOldestVersion || version > kVersion) throw CorruptError("unsupported version");
    std::uint64_t plen = env.u64();
    if (plen > kMaxPayloadBytes) throw CorruptError("payload too large");
    std::uint64_t rawlen = plen;
    std::uint32_t len_crc = env.u32();
    if (crc32(reinterpret_cast<const std::uint8_t*>(&rawlen), sizeof(rawlen)) != len_crc)
      throw CorruptError("length checksum mismatch");
    if (env.remaining() < plen) throw CorruptError("truncated payload");
    std::vector<std::uint8_t> payload_bytes = env.bytes(static_cast<std::size_t>(plen));
    Reader payload(payload_bytes);
    std::uint32_t stored_crc = env.u32();
    if (env.remaining() != 0) throw CorruptError("trailing garbage");

    // Envelope-level integrity is checked over the payload bytes.
    const std::uint8_t* pstart = buf.data() + (env.offset() - plen - 4);
    if (crc32(pstart, static_cast<std::size_t>(plen)) != stored_crc)
      throw CorruptError("payload checksum mismatch");

    CoordinatorEpoch epoch(payload.u64());
    if (!epoch.is_valid()) throw CorruptError("invalid epoch");

    std::unordered_map<WorkerId, WorkerBootId> worker_boot;
    std::uint32_t wcount = payload.u32();
    if (wcount > kMaxCollectionCount) throw CorruptError("worker count too large");
    for (std::uint32_t i = 0; i < wcount; ++i) {
      WorkerId w(payload.u64());
      WorkerBootId b(payload.u64());
      if (!w.is_valid() || !b.is_valid()) throw CorruptError("invalid worker boot");
      if (!worker_boot.emplace(w, b).second) throw CorruptError("duplicate worker id");
    }
    std::unordered_map<SourceId, SourceBootId> source_boot;
    std::uint32_t scount = payload.u32();
    if (scount > kMaxCollectionCount) throw CorruptError("source count too large");
    for (std::uint32_t i = 0; i < scount; ++i) {
      SourceId s(payload.u64());
      SourceBootId b(payload.u64());
      if (!s.is_valid() || !b.is_valid()) throw CorruptError("invalid source boot");
      if (!source_boot.emplace(s, b).second) throw CorruptError("duplicate source id");
    }

    std::unordered_map<CongestionDomainId, CongestionDomain> domains;
    std::uint32_t dcount = payload.u32();
    if (dcount > kMaxCollectionCount) throw CorruptError("domain count too large");
    std::unordered_map<CongestionDomainId, std::uint64_t> domain_gen;
    for (std::uint32_t i = 0; i < dcount; ++i) {
      CongestionDomainId id(payload.u64());
      if (!id.is_valid()) throw CorruptError("invalid domain id");
      CongestionDomain d;
      rd(payload, d.ref.id);
      rd(payload, d.ref.generation);
      if (d.ref.id != id || !d.ref.generation.is_valid()) throw CorruptError("domain id mismatch");
      d.kind = rd_domain_kind(payload);
      Rate theo, conf, meas, res;
      rd_rate(payload, theo);
      rd_rate(payload, conf);
      rd_rate(payload, meas);
      rd_rate(payload, res);
      d.capacity = CapacityProfile().set_theoretical(theo).set_configured(conf).set_measured_service(meas).set_reserved(res);
      CapacityGeneration cg;
      rd(payload, cg);
      d.capacity.set_generation(cg);
      rd(payload, d.queue.generation);
      std::uint8_t st = payload.u8();
      if (!congestion_state_valid(st)) throw CorruptError("invalid congestion state");
      d.state = static_cast<CongestionState>(st);
      std::uint8_t sp = payload.u8();
      if (!provenance_valid(sp)) throw CorruptError("invalid state provenance");
      d.state_provenance = static_cast<MeasurementProvenance>(sp);
      rd(payload, d.backpressure_generation);
      rd(payload, d.recovery_generation);
      FairnessConfig df;
      std::uint8_t dm = payload.u8();
      if (!fairness_model_valid(dm)) throw CorruptError("invalid fairness model");
      df.model = static_cast<FairnessModel>(dm);
      df.weight = payload.f64();
      df.minimum_guarantee_bps = payload.f64();
      df.cap_bps = payload.f64();
      df.latency_critical_protected = payload.u8() != 0;
      rd(payload, df.policy_generation);
      if (!df.valid()) throw CorruptError("invalid fairness config");
      d.default_fairness = df;
      double shape_rate = payload.f64();
      double shape_cap = payload.f64();
      if (!std::isfinite(shape_rate) || shape_rate < 0.0 || !std::isfinite(shape_cap) || shape_cap < 0.0)
        throw CorruptError("invalid shaping config");
      d.shaping = TokenBucket(shape_rate, shape_cap);
      d.offered_bps = payload.f64();
      d.offered_provenance = rd_prov(payload);
      d.admitted_bps = payload.f64();
      d.admitted_provenance = rd_prov(payload);
      d.serviced_bps = payload.f64();
      d.serviced_provenance = rd_prov(payload);
      d.utilisation = payload.f64();
      d.utilisation_provenance = rd_prov(payload);
      d.effective_bps = payload.f64();
      d.effective_provenance = rd_prov(payload);
      d.residual_bps = payload.f64();
      d.residual_provenance = rd_prov(payload);
      // flow refs
      std::uint64_t nfc = payload.bounded_count(kMaxCollectionCount);
      for (std::uint64_t k = 0; k < nfc; ++k) {
        EntityRef<Flow> fr;
        rd(payload, fr.id);
        rd(payload, fr.generation);
        d.flows.push_back(fr);
      }
      std::uint64_t nep = payload.bounded_count(kMaxCollectionCount);
      for (std::uint64_t k = 0; k < nep; ++k) {
        CongestionEpisode e;
        rd(payload, e.event_id);
        rd(payload, e.generation);
        rd(payload, e.domain.id);
        rd(payload, e.domain.generation);
        std::uint8_t ps = payload.u8();
        if (!congestion_state_valid(ps)) throw CorruptError("invalid episode peak state");
        e.peak_state = static_cast<CongestionState>(ps);
        e.start_ms = payload.u64();
        e.peak_ms = payload.u64();
        e.recovery_start_ms = payload.u64();
        e.end_ms = payload.u64();
        e.trigger = payload.str();
        e.peak_backlog_bytes = payload.f64();
        e.service_deficit_bytes = payload.f64();
        std::uint64_t naf = payload.bounded_count(kMaxCollectionCount);
        for (std::uint64_t a = 0; a < naf; ++a) {
          FlowId fid(payload.u64());
          e.affected_flows.push_back(fid);
        }
        rd(payload, e.bottleneck.id);
        rd(payload, e.bottleneck.generation);
        std::uint8_t oc = payload.u8();
        if (!congestion_state_valid(oc)) throw CorruptError("invalid episode outcome");
        e.outcome = static_cast<CongestionState>(oc);
        e.open = payload.u8() != 0;
        if (!e.valid()) throw CorruptError("invalid episode");
        d.episodes.push_back(e);
      }
      CongestionEpisode cur;
      rd(payload, cur.event_id);
      rd(payload, cur.generation);
      rd(payload, cur.domain.id);
      rd(payload, cur.domain.generation);
      std::uint8_t ps = payload.u8();
      if (!congestion_state_valid(ps)) throw CorruptError("invalid current episode peak");
      cur.peak_state = static_cast<CongestionState>(ps);
      cur.start_ms = payload.u64();
      cur.peak_ms = payload.u64();
      cur.recovery_start_ms = payload.u64();
      cur.end_ms = payload.u64();
      cur.trigger = payload.str();
      cur.peak_backlog_bytes = payload.f64();
      cur.service_deficit_bytes = payload.f64();
      std::uint64_t naf = payload.bounded_count(kMaxCollectionCount);
      for (std::uint64_t a = 0; a < naf; ++a) {
        FlowId fid(payload.u64());
        cur.affected_flows.push_back(fid);
      }
      rd(payload, cur.bottleneck.id);
      rd(payload, cur.bottleneck.generation);
      std::uint8_t oc = payload.u8();
      if (!congestion_state_valid(oc)) throw CorruptError("invalid current episode outcome");
      cur.outcome = static_cast<CongestionState>(oc);
      cur.open = payload.u8() != 0;
      if (cur.open && !cur.valid()) throw CorruptError("invalid current episode");
      d.current_episode = cur;

      if (!d.capacity.valid()) throw CorruptError("invalid capacity");
      auto agen = domain_gen.find(id);
      if (agen != domain_gen.end() && d.ref.generation.value() <= agen->second)
        throw CorruptError("domain generation regression");
      domain_gen[id] = d.ref.generation.value();
      if (!domains.emplace(id, std::move(d)).second) throw CorruptError("duplicate domain id");
    }

    std::unordered_map<FlowId, Flow> flows;
    std::uint32_t fcount = payload.u32();
    if (fcount > kMaxCollectionCount) throw CorruptError("flow count too large");
    std::unordered_map<FlowId, std::uint64_t> flow_gen;
    for (std::uint32_t i = 0; i < fcount; ++i) {
      FlowId id(payload.u64());
      if (!id.is_valid()) throw CorruptError("invalid flow id");
      Flow f = rd_flow(payload);
      if (f.ref.id != id || !f.ref.generation.is_valid()) throw CorruptError("flow id mismatch");
      for (double* v : {&f.priority, &f.latency_sensitivity, &f.throughput_target_bps,
                        &f.burst_allowance_bytes, &f.deadline_ms}) {
        if (std::isfinite(*v)) continue;
        // Version 1 stored whatever a flow declared.
        if (version > 1) throw CorruptError("non-finite flow attribute");
        *v = 0.0;
      }
      // Version 1 could count completed bytes as in flight.
      if (version == 1 && f.in_flight_bytes.value() > f.unsettled_bytes())
        f.in_flight_bytes = checked::ByteCounter(f.unsettled_bytes());
      if (!flow_state_valid(static_cast<std::uint8_t>(f.state))) throw CorruptError("invalid flow state");
      if (!traffic_class_valid(static_cast<std::uint8_t>(f.traffic_class)))
        throw CorruptError("invalid traffic class");
      if (!f.accounting_valid()) throw CorruptError("invalid flow accounting");
      if (!f.fairness.valid()) throw CorruptError("invalid flow fairness");
      auto agen = flow_gen.find(id);
      if (agen != flow_gen.end() && f.ref.generation.value() <= agen->second)
        throw CorruptError("flow generation regression");
      flow_gen[id] = f.ref.generation.value();
      if (!flows.emplace(id, std::move(f)).second) throw CorruptError("duplicate flow id");
    }

    std::uint64_t nd = payload.u64();
    std::uint64_t nf = payload.u64();
    std::uint64_t ne = payload.u64();
    std::uint64_t np = payload.u64();
    std::unordered_set<WorkerId> fenced_workers;
    std::unordered_set<SourceId> fenced_sources;
    if (version >= 2) {
      const std::uint32_t nw = payload.u32();
      for (std::uint32_t i = 0; i < nw; ++i) {
        const WorkerId w(payload.u64());
        if (worker_boot.count(w) == 0 || !fenced_workers.insert(w).second)
          throw CorruptError("invalid fenced worker");
      }
      const std::uint32_t ns = payload.u32();
      for (std::uint32_t i = 0; i < ns; ++i) {
        const SourceId s(payload.u64());
        if (source_boot.count(s) == 0 || !fenced_sources.insert(s).second)
          throw CorruptError("invalid fenced source");
      }
    }
    if (payload.remaining() != 0) throw CorruptError("trailing garbage");
    // An id that is in use must never be issued again.
    for (const auto& [id, d] : domains) {
      if (id.value() >= nd) throw CorruptError("domain id not below the next one");
      if (d.current_episode.open && d.current_episode.event_id.value() >= ne)
        throw CorruptError("event id not below the next one");
      for (const CongestionEpisode& e : d.episodes)
        if (e.event_id.value() >= ne) throw CorruptError("event id not below the next one");
    }
    for (const auto& [id, f] : flows) {
      (void)f;
      if (id.value() >= nf) throw CorruptError("flow id not below the next one");
    }

    // Commit only after full validation.
    {
      std::unique_lock lk(impl_->mtx);
      // Loading never takes authority back: a newer epoch or boot that this engine
      // already knows stays, and so does its fence.
      impl_->epoch_ = std::max(impl_->epoch_, epoch);
      for (const auto& [w, b] : impl_->worker_boot_) {
        auto stored = worker_boot.find(w);
        if (stored != worker_boot.end() && stored->second > b) continue;
        if (impl_->fenced_workers_.count(w) != 0) fenced_workers.insert(w);
        else if (stored == worker_boot.end() || stored->second < b) fenced_workers.erase(w);
        worker_boot[w] = b;
      }
      for (const auto& [s, b] : impl_->source_boot_) {
        auto stored = source_boot.find(s);
        if (stored != source_boot.end() && stored->second > b) continue;
        if (impl_->fenced_sources_.count(s) != 0) fenced_sources.insert(s);
        else if (stored == source_boot.end() || stored->second < b) fenced_sources.erase(s);
        source_boot[s] = b;
      }
      impl_->worker_boot_ = std::move(worker_boot);
      impl_->source_boot_ = std::move(source_boot);
      impl_->fenced_workers_ = std::move(fenced_workers);
      impl_->fenced_sources_ = std::move(fenced_sources);
      impl_->domains_ = std::move(domains);
      impl_->flows_ = std::move(flows);
      impl_->next_domain_ = std::max(impl_->next_domain_, nd);
      impl_->next_flow_ = std::max(impl_->next_flow_, nf);
      impl_->next_event_ = std::max(impl_->next_event_, ne);
      impl_->next_policy_ = std::max(impl_->next_policy_, np);
      impl_->recover();
      // A flow whose owner is no longer current stays stale.
      std::vector<FlowId> ended;
      impl_->active_flows_ = 0;
      for (auto& [fid, f] : impl_->flows_) {
        if (f.state == FlowState::REVALIDATION_REQUIRED &&
            (!impl_->worker_current(f.owner_worker, f.owner_boot) ||
             !impl_->source_current(f.source, f.source_boot)))
          f.state = FlowState::STALE;
        if (f.is_terminal() || flow_is_stale_or_superseded(f.state)) ended.push_back(fid);
        else ++impl_->active_flows_;
      }
      std::sort(ended.begin(), ended.end());
      impl_->flow_history_.clear();
      impl_->active_flows_ += ended.size();  // flow_ended counts each of them out
      for (const FlowId id : ended) impl_->flow_ended(id);
    }
    return true;
  } catch (const CorruptError&) {
    return false;
  }
}

}  // namespace congfabric
