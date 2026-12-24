// Congestion Fabric contract tests: what the engine and the coordinator promise
// about authority, exact accounting, evidence, actions, persistence and the wire.
// Usage: cf_contract [--only CASE]
#include "congestion_fabric/engine.hpp"
#include "congestion_fabric/persistence.hpp"
#include "congestion_fabric/protocol.hpp"
#include <cmath>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <iterator>
#include <limits>
#include <string>
#include <vector>
#ifdef CF_COORDINATOR_EXE
#include "coordinator_process.hpp"
#endif

using namespace congfabric;

namespace {

int failures = 0;
#define CHECK(x) \
  do { if (!(x)) { std::printf("FAIL %s (line %d)\n", #x, __LINE__); ++failures; return; } } while (0)

constexpr std::uint64_t kMax = std::numeric_limits<std::uint64_t>::max();
using K = MeasurementKind;
using P = MeasurementProvenance;

CapacityProfile capacity(double bps, double reserved = 0.0) {
  CapacityProfile c;
  c.set_theoretical(Rate(bps, BandwidthKind::THEORETICAL, P::REPORTED));
  if (reserved > 0.0) c.set_reserved(Rate(reserved, BandwidthKind::RESERVED, P::REPORTED));
  return c;
}
Measurement measured(K kind, double value, P provenance = P::REPORTED, std::uint64_t generation = 0) {
  Measurement m;
  m.kind = kind;
  m.value = value;
  m.provenance = provenance;
  m.generation = MeasurementGeneration(generation);
  return m;
}

// One domain of 100 bytes/s, worker 1 and source 1 with boot 1.
struct Lab {
  CongestionFabric eng;
  EntityRef<CongestionDomain> dom;
  explicit Lab(EngineLimits limits = {}, double bps = 100.0) : eng(limits) {
    dom = eng.create_domain(DomainKind::NETWORK_PATH, capacity(bps));
    eng.register_worker(WorkerId(1), WorkerBootId(1));
    eng.register_source(SourceId(1), SourceBootId(1));
  }
  FlowOptions options(std::uint64_t bytes) const {
    FlowOptions o;
    o.owner_worker = WorkerId(1);
    o.owner_boot = WorkerBootId(1);
    o.source = SourceId(1);
    o.source_boot = SourceBootId(1);
    o.domain = dom;
    o.traffic_class = TrafficClass::BULK_TRANSFER;
    o.expected_bytes = o.submitted_bytes = bytes;
    return o;
  }
  EntityRef<Flow> admitted(std::uint64_t bytes) {
    auto f = eng.declare_flow(options(bytes));
    eng.admit_flow(f);
    return f;
  }
  EntityRef<Flow> active(std::uint64_t bytes) {
    auto f = admitted(bytes);
    eng.start_flow(f, WorkerBootId(1));
    return f;
  }
  EntityRef<Flow> queued(std::uint64_t bytes) {
    auto f = admitted(bytes);
    eng.queue_flow(f);
    return f;
  }
  void load(double offered, double serviced, WorkerId w = {}, WorkerBootId b = {}) {
    eng.publish_measurement(dom.id, measured(K::OFFERED_BYTES_PER_SEC, offered), w, b);
    eng.publish_measurement(dom.id, measured(K::COMPLETED_BYTES_PER_SEC, serviced), w, b);
  }
  CongestionState state() { return eng.recompute_domain(dom.id).state; }
  bool fence() { return eng.fence_worker(WorkerId(1), WorkerBootId(1)); }
};

// ------------------------------------------------------------------ evidence
void measurement_kind_is_checked() {
  Lab lab;
  CHECK(!lab.eng.publish_measurement(lab.dom.id, measured(static_cast<K>(200), 1.0)));
}
void measurement_provenance_is_checked() {
  Lab lab;
  CHECK(!lab.eng.publish_measurement(lab.dom.id, measured(K::OFFERED_BYTES_PER_SEC, 1.0, static_cast<P>(99))));
}
void negative_load_is_refused() {
  Lab lab;
  CHECK(!lab.eng.publish_measurement(lab.dom.id, measured(K::OFFERED_BYTES_PER_SEC, -1.0)));
  CHECK(lab.eng.publish_measurement(lab.dom.id, measured(K::SERVICE_DEFICIT, -1.0)));
}
void older_measurement_is_refused() {
  Lab lab;
  CHECK(lab.eng.publish_measurement(lab.dom.id, measured(K::OFFERED_BYTES_PER_SEC, 90, P::REPORTED, 5)));
  CHECK(!lab.eng.publish_measurement(lab.dom.id, measured(K::OFFERED_BYTES_PER_SEC, 10, P::REPORTED, 3)));
  CHECK(lab.eng.snapshot(lab.dom.id).offered_bps == 90);
}
void measurement_set_counts_its_entries() {
  MeasurementSet set;
  CHECK(set.size() == 0);
  set.put(measured(K::BURST_RATE, 1));
  CHECK(set.size() == 1);
}
void no_evidence_is_unknown() {
  Lab lab;
  const auto a = lab.eng.assess_congestion(lab.dom.id);
  CHECK(a.state == CongestionState::UNKNOWN && !a.authoritative);
  lab.active(10);
  CHECK(lab.state() == CongestionState::UNKNOWN);
}
void fence_before_an_assessment_needs_revalidation() {
  Lab lab;
  lab.load(90, 90, WorkerId(1), WorkerBootId(1));
  CHECK(lab.fence());
  const auto a = lab.eng.assess_congestion(lab.dom.id);
  CHECK(a.state == CongestionState::REVALIDATION_REQUIRED && !a.authoritative);
}
void latency_of_a_dead_worker_is_withdrawn() {
  Lab lab;
  CHECK(lab.eng.publish_measurement(lab.dom.id, measured(K::QUEUEING_LATENCY, 9), WorkerId(1), WorkerBootId(1)));
  CHECK(lab.fence());
  CHECK(lab.eng.domain(lab.dom.id)->measurements.get(K::QUEUEING_LATENCY) == nullptr);
}
void restart_withdraws_every_measurement() {
  Lab lab;
  CHECK(lab.eng.publish_measurement(lab.dom.id, measured(K::UTILIZATION, 0.5)));
  CHECK(lab.eng.publish_measurement(lab.dom.id, measured(K::SERVICE_LATENCY, 1)));
  lab.eng.recover_dynamic_evidence();
  const CongestionDomain* d = lab.eng.domain(lab.dom.id);
  CHECK(d->measurements.get(K::SERVICE_LATENCY) == nullptr && d->utilisation_provenance == P::UNKNOWN);
}
void synthetic_load_is_not_measured() {
  Lab lab;
  lab.eng.publish_measurement(lab.dom.id, measured(K::OFFERED_BYTES_PER_SEC, 90, P::SYNTHETIC));
  lab.eng.publish_measurement(lab.dom.id, measured(K::COMPLETED_BYTES_PER_SEC, 90, P::MEASURED));
  CHECK(lab.eng.assess_congestion(lab.dom.id).provenance == P::SYNTHETIC);
}
void load_without_usable_capacity_saturates() {
  Lab lab;
  const auto full = lab.eng.create_domain(DomainKind::NIC_TX, capacity(100, 100));
  lab.eng.publish_measurement(full.id, measured(K::OFFERED_BYTES_PER_SEC, 50));
  lab.eng.publish_measurement(full.id, measured(K::COMPLETED_BYTES_PER_SEC, 0));
  CHECK(lab.eng.assess_congestion(full.id).state == CongestionState::SATURATED);
}
void a_short_latency_is_not_inflated() {
  Lab lab({}, 1e8);
  lab.queued(10);
  lab.load(5e7, 4.9e7);
  lab.eng.publish_measurement(lab.dom.id, measured(K::SERVICE_LATENCY, 1e-6));
  CHECK(lab.state() == CongestionState::QUEUEING);
  lab.eng.publish_measurement(lab.dom.id, measured(K::QUEUEING_LATENCY, 3e-6));
  CHECK(lab.state() == CongestionState::SEVERELY_CONGESTED);
}
void residual_names_the_layer_that_binds() {
  Lab lab;
  CapacityProfile c = capacity(100);
  c.set_measured_service(Rate(200, BandwidthKind::MEASURED_SERVICE, P::MEASURED));
  const auto d = lab.eng.create_domain(DomainKind::NIC_TX, c);
  const auto r = lab.eng.query_residual_capacity(d.id, 10);
  CHECK(r.residual_bps == 90 && r.kind == BandwidthKind::THEORETICAL && r.provenance == P::REPORTED);
}
void no_capacity_is_free_without_evidence() {
  Lab lab;
  lab.load(90, 90, WorkerId(1), WorkerBootId(1));
  lab.state();
  CHECK(lab.fence());
  CHECK(lab.eng.snapshot(lab.dom.id).residual_bps == 0.0);
}
void unlisted_capacity_is_refused() {
  CongestionFabric eng;
  CapacityProfile c;
  c.set_theoretical(Rate(100, static_cast<BandwidthKind>(77), P::REPORTED));
  CHECK(!eng.create_domain(DomainKind::NIC_TX, c).is_valid());
  CHECK(!eng.create_domain(static_cast<DomainKind>(77), capacity(100)).is_valid());
}

// ----------------------------------------------------------------- authority
void a_newer_boot_fences_the_replaced_one() {
  Lab lab;
  const auto f = lab.active(100);
  CHECK(lab.eng.register_worker(WorkerId(1), WorkerBootId(2)));
  CHECK(!lab.eng.flow_progress(f, WorkerBootId(1), 10));
  CHECK(lab.eng.flow(f.id)->state == FlowState::STALE);
}
void a_newer_source_fences_the_replaced_one() {
  Lab lab;
  const auto f = lab.active(100);
  CHECK(lab.eng.register_source(SourceId(1), SourceBootId(2)));
  CHECK(!lab.eng.flow_progress(f, WorkerBootId(1), 10));
}
void the_next_boot_registers_after_a_fence() {
  Lab lab;
  CHECK(lab.fence());
  CHECK(!lab.eng.register_worker(WorkerId(1), WorkerBootId(1)));
  CHECK(lab.eng.register_worker(WorkerId(1), WorkerBootId(2)));
}
void a_boot_that_never_registered_is_refused() {
  Lab lab;
  CHECK(lab.fence());
  FlowOptions o = lab.options(10);
  o.owner_boot = WorkerBootId(2);
  CHECK(!lab.eng.declare_flow(o).is_valid());
}
void a_fence_survives_a_restart() {
  Lab lab;
  CHECK(lab.fence());
  CHECK(lab.eng.save("cf_contract_fence.bin"));
  CongestionFabric again;
  CHECK(again.load("cf_contract_fence.bin"));
  std::remove("cf_contract_fence.bin");
  CHECK(!again.declare_flow(lab.options(10)).is_valid());
  CHECK(!again.register_worker(WorkerId(1), WorkerBootId(1)));
  CHECK(again.register_worker(WorkerId(1), WorkerBootId(2)));
}
void registration_is_all_or_nothing() {
  Lab lab;
  CHECK(!lab.eng.register_incarnation(WorkerId(2), WorkerBootId(1), SourceId(1), SourceBootId(1)));
  CHECK(lab.eng.register_incarnation(WorkerId(2), WorkerBootId(1), SourceId(2), SourceBootId(1)));
}
void loading_never_takes_authority_back() {
  Lab old;
  CHECK(old.eng.save("cf_contract_old.bin"));
  Lab lab;
  lab.eng.create_domain(DomainKind::NIC_TX, capacity(1));
  const auto last = lab.eng.create_domain(DomainKind::NIC_TX, capacity(1));
  CHECK(lab.eng.advance_epoch(CoordinatorEpoch(5)));
  CHECK(lab.eng.register_worker(WorkerId(1), WorkerBootId(9)));
  CHECK(lab.eng.load("cf_contract_old.bin"));
  std::remove("cf_contract_old.bin");
  CHECK(lab.eng.epoch() == CoordinatorEpoch(5));
  CHECK(!lab.eng.register_worker(WorkerId(1), WorkerBootId(9)));
  CHECK(lab.eng.create_domain(DomainKind::NIC_TX, capacity(1)).id > last.id);
}

// ----------------------------------------------------------- flow accounting
void a_stale_reference_cannot_advance_a_flow() {
  Lab lab;
  const auto f = lab.admitted(10);
  CHECK(lab.eng.advance_flow_generation(f, FlowGeneration(2)));
  CHECK(!lab.eng.advance_flow_generation(f, FlowGeneration(3)));
  CHECK(lab.eng.flow(f.id)->ref.generation == FlowGeneration(2));
}
void an_advanced_flow_stays_in_its_domain() {
  Lab lab;
  const auto f = lab.queued(10);
  CHECK(lab.eng.snapshot(lab.dom.id).queued_bytes == 10);
  CHECK(lab.eng.advance_flow_generation(f, FlowGeneration(2)));
  CHECK(lab.eng.snapshot(lab.dom.id).queued_bytes == 10);
}
void a_live_owner_takes_its_flow_back() {
  Lab lab;
  const auto f = lab.active(100);
  CHECK(lab.eng.flow_progress(f, WorkerBootId(1), 40));
  lab.eng.recover_dynamic_evidence();
  CHECK(!lab.eng.flow_progress(f, WorkerBootId(1), 10));
  CHECK(lab.eng.revalidate_flow(f, WorkerBootId(1)));
  CHECK(lab.eng.admit_flow(f));
  CHECK(lab.eng.start_flow(f, WorkerBootId(1)));
  CHECK(lab.eng.flow(f.id)->in_flight_bytes.value() == 60);
  CHECK(lab.eng.domain(lab.dom.id)->flows.size() == 1);
  CHECK(lab.eng.flow_complete(f, WorkerBootId(1)));
  CHECK(lab.eng.flow(f.id)->completed_bytes.value() == 100);
}
void a_dead_owner_cannot_take_a_flow_back() {
  Lab lab;
  const auto f = lab.active(100);
  CHECK(lab.fence());
  CHECK(lab.eng.advance_flow_generation(f, FlowGeneration(2)));
  CHECK(!lab.eng.revalidate_flow(lab.eng.flow(f.id)->ref, WorkerBootId(1)));
  CHECK(lab.eng.flow(f.id)->state == FlowState::REVALIDATION_REQUIRED);
}
void stale_flows_do_not_use_up_the_limit() {
  EngineLimits limits;
  limits.max_active_flows = 1;
  Lab lab(limits);
  lab.active(10);
  CHECK(!lab.eng.declare_flow(lab.options(10)).is_valid());
  CHECK(lab.fence());
  CHECK(lab.eng.live_flow_count() == 0);
  CHECK(lab.eng.register_worker(WorkerId(1), WorkerBootId(3)));
  FlowOptions o = lab.options(10);
  o.owner_boot = WorkerBootId(3);
  CHECK(lab.eng.declare_flow(o).is_valid());
}
void live_flows_are_counted_after_a_restart() {
  Lab lab;
  lab.active(10);
  CHECK(lab.eng.save("cf_contract_live.bin"));
  CongestionFabric again;
  CHECK(again.load("cf_contract_live.bin"));
  std::remove("cf_contract_live.bin");
  CHECK(again.live_flow_count() == 1);
}
void ended_flows_leave_the_history() {
  EngineLimits limits;
  limits.max_flow_history = 2;
  Lab lab(limits);
  std::vector<EntityRef<Flow>> flows;
  for (int i = 0; i < 5; ++i) {
    flows.push_back(lab.active(10));
    CHECK(lab.eng.flow_complete(flows.back(), WorkerBootId(1)));
  }
  const auto live = lab.active(10);
  CHECK(lab.eng.flow(flows[0].id) == nullptr);
  CHECK(lab.eng.flow(flows[4].id) != nullptr && lab.eng.flow(live.id) != nullptr);
  CHECK(lab.eng.domain(lab.dom.id)->flows.size() == 3);
}
void only_bytes_in_flight_complete() {
  Lab lab;
  const auto f = lab.queued(100);
  CHECK(!lab.eng.flow_progress(f, WorkerBootId(1), 10));
  CHECK(lab.eng.start_flow(f, WorkerBootId(1)));
  CHECK(lab.eng.flow(f.id)->completed_bytes.value() + lab.eng.flow(f.id)->in_flight_bytes.value() == 100);
}
void a_cancelled_flow_settles_every_byte() {
  Lab lab;
  const auto f = lab.active(1000);
  CHECK(lab.eng.flow_progress(f, WorkerBootId(1), 400));
  CHECK(lab.eng.flow_cancel(f, WorkerBootId(1), 100));
  CHECK(lab.eng.flow(f.id)->cancelled_bytes.value() == 600);
}
void the_domain_generation_is_checked() {
  Lab lab;
  FlowOptions o = lab.options(10);
  o.domain.generation = CongestionDomainGeneration(7);
  CHECK(!lab.eng.declare_flow(o).is_valid());
}
void what_cannot_be_stored_is_refused() {
  Lab lab;
  FlowOptions weight = lab.options(10), priority = lab.options(10), kind = lab.options(10);
  weight.fairness.weight = 0.0;
  priority.priority = std::nan("");
  kind.traffic_class = static_cast<TrafficClass>(200);
  CHECK(!lab.eng.declare_flow(weight).is_valid());
  CHECK(!lab.eng.declare_flow(priority).is_valid());
  CHECK(!lab.eng.declare_flow(kind).is_valid());
}
void queued_bytes_do_not_wrap() {
  EngineLimits limits;
  limits.max_queued_bytes = kMax;
  Lab lab(limits);
  lab.queued(1ULL << 63);
  lab.queued(1ULL << 63);
  CHECK(lab.eng.snapshot(lab.dom.id).queued_bytes == kMax);
}
void the_queue_limit_counts_bytes() {
  EngineLimits limits;
  limits.max_queued_bytes = 100;
  Lab lab(limits);
  CHECK(lab.eng.queue_flow(lab.admitted(60)));
  CHECK(!lab.eng.queue_flow(lab.admitted(41)));
  CHECK(lab.eng.queue_flow(lab.admitted(40)));
}

// ------------------------------------------------------- bottleneck, fairness
void a_healthy_path_has_no_bottleneck() {
  Lab lab;
  lab.load(50, 50);
  const auto b = lab.eng.identify_bottleneck({lab.dom.id});
  CHECK(!b.domain.id.is_valid() && b.explanation.find("within capacity") != std::string::npos);
}
void a_path_without_evidence_is_not_called_healthy() {
  Lab lab;
  const auto b = lab.eng.identify_bottleneck({lab.dom.id, CongestionDomainId(99)});
  CHECK(!b.domain.id.is_valid() && b.explanation.find("2 of 2") != std::string::npos);
}
void the_deficit_is_a_rate() {
  Lab lab;
  lab.queued(1000);
  lab.load(60, 50);
  const auto b = lab.eng.identify_bottleneck({lab.dom.id});
  CHECK(b.domain == lab.dom && b.deficit_bps == 10);
}
void the_path_limit_is_enforced() {
  EngineLimits limits;
  limits.max_path_length = 2;
  Lab lab(limits);
  lab.load(90, 10);
  CHECK(lab.eng.identify_bottleneck({lab.dom.id, lab.dom.id}).domain == lab.dom);
  CHECK(!lab.eng.identify_bottleneck({lab.dom.id, lab.dom.id, lab.dom.id}).domain.id.is_valid());
}
void shares_follow_the_model_of_the_flow() {
  Lab lab;
  for (const double w : {3.0, 1.0}) {
    FlowOptions o = lab.options(10);
    o.fairness.model = FairnessModel::WEIGHTED_SHARE;
    o.fairness.weight = w;
    lab.eng.admit_flow(lab.eng.declare_flow(o));
  }
  const auto r = lab.eng.evaluate_fairness(lab.dom.id);
  CHECK(r.model == FairnessModel::WEIGHTED_SHARE && r.shares.size() == 2);
  CHECK(r.shares[0].target_share_bps == 75 && r.shares[1].target_share_bps == 25);
}
void shares_never_exceed_the_capacity() {
  Lab lab;
  for (const double guarantee : {80.0, 0.0}) {
    FlowOptions o = lab.options(10);
    o.fairness.model = FairnessModel::MINIMUM_GUARANTEED_SHARE;
    o.fairness.minimum_guarantee_bps = guarantee;
    lab.eng.admit_flow(lab.eng.declare_flow(o));
  }
  const auto r = lab.eng.evaluate_fairness(lab.dom.id);
  CHECK(r.shares.size() == 2);
  CHECK(r.shares[0].target_share_bps == 80 && std::abs(r.shares[1].target_share_bps - 20) < 1e-9);
}
void a_protected_flow_keeps_its_guarantee() {
  Lab lab;
  for (const bool critical : {true, false}) {
    FlowOptions o = lab.options(10);
    o.fairness.model = FairnessModel::PROTECTED_LATENCY_CRITICAL_SHARE;
    o.fairness.minimum_guarantee_bps = 70;
    o.fairness.latency_critical_protected = critical;
    lab.eng.admit_flow(lab.eng.declare_flow(o));
  }
  const auto r = lab.eng.evaluate_fairness(lab.dom.id);
  CHECK(r.shares.size() == 2);
  CHECK(r.shares[0].target_share_bps == 70 && std::abs(r.shares[1].target_share_bps - 30) < 1e-9);
}
void a_fair_share_is_not_starvation() {
  Lab lab;
  for (int i = 0; i < 30; ++i) lab.eng.flow_progress(lab.active(10), WorkerBootId(1), 5);
  lab.load(90, 90);
  for (const FairnessShare& s : lab.eng.evaluate_fairness(lab.dom.id).shares) CHECK(!s.starved);
}
void a_stale_flow_is_not_the_contributor() {
  Lab lab;
  lab.active(100);
  CHECK(lab.fence());
  CHECK(!lab.eng.snapshot(lab.dom.id).dominant_contributor.is_valid());
}

// -------------------------------------------------------- episodes and actions
void an_episode_outlives_lost_evidence() {
  Lab lab;
  lab.load(150, 60, WorkerId(1), WorkerBootId(1));
  CHECK(lab.state() == CongestionState::SATURATED);
  CHECK(lab.fence());
  lab.state();
  CHECK(lab.eng.current_episode(lab.dom.id)->open && lab.eng.episode_history(lab.dom.id).empty());
}
void an_episode_keeps_its_peak() {
  Lab lab;
  const auto f = lab.queued(10);
  lab.load(150, 60);
  CHECK(lab.state() == CongestionState::CONGESTED);
  CHECK(lab.eng.start_flow(f, WorkerBootId(1)));
  CHECK(lab.state() == CongestionState::SATURATED);
  const CongestionEpisode* e = lab.eng.current_episode(lab.dom.id);
  CHECK(e->peak_state == CongestionState::CONGESTED && e->peak_backlog_bytes == 10 && e->peak_ms != 0);
}
void lost_evidence_asks_for_revalidation() {
  Lab lab;
  CHECK(lab.eng.register_worker(WorkerId(2), WorkerBootId(1)));
  lab.eng.publish_measurement(lab.dom.id, measured(K::OFFERED_BYTES_PER_SEC, 150), WorkerId(2), WorkerBootId(1));
  lab.eng.publish_measurement(lab.dom.id, measured(K::COMPLETED_BYTES_PER_SEC, 60), WorkerId(1), WorkerBootId(1));
  lab.state();
  CHECK(lab.fence());
  const auto a = lab.eng.eval_backpressure(lab.dom.id);
  CHECK(a.intent == ActionIntent::REVALIDATE && a.target_domain == lab.dom);
}
void an_action_follows_the_current_load() {
  Lab lab;
  lab.load(150, 60);
  CHECK(lab.state() == CongestionState::SATURATED);
  lab.load(50, 40);
  CHECK(lab.eng.eval_backpressure(lab.dom.id).intent == ActionIntent::NO_ACTION);
}
BackpressureAction action_of(Lab& lab, ActionIntent intent) {
  lab.load(250, 60);
  lab.state();
  BackpressureAction a = lab.eng.eval_backpressure(lab.dom.id);
  a.intent = intent;
  a.validity_window_ms = 0;  // until it is lifted
  return a;
}
void an_applied_action_bounds_admission() {
  Lab lab;
  const auto f = lab.eng.declare_flow(lab.options(10));
  BackpressureAction a = action_of(lab, ActionIntent::PAUSE_NEW_TRAFFIC);
  CHECK(lab.eng.apply_local_shaping(lab.dom.id, a));
  CHECK(!lab.eng.admit_flow(f) && lab.eng.flow(f.id)->state == FlowState::DECLARED);
  a.intent = ActionIntent::ALLOW;
  a.generation = a.generation.next();
  CHECK(lab.eng.apply_local_shaping(lab.dom.id, a));
  CHECK(lab.eng.admit_flow(f));
}
void a_limited_domain_admits_its_envelope() {
  Lab lab;  // 100 effective, deficit 190: nothing is left to admit
  const auto f = lab.eng.declare_flow(lab.options(10));
  CHECK(lab.eng.apply_local_shaping(lab.dom.id, action_of(lab, ActionIntent::ADMIT_LIMITED)));
  CHECK(!lab.eng.admit_flow(f));
}
void an_action_is_applied_once() {
  Lab lab;
  const BackpressureAction a = action_of(lab, ActionIntent::THROTTLE);
  CHECK(lab.eng.apply_local_shaping(lab.dom.id, a));
  CHECK(!lab.eng.apply_local_shaping(lab.dom.id, a));
}
void an_action_of_another_domain_is_refused() {
  Lab lab;
  const auto other = lab.eng.create_domain(DomainKind::NIC_TX, capacity(100));
  CHECK(!lab.eng.apply_local_shaping(other.id, action_of(lab, ActionIntent::THROTTLE)));
}
void an_action_of_an_ended_epoch_is_refused() {
  Lab lab;
  const BackpressureAction a = action_of(lab, ActionIntent::THROTTLE);
  CHECK(lab.eng.advance_epoch(CoordinatorEpoch(2)));
  CHECK(!lab.eng.apply_local_shaping(lab.dom.id, a));
}
void an_action_without_its_evidence_is_refused() {
  Lab lab;
  const BackpressureAction a = action_of(lab, ActionIntent::THROTTLE);
  lab.eng.recover_dynamic_evidence();
  CHECK(!lab.eng.apply_local_shaping(lab.dom.id, a));
}

// --------------------------------------------------------------- persistence
std::vector<std::uint8_t> payload_of(const char* path) {
  std::ifstream in(path, std::ios::binary);
  std::vector<std::uint8_t> b((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
  return b.size() < 28 ? std::vector<std::uint8_t>{} : std::vector<std::uint8_t>(b.begin() + 24, b.end() - 4);
}
void write_state(const char* path, std::uint32_t version, const std::vector<std::uint8_t>& payload) {
  persist::Writer w;
  w.raw(reinterpret_cast<const std::uint8_t*>(persist::kMagic), 8);
  w.u32(version);
  w.u64(payload.size());
  persist::Writer len;
  len.u64(payload.size());
  w.u32(len.crc());
  w.bytes(payload);
  w.u32(persist::crc32(payload.data(), payload.size()));
  std::ofstream(path, std::ios::binary).write(reinterpret_cast<const char*>(w.data().data()), static_cast<std::streamsize>(w.size()));
}
std::size_t find_f64(const std::vector<std::uint8_t>& b, double v) {
  persist::Writer w;
  w.f64(v);
  for (std::size_t i = 0; i + 8 <= b.size(); ++i)
    if (std::memcmp(b.data() + i, w.data().data(), 8) == 0) return i;
  return b.size();
}
void an_episode_from_before_a_reboot_can_be_closed() {
  const char* path = "cf_contract_reboot.bin";
  Lab lab;
  lab.load(150, 60);
  lab.state();
  CHECK(lab.eng.save(path));
  // The clock of the machine starts again: the stored start lies in its future.
  std::vector<std::uint8_t> p = payload_of(path);
  persist::Writer was, later;
  was.u64(lab.eng.current_episode(lab.dom.id)->start_ms);
  later.u64(1ULL << 60);
  for (std::size_t i = 0; i + 8 <= p.size(); ++i)
    if (std::memcmp(p.data() + i, was.data().data(), 8) == 0) std::memcpy(p.data() + i, later.data().data(), 8);
  write_state(path, persist::kVersion, p);
  CongestionFabric again;
  CHECK(again.load(path));
  again.publish_measurement(lab.dom.id, measured(K::OFFERED_BYTES_PER_SEC, 10));
  again.publish_measurement(lab.dom.id, measured(K::COMPLETED_BYTES_PER_SEC, 10));
  again.recompute_domain(lab.dom.id);
  CHECK(again.episode_history(lab.dom.id).size() == 1);
  CHECK(again.save(path));
  CongestionFabric third;
  const bool loaded = third.load(path);
  std::remove(path);
  CHECK(loaded);
}
void an_unlisted_fairness_model_is_corrupt() {
  const char* path = "cf_contract_model.bin";
  Lab lab;
  FlowOptions o = lab.options(10);
  o.deadline_ms = 12345.678;
  CHECK(lab.eng.declare_flow(o).is_valid());
  CHECK(lab.eng.save(path));
  std::vector<std::uint8_t> p = payload_of(path);
  const std::size_t at = find_f64(p, 12345.678);
  CHECK(at + 8 < p.size());
  p[at + 8] = 99;  // the model follows the deadline
  write_state(path, persist::kVersion, p);
  CongestionFabric again;
  const bool loaded = again.load(path);
  std::remove(path);
  CHECK(!loaded);
}
void a_used_id_is_never_issued_again() {
  const char* path = "cf_contract_ids.bin";
  Lab lab;
  CHECK(lab.eng.save(path));
  std::vector<std::uint8_t> p = payload_of(path);
  const std::size_t trailer = persist::kVersion >= 2 ? 8 : 0;
  p[p.size() - trailer - 32] = 1;  // the next domain id, although domain 1 exists
  write_state(path, persist::kVersion, p);
  CongestionFabric again;
  const bool loaded = again.load(path);
  std::remove(path);
  CHECK(!loaded);
}
void version_1_is_read() {
  const char* path = "cf_contract_v1.bin";
  Lab lab;
  const auto f = lab.active(100);
  CHECK(lab.eng.save(path));
  std::vector<std::uint8_t> p = payload_of(path);
  if (persist::kVersion >= 2) p.resize(p.size() - 8);  // version 1 has no fences
  write_state(path, 1, p);
  CongestionFabric again;
  const bool loaded = again.load(path);
  std::remove(path);
  CHECK(loaded && again.flow(f.id) != nullptr && again.domain_count() == 1);
}
void the_same_state_gives_the_same_bytes() {
  std::vector<std::uint8_t> bytes[2];
  for (int i = 0; i < 2; ++i) {
    CongestionFabric eng;
    for (std::uint64_t w = 1; w <= 20; ++w) eng.register_worker(WorkerId(i == 0 ? w : 21 - w), WorkerBootId(1));
    CHECK(eng.save("cf_contract_order.bin"));
    bytes[i] = payload_of("cf_contract_order.bin");
  }
  std::remove("cf_contract_order.bin");
  CHECK(!bytes[0].empty() && bytes[0] == bytes[1]);
}
void an_oversized_frame_is_not_sent() {
  proto::Frame f;
  f.type = proto::MessageType::HELLO;
  f.body.resize(static_cast<std::size_t>(proto::kMaxFrameBody) + 1);
  bool refused = false;
  try { (void)proto::encode_frame(f); } catch (const persist::CorruptError&) { refused = true; }
  CHECK(refused);
}

// --------------------------------------------------------------- coordinator
#ifdef CF_COORDINATOR_EXE
using cf_test::Connection;
using cf_test::Process;
using proto::MessageType;
using persist::Writer;

const std::string kCoordinator = CF_COORDINATOR_EXE;
const std::string kWorker = CF_WORKER_EXE;

std::vector<std::uint8_t> numbers(std::initializer_list<std::uint64_t> values) {
  Writer w;
  for (const std::uint64_t v : values) w.u64(v);
  return w.data();
}
std::vector<std::uint8_t> publication(std::uint64_t domain, std::uint8_t kind, double value) {
  Writer w;
  w.u64(domain); w.u8(kind); w.f64(value); w.u8(static_cast<std::uint8_t>(P::REPORTED)); w.f64(1.0);
  return w.data();
}
bool register_as(Connection& c, std::uint64_t worker, std::uint64_t boot, std::uint64_t source, std::uint64_t sboot) {
  const proto::Frame r = c.ask(MessageType::REGISTER, numbers({worker, boot, source, sboot}));
  return r.type == MessageType::REGISTER_ACK && r.body.size() == 1 && r.body[0] == 1;
}
std::uint64_t create_domain(Connection& c, std::uint8_t kind = static_cast<std::uint8_t>(DomainKind::NETWORK_PATH)) {
  Writer w;
  w.u8(kind);
  w.u8(static_cast<std::uint8_t>(BandwidthKind::THEORETICAL)); w.f64(100);
  w.u8(static_cast<std::uint8_t>(BandwidthKind::CONFIGURED)); w.f64(100);
  const proto::Frame r = c.ask(MessageType::CREATE_DOMAIN, w.data());
  persist::Reader rd(r.body);
  return r.type == MessageType::DOMAIN_CREATED && rd.u8() == 1 ? rd.u64() : 0;
}
// Declares, admits and starts flow 1 of the worker in domain 1.
bool start_flow(Connection& c, std::uint64_t worker, std::uint64_t boot) {
  Writer w;
  for (const std::uint64_t v : {worker, boot, worker, boot}) w.u64(v);
  w.u8(static_cast<std::uint8_t>(TrafficClass::BULK_TRANSFER));
  w.u64(1); w.u64(1); w.u64(100); w.u64(100);
  for (int i = 0; i < 5; ++i) w.f64(0);
  w.u8(static_cast<std::uint8_t>(P::REPORTED));
  const proto::Frame r = c.ask(MessageType::DECLARE_FLOW, w.data());
  return r.type == MessageType::FLOW_DECLARED && !r.body.empty() && r.body[0] == 1 &&
         c.ask(MessageType::ADMIT, numbers({1, 1})).type == MessageType::OK &&
         c.ask(MessageType::START, numbers({1, 1, boot})).type == MessageType::OK;
}

void the_wire_checks_the_measurement_kind() {
  Process server;
  Connection c(server.start_coordinator(kCoordinator, ""));
  CHECK(c.open() && register_as(c, 1, 1, 1, 1));
  const std::uint64_t d = create_domain(c);
  CHECK(d != 0);
  CHECK(c.ask(MessageType::PUBLISH_MEASUREMENT, publication(d, 200, 1)).type == MessageType::NACK);
  CHECK(c.ask(MessageType::PUBLISH_MEASUREMENT, publication(d, 0, 1)).type == MessageType::OK);
}
void the_wire_checks_the_domain_kind() {
  Process server;
  Connection c(server.start_coordinator(kCoordinator, ""));
  CHECK(c.open());
  CHECK(create_domain(c, 200) == 0);
  CHECK(create_domain(c) != 0);
}
void another_protocol_version_ends_the_session() {
  Process server;
  Connection c(server.start_coordinator(kCoordinator, ""));
  CHECK(c.open());
  std::vector<std::uint8_t> bytes = proto::encode_frame({MessageType::QUERY_CONGESTION, numbers({1})});
  bytes[4] = 9;
  CHECK(c.send_bytes(bytes) && c.closed_by_peer());
}
void trailing_bytes_are_refused() {
  Process server;
  Connection c(server.start_coordinator(kCoordinator, ""));
  CHECK(c.open());
  CHECK(c.ask(MessageType::REGISTER, numbers({1, 1, 1, 1, 7})).type == MessageType::NACK);
  CHECK(register_as(c, 1, 1, 1, 1));
}
void a_refused_session_acts_for_nobody() {
  Process server;
  const auto port = server.start_coordinator(kCoordinator, "");
  Connection live(port), replay(port);
  CHECK(live.open() && replay.open());
  CHECK(register_as(live, 1, 5, 1, 5) && create_domain(live) == 1 && start_flow(live, 1, 5));
  CHECK(!register_as(replay, 1, 5, 1, 5));
  CHECK(replay.ask(MessageType::PROGRESS, numbers({1, 1, 5, 10})).type == MessageType::NACK);
  CHECK(replay.ask(MessageType::COMPLETE, numbers({1, 1, 5})).type == MessageType::NACK);
  CHECK(live.ask(MessageType::PROGRESS, numbers({1, 1, 5, 10})).type == MessageType::OK);
}
void a_worker_changes_its_own_flows_only() {
  Process server;
  const auto port = server.start_coordinator(kCoordinator, "");
  Connection owner(port), other(port);
  CHECK(owner.open() && other.open());
  CHECK(register_as(owner, 1, 1, 1, 1) && create_domain(owner) == 1 && start_flow(owner, 1, 1));
  CHECK(register_as(other, 2, 1, 2, 1));
  CHECK(other.ask(MessageType::CANCEL, numbers({1, 1, 1, 100})).type == MessageType::NACK);
  CHECK(other.ask(MessageType::FENCE_WORKER, numbers({1, 1})).type == MessageType::NACK);
  CHECK(owner.ask(MessageType::COMPLETE, numbers({1, 1, 1})).type == MessageType::OK);
}
void a_session_speaks_for_one_worker() {
  Process server;
  Connection c(server.start_coordinator(kCoordinator, ""));
  CHECK(c.open() && register_as(c, 1, 1, 1, 1));
  CHECK(!register_as(c, 2, 1, 2, 1));
}
void a_half_registration_leaves_nothing() {
  Process server;
  const auto port = server.start_coordinator(kCoordinator, "");
  Connection first(port), second(port);
  CHECK(first.open() && second.open() && register_as(first, 1, 1, 1, 1));
  CHECK(!register_as(second, 2, 1, 1, 1));  // source 1 is taken
  CHECK(register_as(second, 2, 1, 2, 1));
}
void a_client_does_not_choose_the_file() {
  std::remove("cf_contract_stolen.bin");
  Process server;
  Connection c(server.start_coordinator(kCoordinator, ""));
  CHECK(c.open());
  Writer path;
  path.str("cf_contract_stolen.bin");
  const auto type = c.ask(MessageType::SAVE, path.data()).type;
  const bool written = std::ifstream("cf_contract_stolen.bin").good();
  std::remove("cf_contract_stolen.bin");
  CHECK(type == MessageType::NACK && !written);
}
void a_damaged_state_is_not_replaced() {
  const char* path = "cf_contract_damaged.bin";
  std::ofstream(path, std::ios::binary) << "not a state";
  Process server;
  const auto port = server.start_coordinator(kCoordinator, "--state cf_contract_damaged.bin");
  const bool refused = port == 0 && server.wait() != 0;
  server.kill();
  std::ifstream in(path, std::ios::binary);
  const std::string left((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
  in.close();
  std::remove(path);
  CHECK(refused && left == "not a state");
}
void a_registration_survives_a_crash() {
  const char* path = "cf_contract_crash.bin";
  std::remove(path);
  bool first = false, replay = true, next = false;
  {
    Process server;
    Connection c(server.start_coordinator(kCoordinator, "--state cf_contract_crash.bin"));
    first = c.open() && register_as(c, 1, 5, 1, 5);
    server.kill();
  }
  {
    Process server;
    Connection c(server.start_coordinator(kCoordinator, "--state cf_contract_crash.bin"));
    if (c.open()) {
      replay = register_as(c, 1, 5, 1, 5);
      next = register_as(c, 1, 6, 1, 6);
    }
  }
  std::remove(path);
  CHECK(first && !replay && next);
}
void a_restart_begins_an_epoch() {
  const char* path = "cf_contract_epoch.bin";
  std::remove(path);
  std::string line;
  for (int run = 0; run < 2; ++run) {
    Process server;
    Connection c(server.start_coordinator(kCoordinator, "--state cf_contract_epoch.bin"));
    if (!c.open() || c.ask(MessageType::SHUTDOWN, {}).type != MessageType::OK || server.wait() != 0) break;
    line = server.line_with("loaded state");
  }
  std::remove(path);
  CHECK(line.find("(epoch 2)") != std::string::npos);
}
void wrong_arguments_are_refused() {
  for (const char* args : {"--port 70000", "--port 12x", "--port 0 --sate file"}) {
    Process server;
    CHECK(server.run(kCoordinator, args) && server.port_or_exit() == 0 && server.wait() == 2);
  }
  Process worker;
  CHECK(worker.run(kWorker, "--port 1 --scenario query --domain 1x") && worker.wait() == 2);
}
void a_refused_measurement_is_a_failure() {
  Process server;
  const auto port = server.start_coordinator(kCoordinator, "");
  CHECK(port != 0);
  Process worker;
  CHECK(worker.run(kWorker, "--port " + std::to_string(port) + " --scenario measure --domain 99"));
  CHECK(worker.wait() == 1);
}
#endif

struct Case {
  const char* name;
  void (*run)();
};
#define CASE(name) {#name, name}
const Case kCases[] = {
    CASE(measurement_kind_is_checked), CASE(measurement_provenance_is_checked), CASE(negative_load_is_refused),
    CASE(older_measurement_is_refused), CASE(measurement_set_counts_its_entries), CASE(no_evidence_is_unknown),
    CASE(fence_before_an_assessment_needs_revalidation), CASE(latency_of_a_dead_worker_is_withdrawn),
    CASE(restart_withdraws_every_measurement), CASE(synthetic_load_is_not_measured),
    CASE(load_without_usable_capacity_saturates), CASE(a_short_latency_is_not_inflated),
    CASE(residual_names_the_layer_that_binds), CASE(no_capacity_is_free_without_evidence),
    CASE(unlisted_capacity_is_refused), CASE(a_newer_boot_fences_the_replaced_one),
    CASE(a_newer_source_fences_the_replaced_one), CASE(the_next_boot_registers_after_a_fence),
    CASE(a_boot_that_never_registered_is_refused), CASE(a_fence_survives_a_restart),
    CASE(registration_is_all_or_nothing), CASE(loading_never_takes_authority_back),
    CASE(a_stale_reference_cannot_advance_a_flow), CASE(an_advanced_flow_stays_in_its_domain),
    CASE(a_live_owner_takes_its_flow_back), CASE(a_dead_owner_cannot_take_a_flow_back),
    CASE(stale_flows_do_not_use_up_the_limit), CASE(live_flows_are_counted_after_a_restart),
    CASE(ended_flows_leave_the_history), CASE(only_bytes_in_flight_complete),
    CASE(a_cancelled_flow_settles_every_byte), CASE(the_domain_generation_is_checked),
    CASE(what_cannot_be_stored_is_refused), CASE(queued_bytes_do_not_wrap), CASE(the_queue_limit_counts_bytes),
    CASE(a_healthy_path_has_no_bottleneck), CASE(a_path_without_evidence_is_not_called_healthy),
    CASE(the_deficit_is_a_rate), CASE(the_path_limit_is_enforced), CASE(shares_follow_the_model_of_the_flow),
    CASE(shares_never_exceed_the_capacity), CASE(a_protected_flow_keeps_its_guarantee),
    CASE(a_fair_share_is_not_starvation), CASE(a_stale_flow_is_not_the_contributor),
    CASE(an_episode_outlives_lost_evidence), CASE(an_episode_keeps_its_peak),
    CASE(lost_evidence_asks_for_revalidation), CASE(an_action_follows_the_current_load),
    CASE(an_applied_action_bounds_admission), CASE(a_limited_domain_admits_its_envelope),
    CASE(an_action_is_applied_once), CASE(an_action_of_another_domain_is_refused),
    CASE(an_action_of_an_ended_epoch_is_refused), CASE(an_action_without_its_evidence_is_refused),
    CASE(an_episode_from_before_a_reboot_can_be_closed), CASE(an_unlisted_fairness_model_is_corrupt),
    CASE(a_used_id_is_never_issued_again), CASE(version_1_is_read), CASE(the_same_state_gives_the_same_bytes),
    CASE(an_oversized_frame_is_not_sent),
#ifdef CF_COORDINATOR_EXE
    CASE(the_wire_checks_the_measurement_kind), CASE(the_wire_checks_the_domain_kind),
    CASE(another_protocol_version_ends_the_session), CASE(trailing_bytes_are_refused),
    CASE(a_refused_session_acts_for_nobody), CASE(a_worker_changes_its_own_flows_only),
    CASE(a_session_speaks_for_one_worker), CASE(a_half_registration_leaves_nothing),
    CASE(a_client_does_not_choose_the_file), CASE(a_damaged_state_is_not_replaced),
    CASE(a_registration_survives_a_crash), CASE(a_restart_begins_an_epoch), CASE(wrong_arguments_are_refused),
    CASE(a_refused_measurement_is_a_failure),
#endif
};

}  // namespace

int main(int argc, char** argv) {
  std::setvbuf(stdout, nullptr, _IONBF, 0);
  const std::string only = argc == 3 && std::strcmp(argv[1], "--only") == 0 ? argv[2] : "";
  if (argc != 1 && only.empty()) return 2;
#ifdef CF_COORDINATOR_EXE
  if (!net::init()) return 2;
#endif
  int ran = 0;
  for (const Case& c : kCases) {
    if (!only.empty() && only != c.name) continue;
    const int before = failures;
    c.run();
    ++ran;
    if (failures != before) std::printf("  in %s\n", c.name);
  }
  std::printf("cf_contract: cases=%d failures=%d\n", ran, failures);
  return ran > 0 && failures == 0 ? 0 : 1;
}
