// Congestion Fabric reference coordinator.
// Runs the authoritative CongestionFabric engine behind the framed TCP protocol,
// serves workers, and persists state for restart recovery.
#include "congestion_fabric/engine.hpp"
#include "congestion_fabric/net.hpp"
#include "congestion_fabric/protocol.hpp"
#include "congestion_fabric/types.hpp"
#include <algorithm>
#include <atomic>
#include <charconv>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <functional>
#include <list>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

using namespace congfabric;
using congfabric::persist::Reader;
using congfabric::persist::Writer;

namespace {

std::atomic<bool> g_stop{false};
std::string g_state;  // the state file; empty when the coordinator keeps none

// Track live client sockets and the listener so shutdown can unblock sessions
// instead of waiting forever on a join.
std::mutex g_sock_mtx;
std::vector<SOCKET> g_socks;
SOCKET g_listener = INVALID_SOCKET;

void reg_sock(SOCKET s) { std::lock_guard<std::mutex> lk(g_sock_mtx); g_socks.push_back(s); }
// True when the socket was still registered: the caller closes it. A socket
// that shutdown has closed already is not closed a second time.
bool unreg_sock(SOCKET s) {
  std::lock_guard<std::mutex> lk(g_sock_mtx);
  auto it = std::find(g_socks.begin(), g_socks.end(), s);
  if (it == g_socks.end()) return false;
  g_socks.erase(it);
  return true;
}
// Stops accepting and ends every session but the one that asked for it.
void stop_serving(SOCKET keep) {
  std::lock_guard<std::mutex> lk(g_sock_mtx);
  g_stop.store(true);
  if (g_listener != INVALID_SOCKET) net::close_socket(g_listener);
  g_listener = INVALID_SOCKET;
  for (SOCKET x : g_socks) if (x != keep) net::close_socket(x);
  g_socks.erase(std::remove_if(g_socks.begin(), g_socks.end(), [&](SOCKET x) { return x != keep; }),
                g_socks.end());
}

// Writes the state file, when there is one. Who may act is durable before it is
// acknowledged, so a restart after a crash does not accept a replaced boot.
bool persist_state(const CongestionFabric& eng) {
  if (g_state.empty()) return true;
  if (eng.save(g_state)) return true;
  std::fprintf(stderr, "coordinator: cannot write state to %s\n", g_state.c_str());
  return false;
}

bool recv_frame(SOCKET s, proto::Frame& out) {
  char hdr[proto::kHeaderBytes];
  if (!net::read_exact(s, hdr, proto::kHeaderBytes)) { std::fprintf(stderr, "recv: hdr fail\n"); return false; }
  if (std::memcmp(hdr, proto::kMagic, 4) != 0) { std::fprintf(stderr, "recv: bad magic %02x%02x%02x%02x\n", (unsigned char)hdr[0],(unsigned char)hdr[1],(unsigned char)hdr[2],(unsigned char)hdr[3]); return false; }
  std::uint8_t ver = static_cast<std::uint8_t>(hdr[4]);
  if (ver != proto::kVersion) { std::fprintf(stderr, "recv: unsupported protocol version %u\n", (unsigned)ver); return false; }
  std::uint8_t type = static_cast<std::uint8_t>(hdr[5]);
  std::uint32_t body_len = 0;
  for (int i = 0; i < 4; ++i) body_len |= static_cast<std::uint32_t>(static_cast<std::uint8_t>(hdr[6 + i])) << (8 * i);
  if (body_len > proto::kMaxFrameBody) { std::fprintf(stderr, "recv: oversized len %u\n", (unsigned)body_len); return false; }
  std::vector<std::uint8_t> body(body_len);
  if (body_len && !net::read_exact(s, reinterpret_cast<char*>(body.data()), body_len))
    { std::fprintf(stderr, "recv: body fail\n"); return false; }
  char crc_buf[4];
  if (!net::read_exact(s, crc_buf, 4)) { std::fprintf(stderr, "recv: crc read fail\n"); return false; }
  std::uint32_t stored = 0;
  for (int i = 0; i < 4; ++i) stored |= static_cast<std::uint32_t>(static_cast<std::uint8_t>(crc_buf[i])) << (8 * i);
  std::uint32_t expect = proto::body_crc(type, body.data(), body_len);
  if (!proto::validate_crc(type, body.data(), body_len, stored)) {
    std::fprintf(stderr, "recv: crc mismatch type=%u len=%u stored=%08x expect=%08x bytes=", (unsigned)type, (unsigned)body_len, (unsigned)stored, (unsigned)expect);
    for (std::size_t i = 0; i < proto::kHeaderBytes; ++i) std::fprintf(stderr, "%02x", (unsigned char)hdr[i]);
    std::fprintf(stderr, "|");
    for (std::size_t i = 0; i < body.size(); ++i) std::fprintf(stderr, "%02x", body[i]);
    std::fprintf(stderr, "|%02x%02x%02x%02x\n", (unsigned char)crc_buf[0], (unsigned char)crc_buf[1], (unsigned char)crc_buf[2], (unsigned char)crc_buf[3]);
    return false;
  }
  out.type = static_cast<proto::MessageType>(type);
  out.body = std::move(body);
  return true;
}

bool send_frame(SOCKET s, proto::MessageType type, const std::vector<std::uint8_t>& body) {
  proto::Frame f;
  f.type = type;
  f.body = body;
  auto bytes = proto::encode_frame(f);
  return net::write_all(s, reinterpret_cast<const char*>(bytes.data()), bytes.size());
}

void ok(SOCKET s) { send_frame(s, proto::MessageType::OK, {}); }
void nack(SOCKET s) { send_frame(s, proto::MessageType::NACK, {}); }

// What a session may do follows from its registration.
struct Session {
  WorkerId worker;           // the incarnation this session registered
  WorkerBootId boot;
  bool refused{false};       // its last registration was refused: a replay

  // A worker acts for itself only. An unregistered client acts for the
  // incarnation it names, a refused one for nobody.
  bool may_act_for(WorkerId w) const { return !refused && (!worker.is_valid() || worker == w); }
};

bool may_change(const Session& session, const CongestionFabric& eng, const EntityRef<Flow>& ref) {
  return !session.refused &&
         (!session.worker.is_valid() || eng.flow_belongs_to(ref, session.worker, session.boot));
}

EntityRef<Flow> rd_flow_ref(Reader& r) {
  EntityRef<Flow> ref;
  ref.id = FlowId(r.u64());
  ref.generation = FlowGeneration(r.u64());
  return ref;
}

void handle(SOCKET s, CongestionFabric& eng, proto::Frame& f, Session& session) {
  try {
    Reader r(f.body);
    switch (f.type) {
      case proto::MessageType::HELLO: {
        std::string name = r.str();
        (void)name;
        r.finish();
        ok(s);
        break;
      }
      case proto::MessageType::REGISTER: {
        WorkerId w(r.u64());
        WorkerBootId b(r.u64());
        SourceId s1(r.u64());
        SourceBootId s2(r.u64());
        r.finish();
        // A session speaks for one worker; it cannot turn into another one and
        // leave the first without anybody who fences it.
        bool accepted = (!session.worker.is_valid() || session.worker == w) &&
                        eng.register_incarnation(w, b, s1, s2);
        if (accepted && !persist_state(eng)) {
          eng.fence_worker(w, b);
          accepted = false;
        }
        // Only an accepted registration binds this session to the incarnation: a
        // rejected one must not fence the live incarnation when it disconnects,
        // nor act under its boot.
        if (accepted) {
          session.worker = w;
          session.boot = b;
        }
        session.refused = !accepted;
        Writer body;
        body.u8(accepted ? 1 : 0);
        send_frame(s, proto::MessageType::REGISTER_ACK, body.data());
        break;
      }
      case proto::MessageType::CREATE_DOMAIN: {
        DomainKind kind = static_cast<DomainKind>(r.u8());
        BandwidthKind tk = static_cast<BandwidthKind>(r.u8());
        double tbps = r.f64();
        BandwidthKind ck = static_cast<BandwidthKind>(r.u8());
        double cbps = r.f64();
        r.finish();
        CapacityProfile cap;
        cap.set_theoretical(Rate(tbps, tk, MeasurementProvenance::REPORTED));
        cap.set_configured(Rate(cbps, ck, MeasurementProvenance::REPORTED));
        auto dom = eng.create_domain(kind, cap);
        Writer body;
        body.u8(dom.id.is_valid() ? 1 : 0);
        body.u64(dom.id.value());
        body.u64(dom.generation.value());
        send_frame(s, proto::MessageType::DOMAIN_CREATED, body.data());
        break;
      }
      case proto::MessageType::DECLARE_FLOW: {
        FlowOptions o;
        o.owner_worker = WorkerId(r.u64());
        o.owner_boot = WorkerBootId(r.u64());
        o.source = SourceId(r.u64());
        o.source_boot = SourceBootId(r.u64());
        o.traffic_class = static_cast<TrafficClass>(r.u8());
        auto did = CongestionDomainId(r.u64());
        auto dgen = Generation<CongestionDomainTag>(r.u64());
        o.domain.id = did;
        o.domain.generation = dgen;
        o.expected_bytes = r.u64();
        o.submitted_bytes = r.u64();
        o.priority = r.f64();
        o.latency_sensitivity = r.f64();
        o.throughput_target_bps = r.f64();
        o.burst_allowance_bytes = r.f64();
        o.deadline_ms = r.f64();
        o.provenance = static_cast<MeasurementProvenance>(r.u8());
        r.finish();
        auto fl = session.may_act_for(o.owner_worker) ? eng.declare_flow(o) : EntityRef<Flow>{};
        Writer body;
        body.u8(fl.id.is_valid() ? 1 : 0);
        body.u64(fl.id.value());
        body.u64(fl.generation.value());
        send_frame(s, proto::MessageType::FLOW_DECLARED, body.data());
        break;
      }
      case proto::MessageType::ADMIT: {
        const EntityRef<Flow> ref = rd_flow_ref(r);
        r.finish();
        if (may_change(session, eng, ref) && eng.admit_flow(ref)) ok(s); else nack(s);
        break;
      }
      case proto::MessageType::QUEUE: {
        const EntityRef<Flow> ref = rd_flow_ref(r);
        r.finish();
        if (may_change(session, eng, ref) && eng.queue_flow(ref)) ok(s); else nack(s);
        break;
      }
      case proto::MessageType::START: {
        const EntityRef<Flow> ref = rd_flow_ref(r);
        WorkerBootId b(r.u64());
        r.finish();
        if (may_change(session, eng, ref) && eng.start_flow(ref, b)) ok(s); else nack(s);
        break;
      }
      case proto::MessageType::PROGRESS: {
        const EntityRef<Flow> ref = rd_flow_ref(r);
        WorkerBootId b(r.u64());
        std::uint64_t delta = r.u64();
        r.finish();
        if (may_change(session, eng, ref) && eng.flow_progress(ref, b, delta)) ok(s); else nack(s);
        break;
      }
      case proto::MessageType::COMPLETE: {
        const EntityRef<Flow> ref = rd_flow_ref(r);
        WorkerBootId b(r.u64());
        r.finish();
        if (may_change(session, eng, ref) && eng.flow_complete(ref, b)) ok(s); else nack(s);
        break;
      }
      case proto::MessageType::CANCEL: {
        const EntityRef<Flow> ref = rd_flow_ref(r);
        WorkerBootId b(r.u64());
        std::uint64_t cancelled = r.u64();
        r.finish();
        if (may_change(session, eng, ref) && eng.flow_cancel(ref, b, cancelled)) ok(s); else nack(s);
        break;
      }
      case proto::MessageType::PUBLISH_MEASUREMENT: {
        CongestionDomainId d(r.u64());
        Measurement m;
        m.kind = static_cast<MeasurementKind>(r.u8());
        m.value = r.f64();
        m.provenance = static_cast<MeasurementProvenance>(r.u8());
        m.confidence = r.f64();
        r.finish();
        // Live measurement publication requires an authoritative, registered
        // worker (fresh boot). A stale or unregistered session is rejected.
        if (session.refused || !session.worker.is_valid()) { nack(s); break; }
        if (eng.publish_measurement(d, m, session.worker, session.boot)) ok(s); else nack(s);
        break;
      }
      case proto::MessageType::QUERY_CONGESTION: {
        CongestionDomainId d(r.u64());
        r.finish();
        CongestionAssessment a = eng.recompute_domain(d);
        DomainSnapshot snap = eng.snapshot(d);
        Writer body;
        body.u8(static_cast<std::uint8_t>(a.state));
        body.u8(static_cast<std::uint8_t>(a.provenance));
        body.f64(a.score);
        body.u8(a.authoritative ? 1 : 0);
        body.u8(snap.offered_bps > 0 ? 1 : 0);
        body.f64(snap.offered_bps);
        body.f64(snap.serviced_bps);
        body.f64(snap.effective_bps);
        body.f64(snap.residual_bps);
        send_frame(s, proto::MessageType::CONGESTION_UPDATE, body.data());
        break;
      }
      case proto::MessageType::QUERY_BOTTLENECK: {
        std::uint64_t n = r.bounded_count(1024);
        std::vector<CongestionDomainId> path;
        for (std::uint64_t i = 0; i < n; ++i) path.push_back(CongestionDomainId(r.u64()));
        r.finish();
        BottleneckResult br = eng.identify_bottleneck(path);
        Writer body;
        body.u8(br.domain.id.is_valid() ? 1 : 0);
        body.u64(br.domain.id.value());
        body.f64(br.deficit_bps);
        body.str(br.explanation);
        send_frame(s, proto::MessageType::BOTTLENECK, body.data());
        break;
      }
      case proto::MessageType::QUERY_RESIDUAL: {
        CongestionDomainId d(r.u64());
        double offered = r.f64();
        r.finish();
        ResidualCapacityResult res = eng.query_residual_capacity(d, offered);
        Writer body;
        body.u8(res.has_capacity ? 1 : 0);
        body.f64(res.effective_bps);
        body.f64(res.residual_bps);
        send_frame(s, proto::MessageType::RESIDUAL, body.data());
        break;
      }
      case proto::MessageType::APPLY_SHAPING: {
        CongestionDomainId d(r.u64());
        BackpressureAction action;
        action.intent = static_cast<ActionIntent>(r.u8());
        action.generation = BackpressureGeneration(r.u64());
        action.expected_benefit_bps = r.f64();
        r.finish();
        if (!session.refused && eng.apply_local_shaping(d, action)) ok(s); else nack(s);
        break;
      }
      case proto::MessageType::FENCE_WORKER: {
        WorkerId w(r.u64());
        WorkerBootId b(r.u64());
        r.finish();
        if (session.may_act_for(w) && eng.fence_worker(w, b) && persist_state(eng)) ok(s); else nack(s);
        break;
      }
      case proto::MessageType::INVALIDATE_SOURCE: {
        SourceId s1(r.u64());
        SourceBootId s2(r.u64());
        r.finish();
        if (!session.refused && eng.fence_source(s1, s2) && persist_state(eng)) ok(s); else nack(s);
        break;
      }
      case proto::MessageType::ADVANCE_GENERATION: {
        const EntityRef<Flow> ref = rd_flow_ref(r);
        FlowGeneration next(r.u64());
        r.finish();
        if (may_change(session, eng, ref) && eng.advance_flow_generation(ref, next)) ok(s); else nack(s);
        break;
      }
      case proto::MessageType::REVALIDATE: {
        const EntityRef<Flow> ref = rd_flow_ref(r);
        WorkerBootId b(r.u64());
        r.finish();
        if (may_change(session, eng, ref) && eng.revalidate_flow(ref, b)) ok(s); else nack(s);
        break;
      }
      case proto::MessageType::SAVE: {
        std::string path = r.str();
        r.finish();
        // Clients ask for the state file to be written; they never choose which
        // file of this machine is overwritten.
        if (!g_state.empty() && (path.empty() || path == g_state) && persist_state(eng)) ok(s); else nack(s);
        break;
      }
      case proto::MessageType::SHUTDOWN: {
        r.finish();
        ok(s);
        stop_serving(s);
        break;
      }
      default:
        nack(s);
        break;
    }
  } catch (const std::exception&) {
    nack(s);
  }
}

void serve(SOCKET s, CongestionFabric& eng, std::atomic<bool>& done) {
  reg_sock(s);
  Session session;
  proto::Frame f;
  while (!g_stop.load() && recv_frame(s, f)) {
    handle(s, eng, f, session);
  }
  // Real worker death: the peer's socket dropped. Fence the worker so its
  // exclusive flow evidence becomes STALE and no completion is invented. A newer
  // incarnation that has registered meanwhile is not affected.
  if (session.worker.is_valid() && eng.fence_worker(session.worker, session.boot)) {
    persist_state(eng);
    std::fprintf(stderr, "coordinator: worker %llu boot %llu disconnected; fenced\n",
                 (unsigned long long)session.worker.value(), (unsigned long long)session.boot.value());
  }
  if (unreg_sock(s)) net::close_socket(s);
  done.store(true);
}

struct Client {
  std::atomic<bool> done{false};
  std::thread thread;
};

bool parse_port(const char* text, std::uint16_t& port) {
  const char* end = text + std::strlen(text);
  const auto [stop, error] = std::from_chars(text, end, port);
  return error == std::errc() && stop == end && text != end;
}

}  // namespace

int main(int argc, char** argv) {
  std::uint16_t port = 0;
  bool have_port = false;
  bool usage_ok = true;
  for (int i = 1; i < argc; ++i) {
    const std::string a = argv[i];
    if (a == "--port" && i + 1 < argc) usage_ok = (have_port = parse_port(argv[++i], port)) && usage_ok;
    else if (a == "--state" && i + 1 < argc && argv[i + 1][0] != '\0') g_state = argv[++i];
    else usage_ok = false;
  }
  if (!usage_ok || !have_port) {
    std::fprintf(stderr, "usage: cfcoordinator --port P [--state FILE]\n"
                         "       port 0 picks a free port; the port in use is printed\n");
    return 2;
  }
  if (!net::init()) { std::fprintf(stderr, "winsock init failed\n"); return 2; }

  CongestionFabric eng;
  if (!g_state.empty()) {
    std::error_code ec;
    if (std::filesystem::exists(g_state, ec) || ec) {
      // A state file that cannot be read is not replaced by an empty one.
      if (!eng.load(g_state)) {
        std::fprintf(stderr, "coordinator: cannot load state from %s\n", g_state.c_str());
        net::cleanup();
        return 2;
      }
      // Decisions made before the restart belong to the epoch that ended.
      if (!eng.advance_epoch(eng.epoch().next())) {
        std::fprintf(stderr, "coordinator: no newer epoch is left\n");
        net::cleanup();
        return 2;
      }
      std::fprintf(stderr, "coordinator: loaded state from %s (epoch %llu)\n", g_state.c_str(),
                   (unsigned long long)eng.epoch().value());
    }
    if (!persist_state(eng)) { net::cleanup(); return 2; }
  }

  SOCKET listener = net::listen_socket(port);
  if (listener == INVALID_SOCKET) { std::fprintf(stderr, "listen failed on %u\n", port); net::cleanup(); return 2; }
  g_listener = listener;
  std::fprintf(stderr, "coordinator: listening on 127.0.0.1:%u\n", net::bound_port(listener));

  std::list<Client> clients;
  while (!g_stop.load()) {
    SOCKET c = ::accept(listener, nullptr, nullptr);
    clients.remove_if([](Client& old) {
      if (!old.done.load()) return false;
      old.thread.join();
      return true;
    });
    if (c == INVALID_SOCKET) {
      if (g_stop.load()) break;
      if (WSAGetLastError() == WSAECONNRESET) continue;  // that client gave up
      std::fprintf(stderr, "accept failed\n");
      stop_serving(INVALID_SOCKET);
      break;
    }
    std::fprintf(stderr, "coordinator: connection accepted\n");
    Client& client = clients.emplace_back();
    client.thread = std::thread(serve, c, std::ref(eng), std::ref(client.done));
  }
  for (Client& client : clients) client.thread.join();

  const bool saved = persist_state(eng);
  std::fprintf(stderr, "coordinator: shutting down\n");
  if (!saved) { net::cleanup(); return 1; }
  net::cleanup();
  return 0;
}
