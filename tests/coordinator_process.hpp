// Helpers for tests that talk to the real programs: a child process whose output
// is read as it comes, and a client connection. Children end with the test.
#pragma once
#include "congestion_fabric/net.hpp"
#include "congestion_fabric/protocol.hpp"
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

// The Windows headers define it; the protocol has an enumerator of that name.
#ifdef ERROR
#undef ERROR
#endif

namespace cf_test {

class Process {
 public:
  Process() = default;
  Process(const Process&) = delete;
  Process& operator=(const Process&) = delete;
  ~Process() {
    kill();
    if (reader_.joinable()) reader_.join();
    if (pipe_ != nullptr) CloseHandle(pipe_);
  }

  bool run(const std::string& exe, const std::string& args) {
    SECURITY_ATTRIBUTES inherit{};
    inherit.nLength = sizeof(inherit);
    inherit.bInheritHandle = TRUE;
    HANDLE write = nullptr;
    if (!CreatePipe(&pipe_, &write, &inherit, 0)) return false;
    SetHandleInformation(pipe_, HANDLE_FLAG_INHERIT, 0);
    STARTUPINFOA si{};
    si.cb = sizeof(si);
    si.dwFlags = STARTF_USESTDHANDLES;
    si.hStdOutput = write;
    si.hStdError = write;
    PROCESS_INFORMATION pi{};
    const std::string line = "\"" + exe + "\" " + args;
    std::vector<char> cmd(line.begin(), line.end());
    cmd.push_back('\0');
    const BOOL started = CreateProcessA(nullptr, cmd.data(), nullptr, nullptr, TRUE,
                                        CREATE_SUSPENDED | CREATE_NO_WINDOW, nullptr, nullptr, &si, &pi);
    CloseHandle(write);
    if (!started) return false;
    AssignProcessToJobObject(job(), pi.hProcess);
    ResumeThread(pi.hThread);
    CloseHandle(pi.hThread);
    process_ = pi.hProcess;
    reader_ = std::thread([this] { read_output(); });
    return true;
  }

  // Starts a coordinator on a free port and returns that port; 0 if it ended.
  std::uint16_t start_coordinator(const std::string& exe, const std::string& args) {
    return run(exe, "--port 0 " + args) ? port_or_exit() : std::uint16_t{0};
  }
  std::uint16_t port_or_exit() {
    const std::string key = "listening on 127.0.0.1:";
    std::unique_lock<std::mutex> lock(mutex_);
    changed_.wait(lock, [&] { return ended_ || (output_.find(key) != std::string::npos &&
                                                output_.find('\n', output_.find(key)) != std::string::npos); });
    const std::size_t at = output_.find(key);
    return at == std::string::npos ? std::uint16_t{0}
                                   : static_cast<std::uint16_t>(std::stoul(output_.substr(at + key.size())));
  }
  // The line that contains the text, once the child has ended.
  std::string line_with(const std::string& text) {
    std::unique_lock<std::mutex> lock(mutex_);
    changed_.wait(lock, [&] { return ended_; });
    const std::size_t at = output_.find(text);
    return at == std::string::npos ? "" : output_.substr(at, output_.find('\n', at) - at);
  }

  void kill() {
    if (process_ == nullptr) return;
    TerminateProcess(process_, 1);
    wait();
  }
  // Waits for the child to end and returns its exit code.
  unsigned long wait() {
    DWORD code = 0;
    if (process_ == nullptr) return code;
    WaitForSingleObject(process_, INFINITE);
    GetExitCodeProcess(process_, &code);
    CloseHandle(process_);
    process_ = nullptr;
    return code;
  }

 private:
  void read_output() {
    char buf[512];
    DWORD n = 0;
    while (ReadFile(pipe_, buf, sizeof(buf), &n, nullptr) && n > 0) {
      std::lock_guard<std::mutex> lock(mutex_);
      output_.append(buf, n);
      changed_.notify_all();
    }
    std::lock_guard<std::mutex> lock(mutex_);
    ended_ = true;
    changed_.notify_all();
  }
  static HANDLE job() {
    static const HANDLE j = [] {
      HANDLE h = CreateJobObjectA(nullptr, nullptr);
      JOBOBJECT_EXTENDED_LIMIT_INFORMATION limit{};
      limit.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
      SetInformationJobObject(h, JobObjectExtendedLimitInformation, &limit, sizeof(limit));
      return h;
    }();
    return j;
  }

  HANDLE process_ = nullptr;
  HANDLE pipe_ = nullptr;
  std::thread reader_;
  std::mutex mutex_;
  std::condition_variable changed_;
  std::string output_;
  bool ended_ = false;
};

class Connection {
 public:
  explicit Connection(std::uint16_t port)
      : socket_(port == 0 ? INVALID_SOCKET : congfabric::net::connect_socket(port)) {}
  Connection(const Connection&) = delete;
  Connection& operator=(const Connection&) = delete;
  ~Connection() {
    if (open()) congfabric::net::close_socket(socket_);
  }
  bool open() const { return socket_ != INVALID_SOCKET; }

  bool send_bytes(const std::vector<std::uint8_t>& bytes) {
    return congfabric::net::write_all(socket_, reinterpret_cast<const char*>(bytes.data()), bytes.size());
  }
  // Sends one request and returns the answer; type ERROR when there is none.
  congfabric::proto::Frame ask(congfabric::proto::MessageType type, const std::vector<std::uint8_t>& body) {
    using namespace congfabric;
    const proto::Frame none{proto::MessageType::ERROR, {}};
    if (!send_bytes(proto::encode_frame({type, body}))) return none;
    std::vector<std::uint8_t> frame(proto::kHeaderBytes);
    if (!net::read_exact(socket_, reinterpret_cast<char*>(frame.data()), frame.size())) return none;
    std::uint32_t length = 0;
    for (int i = 0; i < 4; ++i) length |= static_cast<std::uint32_t>(frame[6 + static_cast<std::size_t>(i)]) << (8 * i);
    if (length > proto::kMaxFrameBody) return none;
    frame.resize(proto::kHeaderBytes + length + proto::kCrcBytes);
    if (!net::read_exact(socket_, reinterpret_cast<char*>(frame.data()) + proto::kHeaderBytes, length + proto::kCrcBytes))
      return none;
    try {
      return proto::decode_frame(frame.data(), frame.size());
    } catch (const persist::CorruptError&) {
      return none;
    }
  }
  // True when the peer ends the connection without sending anything more.
  bool closed_by_peer() {
    char c = 0;
    return ::recv(socket_, &c, 1, 0) <= 0;
  }

 private:
  SOCKET socket_;
};

}  // namespace cf_test
