// Copyright 2026 Davoo / dolphin_davoo Contributors
// SPDX-License-Identifier: GPL-2.0-or-later

#include "Core/DAV/DavIpc.h"

#include <algorithm>
#include <atomic>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
using dav_socket_t = SOCKET;
static constexpr dav_socket_t DAV_INVALID_SOCKET = INVALID_SOCKET;
#else
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>
using dav_socket_t = int;
static constexpr dav_socket_t DAV_INVALID_SOCKET = -1;
#endif

#include <fmt/format.h>
#include <json.hpp>

#include "Common/CommonTypes.h"
#include "Common/Event.h"
#include "Common/FileUtil.h"
#include "Common/Image.h"
#include "Common/Logging/Log.h"
#include "Common/Thread.h"
#include "Core/Core.h"
#include "Core/GeckoCode.h"
#include "Core/HW/CPU.h"
#include "Core/HW/Memmap.h"
#include "Core/Host.h"
#include "Core/PowerPC/JitInterface.h"
#include "Core/PowerPC/PowerPC.h"
#include "Core/State.h"
#include "Core/System.h"
#include "InputCommon/GCPadStatus.h"
#include "VideoCommon/FrameDumper.h"

namespace DAV
{
namespace
{

using json = nlohmann::json;

inline bool HasKey(const json& obj, const char* key)
{
  return obj.is_object() && obj.find(key) != obj.end();
}

bool GetIntArg(const json& obj, const char* key, int default_val, int& out_val, std::string& err)
{
  if (!HasKey(obj, key))
  {
    out_val = default_val;
    return true;
  }
  const json& v = obj[key];
  if (v.is_number_integer() || v.is_number_unsigned())
  {
    const s64 raw = v.get<s64>();
    if (raw < std::numeric_limits<int>::min() || raw > std::numeric_limits<int>::max())
    {
      err = std::string("'") + key + "' integer out of range.";
      return false;
    }
    out_val = static_cast<int>(raw);
    return true;
  }
  if (v.is_number_float())
  {
    const double raw = v.get<double>();
    if (raw < static_cast<double>(std::numeric_limits<int>::min()) ||
        raw > static_cast<double>(std::numeric_limits<int>::max()))
    {
      err = std::string("'") + key + "' number out of range.";
      return false;
    }
    out_val = static_cast<int>(raw);
    return true;
  }
  err = std::string("'") + key + "' must be an integer.";
  return false;
}

bool GetBoolArg(const json& obj, const char* key, bool default_val, bool& out_val, std::string& err)
{
  if (!HasKey(obj, key))
  {
    out_val = default_val;
    return true;
  }
  const json& v = obj[key];
  if (!v.is_boolean())
  {
    err = std::string("'") + key + "' must be a boolean.";
    return false;
  }
  out_val = v.get<bool>();
  return true;
}

bool GetStringArg(const json& obj, const char* key, const std::string& default_val,
                  std::string& out_val, std::string& err)
{
  if (!HasKey(obj, key))
  {
    out_val = default_val;
    return true;
  }
  const json& v = obj[key];
  if (!v.is_string())
  {
    err = std::string("'") + key + "' must be a string.";
    return false;
  }
  out_val = v.get<std::string>();
  return true;
}

struct PadOverride
{
  bool active = false;
  GCPadStatus pad = {};
};

struct DavEventItem
{
  u64 frame = 0;
  std::string type;
  std::string text;
};

struct WaitUntilState
{
  bool active = false;
  bool matched = false;
  u32 mem1_offset = 0;
  int size = 4;
  u64 mask = 0xFFFFFFFFFFFFFFFFULL;
  bool has_mask = false;
  u64 target_value = 0;
  u64 last_value = 0;
  std::string op = "eq";
  int max_frames = 600;
  int advanced = 0;
};

constexpr size_t MAX_EVENT_QUEUE = 512;

std::atomic<bool> s_running{false};
std::atomic<u16> s_port{0};
std::atomic<dav_socket_t> s_listen_sock{DAV_INVALID_SOCKET};
std::atomic<dav_socket_t> s_client_sock{DAV_INVALID_SOCKET};
std::thread s_server_thread;

std::atomic<u64> s_frame_count{0};
std::atomic<int> s_step_remaining{0};
std::atomic<int> s_step_advanced{0};
std::atomic<bool> s_want_frame_cache{false};
std::atomic<bool> s_screenshot_armed{false};

Common::Event s_step_done_event;
Common::Event s_wait_done_event;
Common::Event s_frame_cached_event;

std::mutex s_pad_mutex;
PadOverride s_pad_overrides[4];

std::mutex s_wait_mutex;
WaitUntilState s_wait_state;

std::mutex s_frame_mutex;
bool s_has_cached_frame = false;
int s_cached_w = 0;
int s_cached_h = 0;
std::vector<u8> s_cached_pixels;

std::mutex s_event_mutex;
std::deque<DavEventItem> s_events;

std::mutex s_server_url_mutex;
std::string s_slippi_server_override;

void CloseSocket(dav_socket_t sock)
{
  if (sock == DAV_INVALID_SOCKET)
    return;
#ifdef _WIN32
  closesocket(sock);
#else
  close(sock);
#endif
}

std::string BytesToHex(const u8* data, size_t len)
{
  static const char kHex[] = "0123456789abcdef";
  std::string out;
  out.reserve(len * 2);
  for (size_t i = 0; i < len; ++i)
  {
    out.push_back(kHex[(data[i] >> 4) & 0xF]);
    out.push_back(kHex[data[i] & 0xF]);
  }
  return out;
}

bool ParseHexString(const std::string& raw, std::vector<u8>& out, std::string& err)
{
  std::string s = raw;
  if (s.size() >= 2 && s[0] == '0' && (s[1] == 'x' || s[1] == 'X'))
    s = s.substr(2);
  if (s.empty() || (s.size() % 2) != 0)
  {
    err = "Hex payload must have a non-empty even number of hex characters.";
    return false;
  }
  out.clear();
  out.reserve(s.size() / 2);
  for (size_t i = 0; i < s.size(); i += 2)
  {
    const char hi = s[i];
    const char lo = s[i + 1];
    if (!std::isxdigit(static_cast<unsigned char>(hi)) ||
        !std::isxdigit(static_cast<unsigned char>(lo)))
    {
      err = "Hex payload contains non-hex characters.";
      return false;
    }
    unsigned int val = 0;
    std::stringstream ss;
    ss << std::hex << s.substr(i, 2);
    ss >> val;
    out.push_back(static_cast<u8>(val & 0xFF));
  }
  return true;
}

bool ParseAddressArg(const json& val, u32& out_addr, std::string& err)
{
  if (val.is_number_unsigned() || val.is_number_integer())
  {
    const s64 signed_val = val.get<s64>();
    if (signed_val < 0 || signed_val > 0xFFFFFFFFLL)
    {
      err = "Address integer out of 32-bit range.";
      return false;
    }
    out_addr = static_cast<u32>(signed_val);
    return true;
  }
  if (val.is_string())
  {
    const std::string s = val.get<std::string>();
    if (s.empty() || s[0] == '-')
    {
      err = "Invalid address string: " + s;
      return false;
    }
    errno = 0;
    char* endptr = nullptr;
    const unsigned long long parsed = std::strtoull(s.c_str(), &endptr, 0);
    if (errno != 0 || endptr == s.c_str() || *endptr != '\0' || parsed > 0xFFFFFFFFULL)
    {
      err = "Invalid address string: " + s;
      return false;
    }
    out_addr = static_cast<u32>(parsed);
    return true;
  }
  err = "'addr' must be a hex string or unsigned integer.";
  return false;
}

bool ParseU64Arg(const json& val, u64& out_val, std::string& err)
{
  if (val.is_boolean())
  {
    out_val = val.get<bool>() ? 1ULL : 0ULL;
    return true;
  }
  if (val.is_number_unsigned() || val.is_number_integer())
  {
    out_val = static_cast<u64>(val.get<s64>());
    return true;
  }
  if (val.is_string())
  {
    const std::string s = val.get<std::string>();
    if (s.empty())
    {
      err = "Empty integer value.";
      return false;
    }
    errno = 0;
    char* endptr = nullptr;
    const unsigned long long parsed = std::strtoull(s.c_str(), &endptr, 0);
    if (errno != 0 || endptr == s.c_str() || *endptr != '\0')
    {
      err = "Invalid numeric string: " + s;
      return false;
    }
    out_val = static_cast<u64>(parsed);
    return true;
  }
  err = "Expected integer value.";
  return false;
}

bool ValidateMem1Range(Core::System& system, u32 addr, size_t size, u32& out_offset,
                       std::string& err)
{
  auto& mem = system.GetMemory();
  if (!mem.IsInitialized() || mem.GetRAM() == nullptr)
  {
    err = "MEM1 is not initialized yet.";
    return false;
  }
  if (size == 0)
  {
    err = "Memory access size must be > 0.";
    return false;
  }
  // Accept cached 0x80xxxxxx, uncached 0xC0xxxxxx, or physical 0x00xxxxxx addresses in MEM1.
  const u32 top = addr & 0xE0000000u;
  if (addr >= 0x80000000u && top != 0x80000000u && top != 0xC0000000u)
  {
    err = fmt::format("Address 0x{:08X} is outside GameCube MEM1.", addr);
    return false;
  }
  const u32 offset = addr & 0x1FFFFFFFu;
  const u32 ram_size = mem.GetRamSizeReal();
  if (offset >= ram_size || size > static_cast<size_t>(ram_size - offset))
  {
    err = fmt::format("Address 0x{:08X} + {} bytes exceeds MEM1 bounds.", addr, size);
    return false;
  }
  out_offset = offset;
  return true;
}

u64 ReadMemBigEndianUint(Core::System& system, u32 offset, int size)
{
  const u8* ptr = system.GetMemory().GetRAM() + offset;
  u64 val = 0;
  for (int i = 0; i < size; ++i)
    val = (val << 8) | ptr[i];
  return val;
}

bool EvalWaitOp(u64 actual, u64 target, const std::string& op)
{
  if (op == "eq")
    return actual == target;
  if (op == "ne")
    return actual != target;
  if (op == "lt")
    return actual < target;
  if (op == "lte")
    return actual <= target;
  if (op == "gt")
    return actual > target;
  if (op == "gte")
    return actual >= target;
  return actual == target;
}

bool RunOnHostAndWait(std::function<void(Core::System&)> fn, int timeout_ms = 5000)
{
  auto done = std::make_shared<Common::Event>();
  Core::QueueHostJob(
      [fn = std::move(fn), done](Core::System& sys) {
        fn(sys);
        done->Set();
      },
      true);
  return done->WaitFor(std::chrono::milliseconds(timeout_ms));
}

bool WaitUntilCoreReady(int timeout_ms = 20000)
{
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
  auto& sys = Core::System::GetInstance();
  while (s_running.load() && std::chrono::steady_clock::now() < deadline)
  {
    if (Core::IsRunning(sys) && sys.GetMemory().IsInitialized())
      return true;
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  return Core::IsRunning(sys) && sys.GetMemory().IsInitialized();
}

u8 ClampU8(int v)
{
  if (v < 0)
    return 0;
  if (v > 255)
    return 255;
  return static_cast<u8>(v);
}

bool ApplyPadJson(const json& pad_json, GCPadStatus& out_pad, std::string& err)
{
  if (!pad_json.is_object())
  {
    err = "'pad' must be a JSON object.";
    return false;
  }
  out_pad = {};
  out_pad.isConnected = true;
  out_pad.stickX = GCPadStatus::MAIN_STICK_CENTER_X;
  out_pad.stickY = GCPadStatus::MAIN_STICK_CENTER_Y;
  out_pad.substickX = GCPadStatus::C_STICK_CENTER_X;
  out_pad.substickY = GCPadStatus::C_STICK_CENTER_Y;

  if (HasKey(pad_json, "buttons"))
  {
    const json& btns = pad_json["buttons"];
    if (!btns.is_array())
    {
      err = "'pad.buttons' must be an array.";
      return false;
    }
    for (const auto& item : btns)
    {
      if (!item.is_string())
        continue;
      std::string name = item.get<std::string>();
      std::transform(name.begin(), name.end(), name.begin(),
                     [](unsigned char ch) { return static_cast<char>(std::toupper(ch)); });
      if (name == "START" || name == "PAUSE")
        out_pad.button |= PAD_BUTTON_START;
      else if (name == "A")
        out_pad.button |= PAD_BUTTON_A;
      else if (name == "B")
        out_pad.button |= PAD_BUTTON_B;
      else if (name == "X")
        out_pad.button |= PAD_BUTTON_X;
      else if (name == "Y")
        out_pad.button |= PAD_BUTTON_Y;
      else if (name == "Z")
        out_pad.button |= PAD_TRIGGER_Z;
      else if (name == "L")
        out_pad.button |= PAD_TRIGGER_L;
      else if (name == "R")
        out_pad.button |= PAD_TRIGGER_R;
      else if (name == "D_UP" || name == "UP" || name == "DUP")
        out_pad.button |= PAD_BUTTON_UP;
      else if (name == "D_DOWN" || name == "DOWN" || name == "DDOWN")
        out_pad.button |= PAD_BUTTON_DOWN;
      else if (name == "D_LEFT" || name == "LEFT" || name == "DLEFT")
        out_pad.button |= PAD_BUTTON_LEFT;
      else if (name == "D_RIGHT" || name == "RIGHT" || name == "DRIGHT")
        out_pad.button |= PAD_BUTTON_RIGHT;
    }
  }

  int stick_x = GCPadStatus::MAIN_STICK_CENTER_X;
  int stick_y = GCPadStatus::MAIN_STICK_CENTER_Y;
  int c_x = GCPadStatus::C_STICK_CENTER_X;
  int c_y = GCPadStatus::C_STICK_CENTER_Y;
  int trigger_l = 0;
  int trigger_r = 0;
  if (!GetIntArg(pad_json, "stick_x", stick_x, stick_x, err) ||
      !GetIntArg(pad_json, "stick_y", stick_y, stick_y, err) ||
      !GetIntArg(pad_json, "c_x", c_x, c_x, err) ||
      !GetIntArg(pad_json, "c_y", c_y, c_y, err) ||
      !GetIntArg(pad_json, "trigger_l", trigger_l, trigger_l, err) ||
      !GetIntArg(pad_json, "trigger_r", trigger_r, trigger_r, err))
  {
    return false;
  }
  out_pad.stickX = ClampU8(stick_x);
  out_pad.stickY = ClampU8(stick_y);
  out_pad.substickX = ClampU8(c_x);
  out_pad.substickY = ClampU8(c_y);
  out_pad.triggerLeft = ClampU8(trigger_l);
  out_pad.triggerRight = ClampU8(trigger_r);

  if ((out_pad.button & PAD_TRIGGER_L) && out_pad.triggerLeft == 0)
    out_pad.triggerLeft = 255;
  if ((out_pad.button & PAD_TRIGGER_R) && out_pad.triggerRight == 0)
    out_pad.triggerRight = 255;

  return true;
}

json MakeOk(const json& id_val, const json& result)
{
  return json{{"id", id_val}, {"ok", true}, {"result", result}};
}

json MakeErr(const json& id_val, const std::string& code, const std::string& message)
{
  return json{{"id", id_val}, {"ok", false}, {"error", {{"code", code}, {"message", message}}}};
}

bool StepFramesInternal(int frames, int& out_advanced, int timeout_ms = 60000)
{
  if (frames <= 0)
  {
    out_advanced = 0;
    return true;
  }
  {
    std::lock_guard<std::mutex> lk(s_frame_mutex);
    s_has_cached_frame = false;
  }
  s_frame_cached_event.Reset();
  s_step_done_event.Reset();
  s_step_advanced.store(0);
  s_step_remaining.store(frames);
  if (frames <= 2)
    s_want_frame_cache.store(true);

  RunOnHostAndWait([](Core::System& sys) { Core::SetState(sys, Core::State::Running); });
  const bool completed = s_step_done_event.WaitFor(std::chrono::milliseconds(timeout_ms));
  out_advanced = s_step_advanced.load();
  if (!completed)
  {
    s_step_remaining.store(0);
  }
  RunOnHostAndWait([](Core::System& sys) { Core::SetState(sys, Core::State::Paused); });
  return completed;
}

json HandleCommand(const json& req, bool& out_should_quit)
{
  out_should_quit = false;
  const json id_val = HasKey(req, "id") ? req["id"] : json(nullptr);
  if (!HasKey(req, "cmd") || !req["cmd"].is_string())
    return MakeErr(id_val, "bad_request", "Missing string field 'cmd'.");

  const std::string cmd = req["cmd"].get<std::string>();
  const json args =
      (HasKey(req, "args") && req["args"].is_object()) ? req["args"] : json::object();
  auto& sys = Core::System::GetInstance();

  if (cmd == "ping")
  {
    if (!WaitUntilCoreReady(20000))
      return MakeErr(id_val, "not_ready", "Timed out waiting for core startup.");
    for (int i = 0; i < 50 && Core::GetState(sys) != Core::State::Paused; ++i)
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    return MakeOk(id_val, {
                              {"protocol", "dav-ipc-v1"},
                              {"emulator", "dolphin_davoo"},
                              {"paused", Core::GetState(sys) == Core::State::Paused},
                              {"frame", s_frame_count.load()},
                          });
  }

  if (cmd == "get_frame")
  {
    return MakeOk(id_val, {{"frame", s_frame_count.load()}});
  }

  if (cmd == "pause")
  {
    RunOnHostAndWait([](Core::System& s) { Core::SetState(s, Core::State::Paused); });
    return MakeOk(id_val, {{"paused", true}, {"frame", s_frame_count.load()}});
  }

  if (cmd == "resume")
  {
    RunOnHostAndWait([](Core::System& s) { Core::SetState(s, Core::State::Running); });
    return MakeOk(id_val, {{"paused", false}, {"frame", s_frame_count.load()}});
  }

  if (cmd == "step")
  {
    if (!WaitUntilCoreReady(10000))
      return MakeErr(id_val, "not_ready", "Emulation core is not ready.");
    int frames = 1;
    std::string err;
    if (!GetIntArg(args, "frames", 1, frames, err))
      return MakeErr(id_val, "bad_args", err);
    if (frames < 1)
      return MakeErr(id_val, "bad_args", "'frames' must be >= 1.");
    int advanced = 0;
    const bool ok = StepFramesInternal(frames, advanced, std::max(30000, frames * 50));
    if (!ok)
      return MakeErr(id_val, "step_timeout", "Timed out waiting for step completion.");
    return MakeOk(id_val, {{"frame", s_frame_count.load()}, {"advanced", advanced}});
  }

  if (cmd == "set_input")
  {
    int port = 0;
    std::string err;
    if (!GetIntArg(args, "port", 0, port, err))
      return MakeErr(id_val, "bad_args", err);
    if (port < 0 || port > 3)
      return MakeErr(id_val, "bad_args", "'port' must be in 0..3.");
    GCPadStatus pad = {};
    const json& pad_json = HasKey(args, "pad") ? args["pad"] : args;
    if (!ApplyPadJson(pad_json, pad, err))
      return MakeErr(id_val, "bad_args", err);
    {
      std::lock_guard<std::mutex> lk(s_pad_mutex);
      s_pad_overrides[port].pad = pad;
      s_pad_overrides[port].active = true;
    }
    return MakeOk(id_val, {{"port", port}});
  }

  if (cmd == "clear_input")
  {
    int port = 0;
    std::string err;
    if (!GetIntArg(args, "port", 0, port, err))
      return MakeErr(id_val, "bad_args", err);
    if (port < 0 || port > 3)
      return MakeErr(id_val, "bad_args", "'port' must be in 0..3.");
    {
      std::lock_guard<std::mutex> lk(s_pad_mutex);
      s_pad_overrides[port].active = false;
      s_pad_overrides[port].pad = {};
    }
    return MakeOk(id_val, {{"port", port}});
  }

  if (cmd == "screenshot")
  {
    if (!HasKey(args, "path") || !args["path"].is_string())
      return MakeErr(id_val, "bad_args", "'path' must be a non-empty string.");
    const std::string path = args["path"].get<std::string>();
    if (path.empty())
      return MakeErr(id_val, "bad_args", "'path' must not be empty.");
    File::CreateFullPath(path);

    bool cached = false;
    {
      std::lock_guard<std::mutex> lk(s_frame_mutex);
      cached = s_has_cached_frame;
    }
    if (!cached || s_want_frame_cache.load())
    {
      s_frame_cached_event.WaitFor(std::chrono::milliseconds(250));
    }
    {
      std::lock_guard<std::mutex> lk(s_frame_mutex);
      cached = s_has_cached_frame;
    }

    int screenshot_advanced = 0;
    for (int attempt = 0; attempt < 2 && !cached; ++attempt)
    {
      s_frame_cached_event.Reset();
      s_screenshot_armed.store(true);
      s_want_frame_cache.store(true);
      int adv = 0;
      StepFramesInternal(1, adv, 10000);
      screenshot_advanced += adv;
      s_frame_cached_event.WaitFor(std::chrono::milliseconds(500));
      s_screenshot_armed.store(false);
      std::lock_guard<std::mutex> lk(s_frame_mutex);
      cached = s_has_cached_frame;
    }

    if (cached)
    {
      int w = 0;
      int h = 0;
      std::vector<u8> pixels;
      {
        std::lock_guard<std::mutex> lk(s_frame_mutex);
        w = s_cached_w;
        h = s_cached_h;
        pixels = s_cached_pixels;
      }
      if (w <= 0 || h <= 0 || pixels.empty())
        return MakeErr(id_val, "screenshot_failed", "Cached frame buffer is empty.");
      if (!Common::ConvertRGBAToRGBAndSavePNG(path, pixels.data(), static_cast<u32>(w),
                                               static_cast<u32>(h), static_cast<u32>(w * 4), 6))
      {
        return MakeErr(id_val, "screenshot_failed", "ConvertRGBAToRGBAndSavePNG failed writing " + path);
      }
      return MakeOk(id_val, {
                                {"path", path},
                                {"frame", s_frame_count.load()},
                                {"width", w},
                                {"height", h},
                                {"advanced", screenshot_advanced},
                            });
    }

    if (g_frame_dumper != nullptr)
    {
      g_frame_dumper->SaveScreenshot(path);
      std::this_thread::sleep_for(std::chrono::milliseconds(150));
      if (File::Exists(path))
      {
        return MakeOk(id_val, {
                                  {"path", path},
                                  {"frame", s_frame_count.load()},
                                  {"advanced", screenshot_advanced},
                              });
      }
    }
    return MakeErr(id_val, "screenshot_failed", "No rendered framebuffer available to capture.");
  }

  if (cmd == "read_mem")
  {
    if (!HasKey(args, "addr"))
      return MakeErr(id_val, "bad_args", "Missing 'addr'.");
    u32 addr = 0;
    std::string err;
    if (!ParseAddressArg(args["addr"], addr, err))
      return MakeErr(id_val, "bad_args", err);
    int size = 4;
    if (!GetIntArg(args, "size", 4, size, err))
      return MakeErr(id_val, "bad_args", err);
    if (size <= 0 || size > 65536)
      return MakeErr(id_val, "bad_args", "'size' must be in 1..65536.");
    u32 offset = 0;
    if (!ValidateMem1Range(sys, addr, static_cast<size_t>(size), offset, err))
      return MakeErr(id_val, "mem_error", err);
    std::vector<u8> buf(static_cast<size_t>(size));
    std::memcpy(buf.data(), sys.GetMemory().GetRAM() + offset, buf.size());
    return MakeOk(id_val, {
                              {"addr", fmt::format("0x{:08X}", addr)},
                              {"size", size},
                              {"hex", BytesToHex(buf.data(), buf.size())},
                          });
  }

  if (cmd == "write_mem")
  {
    if (!HasKey(args, "addr") || !HasKey(args, "hex") || !args["hex"].is_string())
      return MakeErr(id_val, "bad_args", "'addr' and hex string 'hex' are required.");
    u32 addr = 0;
    std::string err;
    if (!ParseAddressArg(args["addr"], addr, err))
      return MakeErr(id_val, "bad_args", err);
    std::vector<u8> bytes;
    if (!ParseHexString(args["hex"].get<std::string>(), bytes, err))
      return MakeErr(id_val, "bad_args", err);
    u32 offset = 0;
    if (!ValidateMem1Range(sys, addr, bytes.size(), offset, err))
      return MakeErr(id_val, "mem_error", err);
    std::memcpy(sys.GetMemory().GetRAM() + offset, bytes.data(), bytes.size());
    if (Core::IsRunning(sys))
    {
      const u32 gc_base = 0x80000000u | offset;
      const u32 byte_len = static_cast<u32>(bytes.size());
      RunOnHostAndWait([gc_base, byte_len](Core::System& s) {
        if (!Core::IsRunning(s))
          return;
        Core::CPUThreadGuard guard(s);
        s.GetJitInterface().InvalidateICache(gc_base, byte_len, true);
        s.GetJitInterface().ClearCache(guard);
      });
    }
    return MakeOk(id_val, {
                              {"addr", fmt::format("0x{:08X}", addr)},
                              {"size", static_cast<int>(bytes.size())},
                          });
  }

  if (cmd == "wait_until")
  {
    if (!WaitUntilCoreReady(10000))
      return MakeErr(id_val, "not_ready", "Emulation core is not ready.");
    if (!HasKey(args, "addr") || !HasKey(args, "value"))
      return MakeErr(id_val, "bad_args", "'addr' and 'value' are required.");

    u32 addr = 0;
    u64 target_val = 0;
    std::string err;
    if (!ParseAddressArg(args["addr"], addr, err))
      return MakeErr(id_val, "bad_args", err);
    if (!ParseU64Arg(args["value"], target_val, err))
      return MakeErr(id_val, "bad_args", err);

    int size = 4;
    if (!GetIntArg(args, "size", 4, size, err))
      return MakeErr(id_val, "bad_args", err);
    if (size != 1 && size != 2 && size != 4 && size != 8)
      return MakeErr(id_val, "bad_args", "'size' must be 1, 2, 4, or 8 for wait_until.");
    u32 offset = 0;
    if (!ValidateMem1Range(sys, addr, static_cast<size_t>(size), offset, err))
      return MakeErr(id_val, "mem_error", err);

    u64 mask = 0xFFFFFFFFFFFFFFFFULL;
    bool has_mask = false;
    if (HasKey(args, "mask") && !args["mask"].is_null())
    {
      if (!ParseU64Arg(args["mask"], mask, err))
        return MakeErr(id_val, "bad_args", err);
      has_mask = true;
    }
    std::string op;
    if (!GetStringArg(args, "op", "eq", op, err))
      return MakeErr(id_val, "bad_args", err);
    int max_frames = 600;
    if (!GetIntArg(args, "max_frames", 600, max_frames, err))
      return MakeErr(id_val, "bad_args", err);
    if (max_frames < 0)
      max_frames = 0;

    const u64 initial_val = ReadMemBigEndianUint(sys, offset, size);
    const u64 initial_masked = has_mask ? (initial_val & mask) : initial_val;
    if (EvalWaitOp(initial_masked, target_val, op) || max_frames == 0)
    {
      return MakeOk(id_val, {
                                {"matched", EvalWaitOp(initial_masked, target_val, op)},
                                {"frame", s_frame_count.load()},
                                {"advanced", 0},
                                {"value", initial_masked},
                            });
    }

    {
      std::lock_guard<std::mutex> lk(s_frame_mutex);
      s_has_cached_frame = false;
    }
    s_frame_cached_event.Reset();
    s_wait_done_event.Reset();
    {
      std::lock_guard<std::mutex> lk(s_wait_mutex);
      s_wait_state = WaitUntilState{};
      s_wait_state.active = true;
      s_wait_state.matched = false;
      s_wait_state.mem1_offset = offset;
      s_wait_state.size = size;
      s_wait_state.mask = mask;
      s_wait_state.has_mask = has_mask;
      s_wait_state.target_value = target_val;
      s_wait_state.last_value = initial_masked;
      s_wait_state.op = op;
      s_wait_state.max_frames = max_frames;
      s_wait_state.advanced = 0;
    }
    if (max_frames == 1)
      s_want_frame_cache.store(true);

    RunOnHostAndWait([](Core::System& s) { Core::SetState(s, Core::State::Running); });
    const bool done =
        s_wait_done_event.WaitFor(std::chrono::milliseconds(std::max(30000, max_frames * 50)));
    RunOnHostAndWait([](Core::System& s) { Core::SetState(s, Core::State::Paused); });

    WaitUntilState final_state;
    {
      std::lock_guard<std::mutex> lk(s_wait_mutex);
      final_state = s_wait_state;
      s_wait_state.active = false;
    }
    if (!done && !final_state.matched)
      return MakeErr(id_val, "wait_timeout", "Timed out waiting for wait_until condition.");

    return MakeOk(id_val, {
                              {"matched", final_state.matched},
                              {"frame", s_frame_count.load()},
                              {"advanced", final_state.advanced},
                              {"value", final_state.last_value},
                          });
  }

  if (cmd == "load_state")
  {
    if (!WaitUntilCoreReady(10000))
      return MakeErr(id_val, "not_ready", "Emulation core is not ready.");
    if (!HasKey(args, "path") || !args["path"].is_string())
      return MakeErr(id_val, "bad_args", "'path' must be a string.");
    const std::string path = args["path"].get<std::string>();
    if (!File::Exists(path))
      return MakeErr(id_val, "not_found", "Savestate file not found: " + path);
    bool reapply_gecko = true;
    std::string err;
    if (!GetBoolArg(args, "reapply_gecko", true, reapply_gecko, err))
      return MakeErr(id_val, "bad_args", err);

    RunOnHostAndWait(
        [path, reapply_gecko](Core::System& s) {
          State::LoadAs(s, path);
          if (reapply_gecko)
          {
            Core::CPUThreadGuard guard(s);
            Gecko::ForceReinstallAndRunCodeHandler(guard);
            s.GetJitInterface().ClearCache(guard);
          }
        },
        15000);

    {
      std::lock_guard<std::mutex> lk(s_frame_mutex);
      s_has_cached_frame = false;
    }
    return MakeOk(id_val, {
                              {"path", path},
                              {"frame", s_frame_count.load()},
                              {"reapply_gecko", reapply_gecko},
                          });
  }

  if (cmd == "get_events")
  {
    json ev_arr = json::array();
    {
      std::lock_guard<std::mutex> lk(s_event_mutex);
      for (const auto& ev : s_events)
      {
        ev_arr.push_back({
            {"type", ev.type},
            {"frame", ev.frame},
            {"text", ev.text},
        });
      }
      s_events.clear();
    }
    return MakeOk(id_val, {{"events", ev_arr}});
  }

  if (cmd == "quit")
  {
    out_should_quit = true;
    return MakeOk(id_val, {{"quitting", true}});
  }

  return MakeErr(id_val, "unknown_cmd", "Unknown DAV IPC command: " + cmd);
}

bool SendAll(dav_socket_t sock, const std::string& data)
{
  size_t sent = 0;
  while (sent < data.size())
  {
    const int chunk = static_cast<int>(data.size() - sent);
    const int n = send(sock, data.data() + sent, chunk, 0);
    if (n <= 0)
      return false;
    sent += static_cast<size_t>(n);
  }
  return true;
}

void ServeClient(dav_socket_t client_sock)
{
  std::string buffer;
  char recv_buf[4096];
  while (s_running.load())
  {
    const int n = recv(client_sock, recv_buf, sizeof(recv_buf), 0);
    if (n <= 0)
      break;
    buffer.append(recv_buf, static_cast<size_t>(n));
    size_t nl = std::string::npos;
    while ((nl = buffer.find('\n')) != std::string::npos)
    {
      std::string line = buffer.substr(0, nl);
      buffer.erase(0, nl + 1);
      if (!line.empty() && line.back() == '\r')
        line.pop_back();
      if (line.empty())
        continue;

      json resp;
      bool should_quit = false;
      const json req = json::parse(line, nullptr, false);
      if (req.is_discarded() || !req.is_object())
      {
        resp = MakeErr(nullptr, "bad_json", "Invalid JSON request object.");
      }
      else
      {
        resp = HandleCommand(req, should_quit);
      }

      if (!SendAll(client_sock, resp.dump() + "\n"))
        return;

      if (should_quit)
      {
        s_running.store(false);
        Host_Message(HostMessageID::WMUserStop);
        return;
      }
    }
  }
}

void ServerThreadMain()
{
  Common::SetCurrentThreadName("DAV IPC Server");
  const dav_socket_t listen_fd = s_listen_sock.load();
  while (s_running.load() && listen_fd != DAV_INVALID_SOCKET)
  {
    sockaddr_in peer = {};
    socklen_t peer_len = sizeof(peer);
    const dav_socket_t client = accept(listen_fd, reinterpret_cast<sockaddr*>(&peer), &peer_len);
    if (client == DAV_INVALID_SOCKET)
      break;
    s_client_sock.store(client);
    ServeClient(client);
    CloseSocket(client);
    s_client_sock.store(DAV_INVALID_SOCKET);
  }
}

}  // namespace

void StartServer(u16 port)
{
  if (s_running.load())
    StopServer();

#ifdef _WIN32
  WSADATA wsa = {};
  WSAStartup(MAKEWORD(2, 2), &wsa);
#endif

  const dav_socket_t sock = socket(AF_INET, SOCK_STREAM, 0);
  if (sock == DAV_INVALID_SOCKET)
  {
    ERROR_LOG_FMT(CONSOLE, "[DAV] Failed to create IPC socket.");
    return;
  }

  const int yes = 1;
  setsockopt(sock, SOL_SOCKET, SO_REUSEADDR, reinterpret_cast<const char*>(&yes), sizeof(yes));

  sockaddr_in addr = {};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);

  if (bind(sock, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) != 0 ||
      listen(sock, 4) != 0)
  {
    ERROR_LOG_FMT(CONSOLE, "[DAV] Failed to bind/listen on 127.0.0.1:{}", port);
    CloseSocket(sock);
    return;
  }

  s_port.store(port);
  s_frame_count.store(0);
  s_step_remaining.store(0);
  s_step_advanced.store(0);
  s_want_frame_cache.store(false);
  s_screenshot_armed.store(false);
  s_listen_sock.store(sock);
  s_running.store(true);

  s_server_thread = std::thread(ServerThreadMain);
  NOTICE_LOG_FMT(CONSOLE, "[DAV] IPC server listening on 127.0.0.1:{}", port);
}

void StopServer()
{
  const bool was_running = s_running.exchange(false);
  if (!was_running && s_listen_sock.load() == DAV_INVALID_SOCKET)
    return;

  const dav_socket_t client = s_client_sock.exchange(DAV_INVALID_SOCKET);
  CloseSocket(client);
  const dav_socket_t listen_fd = s_listen_sock.exchange(DAV_INVALID_SOCKET);
  CloseSocket(listen_fd);

  s_step_done_event.Set();
  s_wait_done_event.Set();
  s_frame_cached_event.Set();

  if (s_server_thread.joinable())
    s_server_thread.join();

  {
    std::lock_guard<std::mutex> lk(s_pad_mutex);
    for (auto& ov : s_pad_overrides)
    {
      ov.active = false;
      ov.pad = {};
    }
  }
}

bool IsActive()
{
  return s_running.load();
}

void OnFrameEnd(Core::System& system)
{
  if (!s_running.load())
    return;

  s_frame_count.fetch_add(1);

  int rem = s_step_remaining.load();
  if (rem > 0)
  {
    rem = --s_step_remaining;
    s_step_advanced.fetch_add(1);
    if (rem > 0 && rem <= 2)
      s_want_frame_cache.store(true);
    if (rem == 0)
    {
      system.GetCPU().Break();
      s_step_done_event.Set();
    }
  }

  bool wake_wait = false;
  {
    std::lock_guard<std::mutex> lk(s_wait_mutex);
    if (s_wait_state.active)
    {
      s_wait_state.advanced++;
      const u64 actual =
          ReadMemBigEndianUint(system, s_wait_state.mem1_offset, s_wait_state.size);
      const u64 masked = s_wait_state.has_mask ? (actual & s_wait_state.mask) : actual;
      s_wait_state.last_value = masked;
      const bool matched = EvalWaitOp(masked, s_wait_state.target_value, s_wait_state.op);
      const int left = s_wait_state.max_frames - s_wait_state.advanced;
      if (left > 0 && left <= 2)
        s_want_frame_cache.store(true);
      if (matched || s_wait_state.advanced >= s_wait_state.max_frames)
      {
        s_wait_state.matched = matched;
        s_wait_state.active = false;
        s_want_frame_cache.store(true);
        wake_wait = true;
      }
    }
  }
  if (wake_wait)
  {
    system.GetCPU().Break();
    s_wait_done_event.Set();
  }
}

void ApplyGCInputOverride(GCPadStatus* pad_status, int controller_id)
{
  if (!s_running.load() || !pad_status || controller_id < 0 || controller_id >= 4)
    return;
  std::lock_guard<std::mutex> lk(s_pad_mutex);
  const PadOverride& ov = s_pad_overrides[controller_id];
  if (!ov.active)
    return;
  *pad_status = ov.pad;
}

bool WantFrameCache()
{
  return s_running.load() && (s_want_frame_cache.load() || s_screenshot_armed.load());
}

void StoreLastFrame(const u8* data, int width, int height, int stride)
{
  if (!data || width <= 0 || height <= 0)
    return;

  const int row_bytes = width * 4;
  std::vector<u8> copy(static_cast<size_t>(row_bytes) * static_cast<size_t>(height));
  for (int y = 0; y < height; ++y)
  {
    const u8* src_row = data + static_cast<ptrdiff_t>(y) * stride;
    std::memcpy(copy.data() + static_cast<size_t>(y) * row_bytes, src_row,
                static_cast<size_t>(row_bytes));
  }

  {
    std::lock_guard<std::mutex> lk(s_frame_mutex);
    s_cached_w = width;
    s_cached_h = height;
    s_cached_pixels = std::move(copy);
    s_has_cached_frame = true;
  }
  if (!s_screenshot_armed.load() && s_step_remaining.load() == 0)
    s_want_frame_cache.store(false);
  s_frame_cached_event.Set();
}

void PushEvent(const std::string& type, const std::string& message)
{
  if (!s_running.load())
    return;
  std::lock_guard<std::mutex> lk(s_event_mutex);
  if (s_events.size() >= MAX_EVENT_QUEUE)
    s_events.pop_front();
  s_events.push_back(DavEventItem{s_frame_count.load(), type, message});
}

void SetSlippiServerOverride(const std::string& url)
{
  std::lock_guard<std::mutex> lk(s_server_url_mutex);
  s_slippi_server_override = url;
  if (!url.empty())
  {
#ifdef _WIN32
    _putenv_s("DAV_SLIPPI_SERVER", url.c_str());
    _putenv_s("SLIPPI_MM_URL", url.c_str());
#else
    setenv("DAV_SLIPPI_SERVER", url.c_str(), 1);
    setenv("SLIPPI_MM_URL", url.c_str(), 1);
#endif
  }
}

std::string GetSlippiServerOverride()
{
  std::lock_guard<std::mutex> lk(s_server_url_mutex);
  return s_slippi_server_override;
}

}  // namespace DAV
