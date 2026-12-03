// Copyright 2026 Davoo / dolphin_davoo Contributors
// SPDX-License-Identifier: GPL-2.0-or-later

#pragma once

#include <string>

#include "Common/CommonTypes.h"

namespace Core
{
class System;
}

struct GCPadStatus;

namespace DAV
{

// Starts the loopback TCP JSON-Lines IPC server (`dav-ipc-v1`) on 127.0.0.1:<port>.
void StartServer(u16 port);

// Stops the IPC server thread and clears active controller overrides.
void StopServer();

// Returns true when --dav-ipc was enabled and the server is active.
bool IsActive();

// Called at each emulated VI field/frame boundary on the CPU thread.
void OnFrameEnd(Core::System& system);

// Applies any active per-port controller override during GameCube controller polling.
void ApplyGCInputOverride(GCPadStatus* pad_status, int controller_id);

// Returns true when the frame dumper should copy the current frame into DAV's cache.
bool WantFrameCache();

// Stores an RGBA8 rendered framebuffer snapshot so IPC `screenshot` works while paused.
void StoreLastFrame(const u8* data, int width, int height, int stride);

// Appends a structured event (e.g., OSReport / OSPanic) returned by `get_events`.
void PushEvent(const std::string& type, const std::string& message);

// Sets / queries runtime Slippi server endpoint override (`--dav-slippi-server`).
void SetSlippiServerOverride(const std::string& url);
std::string GetSlippiServerOverride();

}  // namespace DAV
