#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <utility>
#include <algorithm>
#include <filesystem>
#include <sstream>
#include <cstring>
#include <exception>
#include <limits>
#include <string>
#include <stdexcept>
#include <unordered_set>
#include <vector>

#include <libtorrent/error_code.hpp>
#include <libtorrent/load_torrent.hpp>
#include <libtorrent/magnet_uri.hpp>
#include <libtorrent/torrent_info.hpp>
#include <libtorrent/session.hpp>
#include <libtorrent/write_resume_data.hpp>
#include <libtorrent/announce_entry.hpp>
#include <libtorrent/alert_types.hpp>

namespace lt = libtorrent;

// 与 Rust 的 #[repr(C)] 布局一致，所有指针在释放 owner 前有效。
struct LibTorrentTaskFile {
    const char* path;  // 相对于保存目录的路径。
    std::uint64_t size;  // 文件字节数。
    std::uint32_t index;  // 跳过填充文件后仍保留原始编号。
};

struct LibTorrentTask {
    const char* id;
    const char* name;
    const LibTorrentTaskFile* files;
    std::size_t file_count;
    const char* torrent;  // 可选的磁力归档原文。
    std::size_t torrent_size;
    void* owner;  // 为空表示调用失败。
};

struct BtConfig {
    int download;
    int upload;
    int ratio;
    int proxy;  // 0 直连，1 HTTP，2 SOCKS5。
    int port;
    const char* host;
    const char* username;
    const char* password;
    const char* const* trackers;
    std::size_t tracker_count;
};

namespace {
// 字符串和数组留在 C++ 堆上，跨语言只传递指针和长度。
struct TaskStorage {
    std::string id;
    std::string name;
    std::vector<std::string> paths;
    std::vector<LibTorrentTaskFile> files;
    std::vector<char> torrent;
};

LibTorrentTask into_task(std::unique_ptr<TaskStorage> task) noexcept {
    return {task->id.c_str(), task->name.c_str(), task->files.data(), task->files.size(),
            task->torrent.data(), task->torrent.size(), task.release()};
}

using Settings = lt::settings_pack;

Settings session_settings(const BtConfig& config) {
    Settings settings;
    settings.set_int(Settings::alert_mask, static_cast<std::uint32_t>(lt::alert_category::status | lt::alert_category::storage | lt::alert_category::error));
    settings.set_int(Settings::download_rate_limit, config.download);
    settings.set_int(Settings::upload_rate_limit, config.upload);
    const bool auth = *config.username || *config.password;
    int type = Settings::none;
    if (config.proxy == 1) type = auth ? Settings::http_pw : Settings::http;
    if (config.proxy == 2) type = auth ? Settings::socks5_pw : Settings::socks5;
    // 关闭代理时 Rust 会传空字符串和端口 0，一并清掉上次的地址和凭据。
    settings.set_int(Settings::proxy_type, type);
    settings.set_int(Settings::proxy_port, config.port);
    settings.set_str(Settings::proxy_hostname, config.host);
    settings.set_str(Settings::proxy_username, config.username);
    settings.set_str(Settings::proxy_password, config.password);
    settings.set_bool(Settings::proxy_hostnames, true);
    settings.set_bool(Settings::proxy_peer_connections, true);
    settings.set_bool(Settings::proxy_tracker_connections, true);
    // HTTP 代理不支持 UDP。切回直连或 SOCKS5 后恢复 DHT 和 uTP。
    settings.set_bool(Settings::enable_dht, config.proxy != 1);
    settings.set_bool(Settings::enable_outgoing_utp, config.proxy != 1);
    return settings;
}

bool proxy_changed(const Settings& old, const Settings& next) {
    return old.get_int(Settings::proxy_type) != next.get_int(Settings::proxy_type)
        || old.get_int(Settings::proxy_port) != next.get_int(Settings::proxy_port)
        || old.get_str(Settings::proxy_hostname) != next.get_str(Settings::proxy_hostname)
        || old.get_str(Settings::proxy_username) != next.get_str(Settings::proxy_username)
        || old.get_str(Settings::proxy_password) != next.get_str(Settings::proxy_password);
}

// 只有引擎附加的地址标记为 source_client。种子、磁力自带的同名地址仍保留原来源。
bool custom_tracker(const lt::announce_entry& tracker) {
    return tracker.source == lt::announce_entry::source_client;
}

void apply_trackers(const lt::torrent_handle& handle, const std::vector<std::string>& urls) {
    // 磁力只有拿到元数据后才能判定是否私有，之前不向附加 Tracker 暴露 infohash。
    const auto info = handle.torrent_file();
    if (!info || !info->is_valid() || info->priv()) return;
    auto trackers = handle.trackers();
    const auto end = std::remove_if(trackers.begin(), trackers.end(), custom_tracker);
    bool changed = end != trackers.end();
    trackers.erase(end, trackers.end());
    std::unordered_set<std::string> seen;
    for (const auto& tracker : trackers) seen.insert(tracker.url);
    for (const auto& url : urls) {
        if (!seen.insert(url).second) continue;
        trackers.emplace_back(url).source = lt::announce_entry::source_client;
        changed = true;
    }
    if (changed) handle.replace_trackers(trackers);
}

// 将二进制哈希转为小写十六进制任务 ID。
std::string hex(const char* data, std::size_t size) {
    constexpr char digits[] = "0123456789abcdef";
    std::string result;
    result.reserve(size * 2);
    for (std::size_t i = 0; i < size; ++i) {
        const auto byte = static_cast<unsigned char>(data[i]);
        result.push_back(digits[byte >> 4]);
        result.push_back(digits[byte & 15]);
    }
    return result;
}

// 本轮结果的所有权交给 Rust。移动 vector 不复制元素，空结果无需分配。
template <typename T>
struct Batch {
    const T* data;  // 供 Rust 借用的连续数组。
    std::size_t count;  // 数组元素个数。
    void* owner;  // 在 Rust 读取期间持有数组的 vector。
    void (*release)(void*);  // 由 Rust 在批次销毁时调用。

    // 把非空数组交给 Rust，空结果沿用调用方初始化的空批次。
    void take(std::vector<T> values) {
        if (values.empty()) return;
        auto* items = new std::vector<T>(std::move(values));
        data = items->data();
        count = items->size();
        owner = items;
        release = [](void* ptr) { delete static_cast<std::vector<T>*>(ptr); };
    }
};

// 新任务优先 v1。仅有 v2 的磁力在拿到混合元数据后仍沿用最初的任务 ID。
struct V2Task {};
V2Task v2_task;

// 默认优先 v1，恢复 v2 任务时要求种子包含 v2 哈希。
std::string task_hash(const lt::info_hash_t& hashes, bool use_v2 = false) {
    if (!use_v2 && hashes.has_v1()) return hex(hashes.v1.data(), 20);
    if (hashes.has_v2()) return hex(hashes.v2.data(), 32);
    return {};
}

// 根据创建句柄时的标记识别原任务使用的哈希版本。
bool uses_v2(const lt::torrent_handle& handle) {
    return handle.userdata().get<V2Task>() == &v2_task;
}

// 混合种子的事件沿用添加任务时的 ID，便于 Rust 匹配任务。
std::string task_hash(const lt::torrent_handle& handle, const lt::info_hash_t& hashes) {
    return task_hash(hashes, hashes.has_v1() && hashes.has_v2() && uses_v2(handle));
}

// 每条记录只携带一个任务标识。
enum class EventKind : std::uint8_t { progress = 0, completed = 1, error = 2 };
enum class StopMode : std::uint8_t { pause, delete_partfile };

// 暂停后由调度器重新装载。普通移除保留正文和跨文件分片。
void pause_and_remove(lt::session& session, const lt::torrent_handle& handle) {
    handle.pause();
    session.remove_torrent(handle);
}

bool same_directory(const std::string& current, const char* target) {
    const auto left = std::filesystem::u8path(current).lexically_normal();
    const auto right = std::filesystem::u8path(target).lexically_normal();
    return (left / "") == (right / "");
}

// 暂停、重启或做种结束后已无句柄。只处理本任务的 .parts，不能清空共享的 .bt。
void remove_partfile(const char* directory, const char* id, const char* archive) {
    if (!directory) return;
    namespace fs = std::filesystem;
    const auto folder = fs::u8path(directory) / ".bt";
    const auto status = fs::symlink_status(folder);
    if (!fs::exists(status)) return;
    if (!fs::is_directory(status)) throw std::runtime_error("BT 分片目录已被替换");
    std::string hash(id);
    if (hash.size() == 40 && archive) {
        // 混合种子用 v1 作为任务 ID，但 libtorrent 存储使用截断后的 v2。
        lt::error_code ec;
        const auto params = lt::load_torrent_file(archive, ec, lt::load_torrent_limits{});
        if (!ec && params.ti && task_hash(params.ti->info_hashes()) == hash) {
            const auto best = params.ti->info_hashes().get_best();
            hash = hex(best.data(), best.size());
        }
    }
    if ((hash.size() != 40 && hash.size() != 64)
        || hash.find_first_not_of("0123456789abcdef") != std::string::npos) return;
    const auto part = folder / ("." + hash.substr(0, 40) + ".parts");
    const auto file = fs::symlink_status(part);
    if (!fs::exists(file)) return;
    if (!fs::is_regular_file(file)) throw std::runtime_error("BT 分片文件已被替换");
    fs::remove(part);
}

struct BtEvent {
    char infohash[65]{};  // 任务 ID，含末尾空字符。
    char error[512]{};  // 错误消息，非错误事件保持为空。
    EventKind kind;  // 进度、完成或错误。
    std::uint64_t done{};  // 已选内容的已完成字节数。
    std::uint64_t wanted{};  // 已选内容的总字节数。
    int down{};  // 有效下载速率，字节每秒。
    int up{};  // 有效上传速率，字节每秒。
};

struct FileRange {
    std::uint32_t index;  // 原始文件编号。
    std::uint64_t start;  // 文件内起点，包含该字节。
    std::uint64_t end;  // 文件内终点，不包含该字节。
};

// 这些写盘错误可能只让 libtorrent 切到仅上传模式，不产生 torrent_error_alert。
bool blocks_download(const lt::error_code& error) {
    namespace errc = boost::system::errc;
    return error == errc::no_space_on_device || error == errc::read_only_file_system
        || error == errc::permission_denied || error == errc::operation_not_permitted
        || error == errc::file_too_large;
}

// 分享倍率是整数。先除后比较，避免累计字节数乘倍率溢出。
constexpr bool reached_ratio(std::int64_t uploaded, std::int64_t wanted, int ratio) {
    return ratio <= 0 || wanted <= 0 || uploaded / wanted >= ratio;
}

// 暂停或删除后仍可能收到旧通知。libtorrent 2.1.2 在句柄已释放时调用 in_session()
// 会抛异常，中断整批通知。仍持有对象的句柄也可能已经退出会话，所以两项都要检查。
bool active_handle(const lt::torrent_handle& handle) {
    if (!handle.is_valid()) return false;
    try {
        return handle.in_session();
    } catch (const lt::system_error& error) {
        // is_valid() 和 in_session() 之间，后台线程也可能刚好释放最后一个引用。
        if (error.code() == lt::errors::invalid_torrent_handle) return false;
        throw;
    }
}

struct DownloadSession {
    lt::session session;  // 所有 BT 任务共用的会话。
    int seed_ratio_limit = 0;  // 分享倍率，0 表示完成后立即回收句柄。
    std::vector<std::string> trackers;
    std::vector<BtEvent> events;  // 等待删除回执时也要保留其他任务的通知。

    explicit DownloadSession(const BtConfig& config)
        : session(session_settings(config)), seed_ratio_limit(config.ratio),
          trackers(config.trackers, config.trackers + config.tracker_count) {}

    void configure(const BtConfig& config) {
        auto settings = session_settings(config);
        std::vector<std::string> next(config.trackers, config.trackers + config.tracker_count);
        // apply_settings 只影响新连接。切换代理时先断开旧连接，保留句柄、文件选择和做种状态。
        const bool reconnect = proxy_changed(session.get_settings(), settings);
        if (reconnect) session.pause();
        session.apply_settings(std::move(settings));
        if (reconnect) session.resume();
        seed_ratio_limit = config.ratio;
        if (next == trackers) return;
        for (const auto& handle : session.get_torrents()) {
            if (active_handle(handle)) apply_trackers(handle, next);
        }
        trackers = std::move(next);
    }

    // 一个应用使用一个会话，直接按 v1 或 v2 infohash 查找。
    lt::torrent_handle find(const std::string& hash) const {
        std::istringstream input(hash);
        lt::torrent_handle handle;
        if (hash.size() == 40) {
            lt::sha1_hash v1;
            if (input >> v1) handle = session.find_torrent(v1);
        } else if (hash.size() == 64) {
            lt::sha256_hash v2;
            if (input >> v2) handle = session.find_torrent(v2);
        }
        // libtorrent 可以用两个哈希找到同一句柄，避免另一个任务误暂停或移除它。
        if (handle.is_valid() && uses_v2(handle) != (hash.size() == 64)) return {};
        return handle;
    }

    std::vector<BtEvent> poll() {
        session.post_torrent_updates({});
        collect_alerts(nullptr);
        return std::exchange(events, {});
    }

    void delete_partfile(const lt::torrent_handle& handle) {
        session.remove_torrent(handle, lt::session_handle::delete_partfile);
        const auto deadline = lt::clock_type::now() + std::chrono::seconds(10);
        for (;;) {
            const auto now = lt::clock_type::now();
            if (now >= deadline || !session.wait_for_alert(deadline - now))
                throw std::runtime_error("等待 BT 删除回执超时");
            if (collect_alerts(&handle)) return;
        }
    }

    // 删除回执到达时句柄已经离开会话，仍可按句柄身份匹配本次请求。
    bool collect_alerts(const lt::torrent_handle* deleting) {
        bool deleted = false;
        std::string delete_error;
        // 完成通知和补查产生的 status 是临时对象，只保留本批达标的句柄。
        std::vector<lt::torrent_handle> to_retire;
        // 先写入公共字段，再由调用方补充进度或错误信息。
        const auto append = [&](const std::string& id, EventKind kind) -> BtEvent& {
            auto& event = events.emplace_back();
            event.kind = kind;
            std::memcpy(event.infohash, id.data(), id.size());
            return event;
        };
        // 复制错误消息并保留末尾的空字符，避免 Rust 引用临时字符串。
        const auto failure = [&](const lt::torrent_handle& handle, const std::string& message) {
            auto& event = append(task_hash(handle, handle.info_hashes()), EventKind::error);
            std::memcpy(event.error, message.data(), std::min(message.size(), sizeof(event.error) - 1));
        };
        // 有元数据就上报，不按暂停、校验或移盘状态过滤进度。
        const auto collect = [&](const lt::torrent_status& status) {
            // 旧句柄在后台 I/O 结束前仍可能有效，不能把迟到事件交给同哈希的新任务。
            if (!active_handle(status.handle)) return;
            if (status.errc) return failure(status.handle, status.errc.message());
            if (!status.has_metadata) return;

            // 放行正文前文件选择尚未生效，即使本地已有文件也先上报 Progress。
            const bool complete = !(status.flags & lt::torrent_flags::upload_mode)
                && status.is_finished && status.total_wanted_done == status.total_wanted;
            auto& event = append(task_hash(status.handle, status.info_hashes),
                                 complete ? EventKind::completed : EventKind::progress);
            event.done = status.total_wanted_done;
            event.wanted = status.total_wanted;
            event.down = status.download_payload_rate;
            event.up = status.upload_payload_rate;
            if (complete && reached_ratio(status.all_time_upload, status.total_wanted, seed_ratio_limit)) {
                to_retire.push_back(status.handle);
            }
        };

        std::vector<lt::alert*> alerts;
        session.pop_alerts(&alerts);
        for (const auto* alert : alerts) {
            if (auto* update = lt::alert_cast<lt::state_update_alert>(alert)) {
                for (const auto& status : update->status) collect(status);
                continue;
            }
            if (lt::alert_cast<lt::alerts_dropped_alert>(alert)) {
                // 仅在事件队列溢出时补查。
                for (const auto& status : session.get_torrent_status([](const auto&) { return true; }, {})) {
                    collect(status);
                }
                continue;
            }

            const auto* torrent = dynamic_cast<const lt::torrent_alert*>(alert);
            if (!torrent) continue;
            const auto& handle = torrent->handle;
            if (deleting && handle == *deleting) {
                if (lt::alert_cast<lt::torrent_deleted_alert>(alert)) deleted = true;
                if (auto* error = lt::alert_cast<lt::torrent_delete_failed_alert>(alert))
                    delete_error = "BT 删除失败：" + error->error.message();
                continue;
            }
            if (!active_handle(handle)) continue;
            if (auto* added = lt::alert_cast<lt::add_torrent_alert>(alert)) {
                if (!added->error) handle.post_status({});
            } else if (lt::alert_cast<lt::metadata_received_alert>(alert)) {
                handle.post_status({});
            } else if (lt::alert_cast<lt::torrent_finished_alert>(alert)) {
                collect(handle.status({}));
            } else if (auto* moved = lt::alert_cast<lt::storage_moved_failed_alert>(alert)) {
                failure(handle, "切换 BT 保存路径失败：" + moved->error.message());
            } else if (auto* file = lt::alert_cast<lt::file_error_alert>(alert)) {
                if (blocks_download(file->error)) failure(handle, "BT 文件读写失败：" + file->error.message());
            } else if (auto* error = lt::alert_cast<lt::torrent_error_alert>(alert)) {
                failure(handle, error->error.message());
            }
        }

        // 同批可能还有该任务的错误通知，全部采集完再移除，保留下载文件。
        for (const auto& handle : to_retire) {
            if (active_handle(handle)) session.remove_torrent(handle);
        }
        if (!delete_error.empty()) throw std::runtime_error(delete_error);
        return deleted;
    }
};

// 跳过用于对齐的填充文件，保留原始编号供选文件和进度匹配。
void collect_files(TaskStorage& result, const lt::torrent_info& info) {
    const auto& files = info.layout();
    result.name = info.name();
    // 一次预留全部空间，避免扩容移动短字符串，导致已保存的路径指针失效。
    result.paths.reserve(files.num_files());
    result.files.reserve(files.num_files());
    for (int i = 0; i < files.num_files(); ++i) {
        const auto index = lt::file_index_t{i};
        if (files.pad_file_at(index)) continue;
        result.paths.push_back(files.file_path(index));
        result.files.push_back({result.paths.back().c_str(), static_cast<std::uint64_t>(files.file_size(index)),
                                static_cast<std::uint32_t>(i)});
    }
}

// 按调用方给出的容量复制错误消息，并补上字符串结束符。
void copy_error(char* buffer, std::size_t capacity, const char* error) noexcept {
    if (capacity == 0) return;
    const auto count = std::min(capacity - 1, std::strlen(error));
    std::memcpy(buffer, error, count);
    buffer[count] = '\0';
}

// 统一将 C++ 异常转换成 FFI 失败结果，0 表示等待，1 表示成功。
template<class F>
int checked(char* error, std::size_t capacity, F fn) noexcept {
    try {
        return fn();
    } catch (const std::exception& e) {
        copy_error(error, capacity, e.what());
    } catch (...) {
        copy_error(error, capacity, "libtorrent 操作异常");
    }
    return -1;
}

// 先禁用全部文件，再按原始编号恢复已选文件的下载优先级。
void select_files(const lt::torrent_handle& handle, const std::uint32_t* selected, std::size_t count) {
    const auto info = handle.torrent_file();
    if (!info) throw std::runtime_error("缺少 BT 文件元数据");
    const auto& files = info->layout();
    std::vector<lt::download_priority_t> priorities(files.num_files(), lt::dont_download);
    for (std::size_t i = 0; i < count; ++i) {
        if (selected[i] >= priorities.size()) throw std::runtime_error("BT 文件索引超出范围");
        priorities[selected[i]] = lt::default_priority;
    }
    handle.prioritize_files(priorities);
}

} // namespace

extern "C" {
/// 只解析元数据，不创建 libtorrent session。
LibTorrentTask lib_torrent_parse(const char* data, std::size_t size, bool magnet, bool restore_v2,
                      char* error, std::size_t error_capacity) noexcept {
    try {
        if (size > static_cast<std::size_t>(std::numeric_limits<std::ptrdiff_t>::max())) {
            copy_error(error, error_capacity, "种子内容过大");
            return {};
        }

        lt::error_code ec;
        lt::add_torrent_params params;
        if (magnet) {
            lt::parse_magnet_uri(lt::string_view(data, size), params, ec);
        } else {
            params = lt::load_torrent_buffer(lt::span<char const>(data, static_cast<std::ptrdiff_t>(size)),
                                             ec, lt::load_torrent_limits{});
        }

        if (ec) {
            const auto message = ec.message();
            copy_error(error, error_capacity, message.c_str());
            return {};
        }

        const auto hashes = params.ti ? params.ti->info_hashes() : params.info_hashes;
        auto result = std::make_unique<TaskStorage>();
        result->id = task_hash(hashes, restore_v2);
        if (result->id.empty() || (!magnet && !params.ti)) {
            copy_error(error, error_capacity, "缺少有效的种子元数据");
            return {};
        }

        if (params.ti) collect_files(*result, *params.ti);
        else result->name = params.name;
        return into_task(std::move(result));
    } catch (const std::exception& exception) {
        copy_error(error, error_capacity, exception.what());
    } catch (...) {
        copy_error(error, error_capacity, "torrent 解析失败");
    }
    return {};
}

// Rust 的 Drop 只释放 owner，所有成员随它一起销毁。
void lib_torrent_free(void* owner) noexcept { delete static_cast<TaskStorage*>(owner); }

// 首次调度 BT 任务时创建共享会话。
void* lib_bt_open(const BtConfig* config, char* error, std::size_t capacity) noexcept {
    try {
        return new DownloadSession(*config);
    } catch (const std::exception& exception) {
        copy_error(error, capacity, exception.what());
    } catch (...) {
        copy_error(error, capacity, "无法启动 libtorrent 会话");
    }
    return nullptr;
}

// 引擎销毁时释放共享会话。
void lib_bt_close(void* session) noexcept { delete static_cast<DownloadSession*>(session); }

// 复用已有句柄或创建新句柄，元数据就绪后返回 1。
int lib_bt_load(void* session, const char* infohash, const char* source, bool magnet,
               const char* magnet_hint, const char* directory,
               char* error, std::size_t capacity) noexcept {
    return checked(error, capacity, [&] {
        auto& owner = *static_cast<DownloadSession*>(session);
        if (auto existing = owner.find(infohash); existing.is_valid()) {
            const auto status = existing.status({});
            if (status.errc) return 0; // 等待异步错误通知，不能再次唤醒异常句柄。
            if (status.has_metadata) return 1;
            return 0;
        }
        lt::error_code ec;
        auto params = magnet
            ? lt::parse_magnet_uri(source, ec)
            : lt::load_torrent_file(source, ec, lt::load_torrent_limits{});
        if (ec) throw std::runtime_error(ec.message());
        const auto hashes = params.ti ? params.ti->info_hashes() : params.info_hashes;
        const bool use_v2 = std::strlen(infohash) == 64;
        if (task_hash(hashes, use_v2) != infohash)
            throw std::runtime_error("BT 下载来源与任务标识不匹配");
        // 从归档恢复时补回磁力链接中指定的 peer 地址。
        if (!magnet && magnet_hint) {
            auto hints = lt::parse_magnet_uri(magnet_hint, ec);
            if (!ec) params.peers = std::move(hints.peers);
            ec.clear();
        }
        // 只借用静态标记，不持有 Rust 字符串或任务指针。
        if (use_v2) params.userdata = &v2_task;
        params.save_path = directory;
        // 把跨文件分片产生的临时数据放到下载目录下的 .bt 中。
        params.part_file_dir = ".bt";
        // 调度由 Rust 控制。先允许获取元数据，确认路径和文件后再解除仅上传模式。
        params.flags &= ~(lt::torrent_flags::auto_managed | lt::torrent_flags::paused);
        params.flags |= lt::torrent_flags::duplicate_is_error | lt::torrent_flags::upload_mode;
        owner.session.add_torrent(std::move(params), ec);
        if (ec) throw std::runtime_error(ec.message());
        return 0;
    });
}

// 确认最终目录并应用文件选择后，才允许下载正文。
int lib_bt_resume(void* session, const char* infohash, const char* path,
                 const std::uint32_t* selected, std::size_t count,
                 char* error, std::size_t capacity) noexcept {
    return checked(error, capacity, [&] {
        auto& owner = *static_cast<DownloadSession*>(session);
        auto handle = owner.find(infohash);
        if (!handle.is_valid()) return 0;
        const auto status = handle.status(lt::torrent_handle::query_save_path);
        if (status.errc || !status.has_metadata || status.moving_storage) return 0;
        if (!same_directory(status.save_path, path)) {
            // 切换目录是异步操作，下一轮确认路径一致后再开始下载。
            handle.move_storage(path, lt::move_flags_t::reset_save_path);
            return 0;
        }
        select_files(handle, selected, count);
        // 种子和磁力都在元数据、路径及选中文件就绪后走到这里。
        if (!owner.trackers.empty()) apply_trackers(handle, owner.trackers);
        handle.unset_flags(lt::torrent_flags::upload_mode);
        handle.resume();
        return 1;
    });
}

// 只在已完成字节有变化时获取位图。区间按文件内偏移表示，右端不包含在内。
int lib_bt_file_segments(void* session, const char* infohash, Batch<FileRange>* result,
                         char* error, std::size_t capacity) noexcept {
    return checked(error, capacity, [&] {
        auto& owner = *static_cast<DownloadSession*>(session);
        auto handle = owner.find(infohash);
        // 同一批次后面的完成事件可能已回收此句柄。
        if (!handle.is_valid()) return 0;
        const auto info = handle.torrent_file();
        if (!info) throw std::runtime_error("缺少 BT 文件元数据");
        const auto status = handle.status(lt::torrent_handle::query_pieces);
        const auto& pieces = status.pieces;
        if (pieces.size() != info->num_pieces()) return 0;
        const auto& files = info->layout();
        const std::int64_t length = info->piece_length();
        std::vector<FileRange> ranges;
        for (int i = 0; i < files.num_files(); ++i) {
            const auto index = lt::file_index_t{i};
            if (files.pad_file_at(index)) continue;
            const auto base = files.file_offset(index);
            const auto size = files.file_size(index);
            for (std::int64_t offset = 0; offset < size;) {
                // 分片编号按整个种子计算，先将文件内偏移加上文件起点。
                const auto piece = (base + offset) / length;
                // 一个分片可能跨文件，只取落在当前文件内的部分。
                const auto end = std::min(size, (piece + 1) * length - base);
                if (pieces[lt::piece_index_t{static_cast<int>(piece)}]) {
                    const auto file = static_cast<std::uint32_t>(i);
                    // 合并同一文件内连续的已校验区间，减少传给 Rust 的记录数。
                    if (!ranges.empty() && ranges.back().index == file
                        && ranges.back().end == static_cast<std::uint64_t>(offset))
                        ranges.back().end = end;
                    else ranges.push_back({file, static_cast<std::uint64_t>(offset), static_cast<std::uint64_t>(end)});
                }
                offset = end;
            }
        }
        result->take(std::move(ranges));
        return 1;
    });
}

// 按 infohash 从当前会话读取任务文件，Rust 通过 lib_torrent_free 释放结果。
LibTorrentTask lib_task_file(void* session, const char* infohash, char* error, std::size_t capacity) noexcept {
    LibTorrentTask result{};
    checked(error, capacity, [&] {
        auto handle = static_cast<DownloadSession*>(session)->find(infohash);
        if (!handle.is_valid()) throw std::runtime_error("BT 下载句柄已失效");
        const auto info = handle.torrent_file();
        if (!info) throw std::runtime_error("未取得 BT 元数据");
        auto files = std::make_unique<TaskStorage>();
        files->id = infohash;
        collect_files(*files, *info);
        try {
            lt::add_torrent_params params;
            params.ti = std::make_shared<lt::torrent_info>(*info);
            // 自定义 Tracker 仅随当前设置生效，不能固化到种子归档。
            for (const auto& tracker : handle.trackers()) {
                if (custom_tracker(tracker)) continue;
                params.trackers.push_back(tracker.url);
                params.tracker_tiers.push_back(tracker.tier);
            }
            const auto seeds = handle.url_seeds();
            params.url_seeds.assign(seeds.begin(), seeds.end());
            files->torrent = lt::write_torrent_file_buf(params, lt::write_flags::allow_missing_piece_layer);
        } catch (...) {
            // 归档失败不影响当前句柄继续下载。
        }
        result = into_task(std::move(files));
        return 1;
    });
    return result;
}

// 0 表示没有可清理的原生存储，1 表示暂停或分片清理已完成。
int lib_bt_stop(void* session, const char* infohash, StopMode mode, const char* directory,
               char* error, std::size_t capacity) noexcept {
    return checked(error, capacity, [&] {
        auto& owner = *static_cast<DownloadSession*>(session);
        owner.events.erase(std::remove_if(owner.events.begin(), owner.events.end(),
            [&](const BtEvent& e) { return std::strcmp(e.infohash, infohash) == 0; }), owner.events.end());
        const auto handle = owner.find(infohash);
        if (!handle.is_valid()) return 0;
        if (mode == StopMode::pause) {
            pause_and_remove(owner.session, handle);
            return 1;
        }
        // 磁力解析或移盘期间句柄可能仍指向判重前的旧目录。
        const auto status = handle.status(lt::torrent_handle::query_save_path);
        if (!directory || !status.has_metadata || status.moving_storage
            || !same_directory(status.save_path, directory)) {
            owner.session.remove_torrent(handle);
            return 0;
        }
        owner.delete_partfile(handle);
        return 1;
    });
}

// 无句柄时同步清理分片，错误原样交给调用方。
int lib_bt_remove_partfile(const char* directory, const char* id, const char* archive,
                           char* error, std::size_t capacity) noexcept {
    return checked(error, capacity, [&] {
        remove_partfile(directory, id, archive);
        return 1;
    });
}

// 网络切换时也要停止已经离开 Rust 任务列表的做种句柄。
int lib_bt_pause_all(void* session, char* error, std::size_t capacity) noexcept {
    return checked(error, capacity, [&] {
        auto& owner = *static_cast<DownloadSession*>(session);
        owner.events.clear();
        for (const auto& handle : owner.session.get_torrents()) {
            pause_and_remove(owner.session, handle);
        }
        return 1;
    });
}

// 把本轮事件移交给 Rust，下一次轮询不会覆盖这批数据。
int lib_bt_poll(void* session, Batch<BtEvent>* result,
               char* error, std::size_t capacity) noexcept {
    return checked(error, capacity, [&] {
        auto& owner = *static_cast<DownloadSession*>(session);
        result->take(owner.poll());
        return 1;
    });
}

int lib_bt_configure(void* session, const BtConfig* config,
                    char* error, std::size_t capacity) noexcept {
    return checked(error, capacity, [&] {
        static_cast<DownloadSession*>(session)->configure(*config);
        return 1;
    });
}
}
