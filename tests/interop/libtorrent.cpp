// 只在回环互通测试中作为独立进程使用。当前目录为测试专属临时目录。
#include <libtorrent/load_torrent.hpp>
#include <libtorrent/session.hpp>
#include <libtorrent/torrent_info.hpp>
#include <libtorrent/torrent_status.hpp>
#include <chrono>
#include <iostream>
#include <string>
#include <thread>

namespace lt = libtorrent;
using settings = lt::settings_pack;
using namespace std::chrono_literals;

int main(int argc, char** argv) try {
    if (argc != 3) return 2;
    settings cfg;
    cfg.set_str(settings::listen_interfaces, "127.0.0.1:0");
    cfg.set_str(settings::outgoing_interfaces, "127.0.0.1");
    cfg.set_str(settings::dht_bootstrap_nodes, "");
    for (int id : {settings::enable_dht, settings::enable_lsd, settings::enable_upnp,
                   settings::enable_natpmp, settings::enable_outgoing_utp, settings::enable_incoming_utp})
        cfg.set_bool(id, false);
    if (std::string(argv[1]) == "dht") {
        // 仅作为回环 DHT 节点。没有引导站、保存的状态和本地种子，地址只能来自入站发布。
        cfg.set_bool(settings::enable_dht, true);
        lt::session node(cfg);
        const auto deadline = std::chrono::steady_clock::now() + 10s;
        while (!node.is_dht_running() || node.listen_port() == 0) {
            if (std::chrono::steady_clock::now() >= deadline) return 6;
            std::this_thread::sleep_for(10ms);
        }
        std::cout << node.listen_port() << std::endl;
        std::cin.get();
        return 0;
    }
    const bool introduce = std::string(argv[1]) == "pex-hub";
    // 只接受回环 µTP 连接。B 只协调，测试在提供任何正文前就会关闭此进程。
    const bool broker = std::string(argv[1]) == "bep55";
    const bool pex = broker || introduce || std::string(argv[1]) == "pex";
    const bool utp = broker || std::string(argv[1]) == "utp";
    const int mode = broker ? 0 : (pex || utp) ? 2 : std::stoi(argv[1]);
    if (utp) {
        cfg.set_bool(settings::enable_incoming_tcp, false);
        cfg.set_bool(settings::enable_outgoing_tcp, false);
        cfg.set_bool(settings::enable_incoming_utp, true);
        cfg.set_bool(settings::enable_outgoing_utp, true);
    }
    // 多个真实 TCP 监听端点都在同一台测试机上。
    if (pex) cfg.set_bool(settings::allow_multiple_connections_per_ip, true);
    const int port = std::stoi(argv[2]);
    const bool seed = port == 0 && !broker;
    const int policy = mode == 0 ? settings::pe_disabled : settings::pe_forced;
    cfg.set_int(settings::in_enc_policy, policy);
    cfg.set_int(settings::out_enc_policy, policy);
    cfg.set_int(settings::allowed_enc_level, mode == 2 ? settings::pe_rc4 : settings::pe_plaintext);
    lt::session session(cfg);
    auto params = lt::load_torrent_file("test.torrent");
    params.save_path = ".";
    params.flags &= ~(lt::torrent_flags::paused | lt::torrent_flags::auto_managed);
    params.flags |= lt::torrent_flags::disable_dht | lt::torrent_flags::disable_lsd;
    if (!pex) params.flags |= lt::torrent_flags::disable_pex;
    // v2 的 total_size 可能包含片尾虚拟填充。检查实际上传量时只统计真实文件。
    const auto bytes = params.ti->size_on_disk();
    auto task = session.add_torrent(std::move(params));
    bool ready = false;
    const auto deadline = std::chrono::steady_clock::now() + 15s;
    while (std::chrono::steady_clock::now() < deadline) {
        const auto status = task.status();
        if (status.errc) {
            std::cerr << status.errc.message() << '\n';
            return 3;
        }
        if (!ready && session.listen_port() != 0 &&
            (seed ? status.is_seeding : status.state == lt::torrent_status::downloading)) {
            ready = true;
            std::cout << session.listen_port() << std::endl;
            if (broker) {
                std::cin.get();
                return 0;
            }
            if (!seed) {
                task.connect_peer({lt::make_address("127.0.0.1"), static_cast<unsigned short>(port)},
                    {}, utp ? (lt::pex_encryption | lt::pex_utp) : (mode ? lt::pex_encryption : lt::pex_flags_t{}));
                // 网络线程继续运行，测试进程在收到通告后关闭输入管道。
                if (introduce) {
                    std::cin.get();
                    return 0;
                }
            }
        }
        if (ready && (seed ? status.total_payload_upload >= bytes && status.num_peers == 0
                           : status.is_seeding)) {
            return 0;
        }
        std::this_thread::sleep_for(10ms);
    }
    const auto last = task.status();
    std::cerr << "参考客户端传输超时，已发送 " << last.total_payload_upload
              << "，文件字节 " << bytes << "，连接数 " << last.num_peers << '\n';
    return 4;
} catch (std::exception const& e) {
    std::cerr << e.what() << '\n';
    return 5;
}
