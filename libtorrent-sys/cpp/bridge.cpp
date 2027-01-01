#include <libtorrent/session.hpp>
#include <libtorrent/session_params.hpp>
#include <libtorrent/settings_pack.hpp>
#include <libtorrent/version.hpp>
#include <cstring>
#include <utility>

// Link and lifecycle check only. Do not start a second network service.
extern "C" int download_lt_session_check() noexcept {
    try {
        if (std::strcmp(lt::version(), LIBTORRENT_VERSION) != 0) return -1;
        lt::session_params params;
        using settings = lt::settings_pack;
        params.settings.set_str(settings::listen_interfaces, "");
        params.settings.set_str(settings::dht_bootstrap_nodes, "");
        params.settings.set_bool(settings::enable_dht, false);
        params.settings.set_bool(settings::enable_lsd, false);
        params.settings.set_bool(settings::enable_upnp, false);
        params.settings.set_bool(settings::enable_natpmp, false);
        lt::session session(std::move(params));
        session.pause();
        return session.is_valid() && session.is_paused() ? 0 : -1;
    } catch (...) {
        return -1;
    }
}
