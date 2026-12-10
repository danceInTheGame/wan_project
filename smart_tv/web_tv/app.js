(function () {
  "use strict";

  var REPO_SLUG = "danceInTheGame/wan_project";
  var MANIFEST_URL =
    "https://raw.githubusercontent.com/" + REPO_SLUG + "/main/updates/manifest.json";
  var CHANNELS_RAW_URL =
    "https://raw.githubusercontent.com/" + REPO_SLUG + "/main/updates/channels_tvgarden.json";
  var FIRESTORE_PROJECT = "wanproject-3bfa9";
  var VAULT_KEY = "wan_tv_vault_v1";
  var CATALOG_CACHE_KEY = "wan_tv_catalog_v1";
  var CATALOG_SHA_KEY = "wan_tv_catalog_sha_v1";
  var QUALITY_KEY = "wan_tv_quality_v1";
  var LAST_CH_KEY = "wan_tv_last_ch_v1";

  var state = {
    osLabel: "Smart TV",
    channels: [],
    currentIndex: 0,
    altIndex: 0,
    quality: localStorage.getItem(QUALITY_KEY) || "auto",
    drawerOpen: false,
    focusedIdx: 0,
    digits: "",
    digitTimer: null,
    osdTimer: null,
    toastTimer: null,
    hls: null,
    windowStart: 0,
  };

  function $(id) {
    return document.getElementById(id);
  }

  function detectSmartTvOs() {
    var ua = (navigator.userAgent || "").toLowerCase();
    if (window.webOS || ua.indexOf("web0s") !== -1 || ua.indexOf("webos") !== -1 || ua.indexOf("netcast") !== -1) {
      return "LG webOS";
    }
    if (window.tizen || ua.indexOf("tizen") !== -1 || ua.indexOf("smart-tv") !== -1) {
      try {
        if (window.tizen && window.tizen.tvinputdevice) {
          ["ChannelUp", "ChannelDown", "MediaPlayPause", "MediaPlay", "MediaPause", "0", "1", "2", "3", "4", "5", "6", "7", "8", "9"].forEach(function (k) {
            try { window.tizen.tvinputdevice.registerKey(k); } catch (_) {}
          });
        }
      } catch (_) {}
      return "Samsung Tizen";
    }
    if (ua.indexOf("vidaa") !== -1) return "Hisense VIDAA";
    if (ua.indexOf("aft") !== -1 || ua.indexOf("silk") !== -1) return "Amazon Fire TV";
    if (ua.indexOf("android") !== -1) return "Android TV";
    return "Web TV";
  }

  // Hachage deterministe FNV-1a (fonctionne aussi hors HTTPS dans .ipk/.wgt file://)
  function deterministicHash(text) {
    var h1 = 0x811c9dc5;
    var h2 = 0x9e3779b9;
    for (var i = 0; i < text.length; i++) {
      var c = text.charCodeAt(i);
      h1 ^= c;
      h1 = Math.imul(h1, 0x01000193) >>> 0;
      h2 ^= (c + i) & 0xff;
      h2 = Math.imul(h2, 0x01000193) >>> 0;
    }
    return ("00000000" + h1.toString(16)).slice(-8) + ("00000000" + h2.toString(16)).slice(-8);
  }

  async function sha256Hex(text) {
    if (window.crypto && window.crypto.subtle && window.TextEncoder) {
      try {
        var data = new TextEncoder().encode(text);
        var buf = await window.crypto.subtle.digest("SHA-256", data);
        return Array.prototype.map
          .call(new Uint8Array(buf), function (b) {
            return ("00" + b.toString(16)).slice(-2);
          })
          .join("");
      } catch (_) {}
    }
    return deterministicHash(text);
  }

  function xorMask(text, secret) {
    var out = [];
    for (var i = 0; i < text.length; i++) {
      out.push(text.charCodeAt(i) ^ secret.charCodeAt(i % secret.length));
    }
    return btoa(String.fromCharCode.apply(null, out));
  }

  function xorUnmask(b64, secret) {
    var raw = atob(b64);
    var out = [];
    for (var i = 0; i < raw.length; i++) {
      out.push(String.fromCharCode(raw.charCodeAt(i) ^ secret.charCodeAt(i % secret.length)));
    }
    return out.join("");
  }

  async function saveAccountVault(account) {
    var json = JSON.stringify(account);
    var sig = await sha256Hex("wan-vault:" + json);
    var secret = "wan:" + FIRESTORE_PROJECT + ":" + navigator.userAgent.slice(0, 16);
    var envelope = JSON.stringify({ p: xorMask(json, secret), h: sig });
    localStorage.setItem(VAULT_KEY, envelope);
  }

  async function loadAccountVault() {
    try {
      var raw = localStorage.getItem(VAULT_KEY);
      if (!raw) return null;
      var env = JSON.parse(raw);
      var secret = "wan:" + FIRESTORE_PROJECT + ":" + navigator.userAgent.slice(0, 16);
      var json = xorUnmask(env.p, secret);
      var sig = await sha256Hex("wan-vault:" + json);
      if (sig !== env.h) return null;
      var acc = JSON.parse(json);
      return acc && acc.id && acc.phone ? acc : null;
    } catch (_) {
      return null;
    }
  }

  function normalizePhone(raw) {
    var s = (raw || "").trim();
    if (!s) return null;
    var plus = s[0] === "+";
    var digits = s.replace(/[^0-9]/g, "");
    if (digits.length < 7 || digits.length > 15) return null;
    return plus ? "+" + digits : digits;
  }

  function generateWanId() {
    var chars = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
    var bytes = new Uint8Array(8);
    if (window.crypto && window.crypto.getRandomValues) {
      window.crypto.getRandomValues(bytes);
    } else {
      for (var i = 0; i < 8; i++) bytes[i] = Math.floor(Math.random() * 256);
    }
    var out = "WAN-";
    for (var j = 0; j < 8; j++) out += chars[bytes[j] % chars.length];
    return out;
  }

  async function registerAccount(rawPhone) {
    var phone = normalizePhone(rawPhone);
    if (!phone) {
      throw new Error("Numéro invalide. Entrez un numéro valide (7 à 15 chiffres).");
    }
    var userId = generateWanId();
    var createdAt = new Date().toISOString();
    var integrity = await sha256Hex("wan:" + FIRESTORE_PROJECT + ":" + phone);
    var docPayload = {
      fields: {
        id: { stringValue: userId },
        phone: { stringValue: phone },
        created_at: { stringValue: createdAt },
        app_version: { stringValue: "smarttv-1.0.1" },
        integrity_hash: { stringValue: integrity },
      },
    };
    var url =
      "https://firestore.googleapis.com/v1/projects/" +
      FIRESTORE_PROJECT +
      "/databases/(default)/documents/users?documentId=" +
      encodeURIComponent(userId);
    var resp;
    try {
      resp = await fetch(url, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(docPayload),
      });
    } catch (_) {
      throw new Error("Connexion internet requise pour activer votre compte.");
    }
    if (!resp.ok) {
      throw new Error("Service d’activation momentanément indisponible. Réessayez.");
    }
    var account = { id: userId, phone: phone, created_at: createdAt, os: state.osLabel };
    await saveAccountVault(account);
    return account;
  }

  async function loadCatalog() {
    // 1. Charge d'abord le cache local instantane ou fichier local embarque
    try {
      var cached = localStorage.getItem(CATALOG_CACHE_KEY);
      if (cached) {
        var parsed = JSON.parse(cached);
        if (parsed && parsed.channels && parsed.channels.length) {
          state.channels = parsed.channels;
        }
      }
    } catch (_) {}

    if (!state.channels.length) {
      try {
        var localResp = await fetch("channels_tvgarden.json");
        if (localResp.ok) {
          var localJson = await localResp.json();
          if (localJson && localJson.channels) {
            state.channels = localJson.channels;
          }
        }
      } catch (_) {}
    }

    // 2. Synchronisation automatique silencieuse depuis GitHub (avec verification SHA-256)
    syncCatalogFromGitHub().catch(function () {});
  }

  async function syncCatalogFromGitHub() {
    var mResp = await fetch(MANIFEST_URL + "?t=" + Date.now());
    if (!mResp.ok) return;
    var manifest = await mResp.json();
    var remoteSha = String(manifest.channels_sha256 || "").toLowerCase();
    var remoteUrl = String(manifest.channels_url || CHANNELS_RAW_URL);
    if (!remoteUrl.startsWith("https://")) return;
    if (remoteSha && localStorage.getItem(CATALOG_SHA_KEY) === remoteSha && state.channels.length) {
      return;
    }
    var cResp = await fetch(remoteUrl);
    if (!cResp.ok) return;
    var rawText = await cResp.text();
    if (remoteSha && window.crypto && window.crypto.subtle) {
      var actualSha = await sha256Hex(rawText);
      if (actualSha !== remoteSha) return;
    }
    var parsed = JSON.parse(rawText);
    if (parsed && parsed.channels && parsed.channels.length) {
      state.channels = parsed.channels;
      localStorage.setItem(CATALOG_CACHE_KEY, rawText);
      if (remoteSha) localStorage.setItem(CATALOG_SHA_KEY, remoteSha);
      renderDrawerList();
      if (!$("tv-shell").classList.contains("hidden") && !state.hls) {
        selectChannel(state.currentIndex);
      }
    }
  }

  function showToast(msg) {
    var el = $("toast-osd");
    el.textContent = msg;
    el.classList.remove("hidden");
    clearTimeout(state.toastTimer);
    state.toastTimer = setTimeout(function () {
      el.classList.add("hidden");
    }, 3000);
  }

  function revealOsd() {
    var osd = $("tv-osd");
    osd.classList.remove("osd-hidden");
    clearTimeout(state.osdTimer);
    state.osdTimer = setTimeout(function () {
      if (!state.drawerOpen && $("tv-error").classList.contains("hidden")) {
        osd.classList.add("osd-hidden");
      }
    }, 5000);
  }

  function qualityLabel(q) {
    if (q === "eco") return "Éco";
    if (q === "hd") return "HD";
    return "Auto";
  }

  function applyHlsQuality(hls) {
    if (!hls || !hls.levels || !hls.levels.length) return;
    if (state.quality === "eco") {
      var capIdx = 0;
      for (var i = 0; i < hls.levels.length; i++) {
        if (hls.levels[i].bitrate <= 1200000) capIdx = i;
      }
      hls.autoLevelCapping = capIdx;
      hls.currentLevel = -1;
    } else if (state.quality === "hd") {
      hls.autoLevelCapping = -1;
      hls.currentLevel = hls.levels.length - 1;
    } else {
      hls.autoLevelCapping = -1;
      hls.currentLevel = -1;
    }
  }

  function cycleQuality() {
    state.quality =
      state.quality === "auto" ? "eco" : state.quality === "eco" ? "hd" : "auto";
    localStorage.setItem(QUALITY_KEY, state.quality);
    $("btn-quality").textContent = "Qualité : " + qualityLabel(state.quality);
    applyHlsQuality(state.hls);
    showToast("Qualité : " + qualityLabel(state.quality));
    revealOsd();
  }

  function showErrorOverlay(message) {
    $("tv-loading").classList.add("hidden");
    $("tv-error-msg").textContent = message;
    $("tv-error").classList.remove("hidden");
    $("btn-retry").focus();
  }

  function selectChannel(index, altIdx) {
    if (!state.channels.length) return;
    var wrapped = ((index % state.channels.length) + state.channels.length) % state.channels.length;
    state.currentIndex = wrapped;
    state.altIndex = altIdx || 0;
    localStorage.setItem(LAST_CH_KEY, String(wrapped));

    var ch = state.channels[wrapped];
    var urls = [ch.u].concat(ch.alt || []);
    var streamUrl = urls[state.altIndex] || ch.u;

    $("osd-num").textContent = String(ch.n);
    $("osd-name").textContent = ch.name;
    $("backdrop-title").textContent = ch.n + " · " + ch.name;
    $("tv-backdrop").classList.remove("hidden");
    $("tv-error").classList.add("hidden");
    $("tv-loading").classList.remove("hidden");
    revealOsd();
    renderDrawerList();

    var video = $("tv-video");
    if (state.hls) {
      try { state.hls.destroy(); } catch (_) {}
      state.hls = null;
    }

    if (window.Hls && window.Hls.isSupported()) {
      var hls = new window.Hls({
        enableWorker: true,
        lowLatencyMode: false,
        manifestLoadingTimeOut: 12000,
        fragLoadingTimeOut: 16000,
        fragLoadingMaxRetry: 4,
      });
      state.hls = hls;
      hls.on(window.Hls.Events.MANIFEST_PARSED, function () {
        applyHlsQuality(hls);
        $("tv-loading").classList.add("hidden");
        $("tv-backdrop").classList.add("hidden");
        video.play().catch(function () {});
      });
      hls.on(window.Hls.Events.ERROR, function (_, data) {
        if (!data || !data.fatal) return;
        if (state.altIndex + 1 < urls.length) {
          selectChannel(wrapped, state.altIndex + 1);
          return;
        }
        showErrorOverlay(ch.name + " est momentanément indisponible. Essayez la chaîne suivante.");
      });
      hls.loadSource(streamUrl);
      hls.attachMedia(video);
    } else {
      video.src = streamUrl;
      video.onloadeddata = function () {
        $("tv-loading").classList.add("hidden");
        $("tv-backdrop").classList.add("hidden");
      };
      video.onerror = function () {
        if (state.altIndex + 1 < urls.length) {
          selectChannel(wrapped, state.altIndex + 1);
          return;
        }
        showErrorOverlay(ch.name + " est momentanément indisponible. Essayez la chaîne suivante.");
      };
      video.play().catch(function () {});
    }
  }

  function renderDrawerList() {
    var listEl = $("channel-list");
    if (!state.channels.length) return;
    $("drawer-title").textContent = "Chaînes (" + state.channels.length + ")";
    // Fenetre virtuelle de 120 chaines autour de l'index courant pour fluidite maximale sur Smart TV
    var start = Math.max(0, state.focusedIdx - 40);
    var end = Math.min(state.channels.length, start + 120);
    state.windowStart = start;

    listEl.innerHTML = "";
    for (var i = start; i < end; i++) {
      (function (idx) {
        var ch = state.channels[idx];
        var btn = document.createElement("button");
        btn.type = "button";
        btn.className = "ch-row" + (idx === state.currentIndex ? " active" : "");
        btn.dataset.index = String(idx);
        var cc = ch.cc ? ch.cc.toUpperCase() : "TV";
        btn.innerHTML =
          '<span class="ch-row-num">' + ch.n + '</span>' +
          '<span class="ch-row-meta"><div class="ch-row-name"></div><div class="ch-row-sub">' + cc + '</div></span>';
        btn.querySelector(".ch-row-name").textContent = ch.name;
        btn.onclick = function () {
          selectChannel(idx);
          toggleDrawer(false);
        };
        listEl.appendChild(btn);
      })(i);
    }
  }

  function focusDrawerIndex(idx) {
    if (!state.channels.length) return;
    var clamped = Math.max(0, Math.min(state.channels.length - 1, idx));
    state.focusedIdx = clamped;
    if (clamped < state.windowStart + 5 || clamped >= state.windowStart + 115) {
      renderDrawerList();
    }
    var target = $("channel-list").querySelector('[data-index="' + clamped + '"]');
    if (target) {
      target.focus();
      target.scrollIntoView({ block: "nearest" });
    }
  }

  function toggleDrawer(open) {
    state.drawerOpen = open === undefined ? !state.drawerOpen : open;
    var drawer = $("channel-drawer");
    if (state.drawerOpen) {
      state.focusedIdx = state.currentIndex;
      renderDrawerList();
      drawer.classList.remove("hidden");
      clearTimeout(state.osdTimer);
      $("tv-osd").classList.remove("osd-hidden");
      setTimeout(function () {
        focusDrawerIndex(state.currentIndex);
      }, 20);
    } else {
      drawer.classList.add("hidden");
      revealOsd();
    }
  }

  function commitDigits() {
    clearTimeout(state.digitTimer);
    var num = parseInt(state.digits, 10);
    state.digits = "";
    $("digit-osd").classList.add("hidden");
    if (!isNaN(num) && num >= 1 && num <= state.channels.length) {
      selectChannel(num - 1);
    } else if (!isNaN(num)) {
      showToast("Chaîne " + num + " introuvable");
    }
  }

  function handleTvKey(e) {
    if ($("tv-shell").classList.contains("hidden")) return;
    var k = e.key;
    var kc = e.keyCode;

    if (k >= "0" && k <= "9") {
      e.preventDefault();
      state.digits = state.digits.length >= 4 ? k : state.digits + k;
      $("digit-osd").textContent = "Ch. " + state.digits;
      $("digit-osd").classList.remove("hidden");
      clearTimeout(state.digitTimer);
      state.digitTimer = setTimeout(commitDigits, 1200);
      return;
    }

    if (state.digits && (k === "Enter" || kc === 13)) {
      e.preventDefault();
      commitDigits();
      return;
    }

    // Back / Return sur LG webOS (461) et Samsung Tizen (10009)
    if (k === "Escape" || k === "Backspace" || kc === 461 || kc === 10009) {
      if (state.drawerOpen) {
        e.preventDefault();
        toggleDrawer(false);
      }
      return;
    }

    if (kc === 427 || k === "ChannelUp" || k === "PageUp") {
      e.preventDefault();
      selectChannel(state.currentIndex + 1);
      return;
    }
    if (kc === 428 || k === "ChannelDown" || k === "PageDown") {
      e.preventDefault();
      selectChannel(state.currentIndex - 1);
      return;
    }

    if (state.drawerOpen) {
      if (k === "ArrowDown" || kc === 40) {
        e.preventDefault();
        focusDrawerIndex(state.focusedIdx + 1);
      } else if (k === "ArrowUp" || kc === 38) {
        e.preventDefault();
        focusDrawerIndex(state.focusedIdx - 1);
      } else if (k === "ArrowRight" || kc === 39) {
        e.preventDefault();
        toggleDrawer(false);
      }
      return;
    }

    if (k === "ArrowUp" || kc === 38) {
      e.preventDefault();
      selectChannel(state.currentIndex + 1);
    } else if (k === "ArrowDown" || kc === 40) {
      e.preventDefault();
      selectChannel(state.currentIndex - 1);
    } else if (k === "ArrowLeft" || kc === 37 || k === "Enter" || kc === 13) {
      e.preventDefault();
      toggleDrawer(true);
    } else if (k === "ArrowRight" || kc === 39) {
      e.preventDefault();
      cycleQuality();
    } else if (k === " ") {
      e.preventDefault();
      var video = $("tv-video");
      if (video.paused) video.play().catch(function () {});
      else video.pause();
      revealOsd();
    }
  }

  async function startTvExperience() {
    $("auth-screen").classList.add("hidden");
    $("tv-shell").classList.remove("hidden");
    $("os-pill").textContent = state.osLabel;
    $("btn-quality").textContent = "Qualité : " + qualityLabel(state.quality);

    await loadCatalog();
    if (state.channels.length) {
      var savedIdx = parseInt(localStorage.getItem(LAST_CH_KEY) || "0", 10);
      selectChannel(isNaN(savedIdx) ? 0 : savedIdx);
    } else {
      showErrorOverlay("Catalogue temporairement indisponible. Vérifiez votre connexion.");
    }
    setInterval(function () {
      syncCatalogFromGitHub().catch(function () {});
    }, 3 * 60 * 60 * 1000);
  }

  async function init() {
    state.osLabel = detectSmartTvOs();
    $("btn-quality").onclick = cycleQuality;
    $("btn-open-guide").onclick = function () { toggleDrawer(true); };
    $("btn-close-guide").onclick = function () { toggleDrawer(false); };
    $("btn-retry").onclick = function () { selectChannel(state.currentIndex); };
    $("btn-next").onclick = function () { selectChannel(state.currentIndex + 1); };
    $("btn-guide-err").onclick = function () { toggleDrawer(true); };
    $("tv-video").onclick = revealOsd;

    document.addEventListener("keydown", handleTvKey);

    var existing = await loadAccountVault();
    if (existing) {
      await startTvExperience();
      return;
    }

    $("auth-screen").classList.remove("hidden");
    $("phone-input").focus();
    $("auth-submit").onclick = async function () {
      var errEl = $("auth-error");
      var btn = $("auth-submit");
      errEl.classList.add("hidden");
      btn.disabled = true;
      btn.textContent = "Activation...";
      try {
        await registerAccount($("phone-input").value);
        await startTvExperience();
      } catch (err) {
        errEl.textContent = err && err.message ? err.message : "Inscription impossible pour le moment.";
        errEl.classList.remove("hidden");
      } finally {
        btn.disabled = false;
        btn.textContent = "Continuer";
      }
    };
  }

  document.addEventListener("DOMContentLoaded", init);
})();
