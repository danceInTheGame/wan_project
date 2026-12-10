import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:flutter/foundation.dart';
import 'package:http/http.dart' as http;
import 'package:shared_preferences/shared_preferences.dart';

import 'system_bridge_service.dart';

class SemanticAppVersion implements Comparable<SemanticAppVersion> {
  const SemanticAppVersion(
    this.major,
    this.minor,
    this.patch, [
    this.build,
  ]);

  final int major;
  final int minor;
  final int patch;
  final int? build;

  static SemanticAppVersion? tryParse(String raw, {int? fallbackBuild}) {
    final cleaned = raw.trim();
    final match = RegExp(r'(\d+)\.(\d+)\.(\d+)(?:\+(\d+))?').firstMatch(cleaned);
    if (match == null) return null;
    final maj = int.parse(match.group(1)!);
    final min = int.parse(match.group(2)!);
    final pat = int.parse(match.group(3)!);
    final bld = match.group(4) != null ? int.parse(match.group(4)!) : fallbackBuild;
    return SemanticAppVersion(maj, min, pat, bld);
  }

  bool isNewerThan(SemanticAppVersion current) => compareTo(current) > 0;

  @override
  int compareTo(SemanticAppVersion other) {
    if (major != other.major) return major.compareTo(other.major);
    if (minor != other.minor) return minor.compareTo(other.minor);
    if (patch != other.patch) return patch.compareTo(other.patch);
    if (build != null && other.build != null) {
      return build!.compareTo(other.build!);
    }
    return 0;
  }
}

class GitHubReleaseInfo {
  const GitHubReleaseInfo({
    required this.tagName,
    required this.version,
    required this.apkUrl,
    required this.apkName,
    required this.apkSize,
    this.sha256Hex,
  });

  final String tagName;
  final SemanticAppVersion version;
  final String apkUrl;
  final String apkName;
  final int apkSize;
  final String? sha256Hex;
}

/// Service de mise à jour automatique silencieuse via GitHub Releases.
class AppUpdateService extends ChangeNotifier {
  AppUpdateService({
    http.Client? httpClient,
    SystemBridgeService? systemBridge,
    this.repoSlug = defaultRepoSlug,
    this.fallbackRepoSlug = defaultPublicReleasesSlug,
    this.manifestUrl = defaultManifestUrl,
  })  : _client = httpClient ?? http.Client(),
        _systemBridge = systemBridge ?? SystemBridgeService();

  static const String defaultRepoSlug = 'danceInTheGame/wan_project';
  static const String defaultPublicReleasesSlug = '';
  static const String defaultManifestUrl =
      'https://raw.githubusercontent.com/danceInTheGame/wan_project/main/updates/manifest.json';
  static const String _etagKey = 'wan_update_release_etag';
  static const String _lastCheckKey = 'wan_update_last_check_ms';
  static const Duration _resumeCooldown = Duration(minutes: 15);
  static const Duration _periodicInterval = Duration(hours: 3);

  final http.Client _client;
  final SystemBridgeService _systemBridge;
  final String repoSlug;
  final String fallbackRepoSlug;
  final String manifestUrl;

  Timer? _periodicTimer;
  Timer? _startupTimer;
  bool _started = false;
  bool _checking = false;
  bool _disposed = false;

  String? _pendingApkPath;
  String? _pendingVersionLabel;
  bool _needsInstallPermission = false;
  bool _installLaunchedForCurrentFile = false;

  String? get pendingVersionLabel => _pendingVersionLabel;
  bool get needsInstallPermission => _needsInstallPermission;
  bool get hasPendingUpdate => _pendingApkPath != null;

  void start() {
    if (_started || _disposed) return;
    _started = true;
    // Laisse d'abord démarrer le lecteur TV avant de lancer le contrôle réseau.
    _startupTimer = Timer(const Duration(seconds: 4), () {
      unawaited(checkAndApplyUpdate(forceNetwork: true));
    });
    _periodicTimer = Timer.periodic(_periodicInterval, (_) {
      unawaited(checkAndApplyUpdate());
    });
  }

  Future<void> onAppResumed() async {
    if (_disposed) return;
    if (_pendingApkPath != null && _needsInstallPermission) {
      final canInstall = await _systemBridge.canRequestPackageInstalls();
      if (canInstall) {
        await _triggerInstall(_pendingApkPath!);
        return;
      }
    }
    await checkAndApplyUpdate();
  }

  Future<void> requestInstallPermissionAndRetry() async {
    await _systemBridge.openInstallPermissionSettings();
  }

  /// Sélectionne le meilleur fichier APK parmi les pièces jointes de la release.
  static Map<String, dynamic>? selectApkAsset(List<dynamic> assets) {
    Map<String, dynamic>? best;
    var bestScore = -1;
    for (final raw in assets) {
      if (raw is! Map<String, dynamic>) continue;
      final name = (raw['name'] ?? '').toString().toLowerCase();
      final url = (raw['browser_download_url'] ?? '').toString();
      if (!name.endsWith('.apk') || url.isEmpty) continue;
      if (name.contains('debug') || name.contains('unsigned')) continue;
      var score = 10;
      if (name.contains('arm64')) score += 5;
      if (name.contains('release')) score += 3;
      if (name.contains('wan')) score += 2;
      if (score > bestScore) {
        bestScore = score;
        best = raw;
      }
    }
    return best;
  }

  /// Extrait un SHA-256 hexadécimal depuis le champ `digest` de GitHub (`sha256:...`).
  static String? parseSha256Digest(Object? rawDigest) {
    if (rawDigest == null) return null;
    final text = rawDigest.toString().trim().toLowerCase();
    final cleaned = text.startsWith('sha256:') ? text.substring(7) : text;
    if (RegExp(r'^[0-9a-f]{64}$').hasMatch(cleaned)) {
      return cleaned;
    }
    return null;
  }

  Future<void> checkAndApplyUpdate({bool forceNetwork = false}) async {
    if (_checking || _disposed) return;
    _checking = true;
    try {
      final prefs = await SharedPreferences.getInstance();
      final nowMs = DateTime.now().millisecondsSinceEpoch;
      final lastMs = prefs.getInt(_lastCheckKey) ?? 0;
      if (!forceNetwork && (nowMs - lastMs) < _resumeCooldown.inMilliseconds) {
        return;
      }

      final appInfo = await _systemBridge.getAppInfo();
      if (appInfo.updatesDir.isEmpty) {
        // Hors Android ou répertoire indisponible (ex: tests widgets).
        return;
      }

      final localVersion = SemanticAppVersion.tryParse(
            appInfo.versionName,
            fallbackBuild: appInfo.versionCode,
          ) ??
          SemanticAppVersion(1, 0, 0, appInfo.versionCode);

      final release = await fetchLatestRelease(
        localVersion: localVersion,
        prefs: prefs,
      );
      await prefs.setInt(_lastCheckKey, nowMs);
      if (release == null) {
        await _cleanupUpdatesDir(appInfo.updatesDir, keepFileName: null);
        return;
      }

      final targetName =
          'wan_${release.version.major}.${release.version.minor}.${release.version.patch}'
          '${release.version.build != null ? '_${release.version.build}' : ''}.apk';
      final apkFile = File('${appInfo.updatesDir}/$targetName');

      if (!await _isReadyValidApk(apkFile, release, appInfo)) {
        final downloaded = await _downloadAndVerifyApk(
          release: release,
          targetFile: apkFile,
          appInfo: appInfo,
        );
        if (!downloaded) return;
      }

      await _cleanupUpdatesDir(appInfo.updatesDir, keepFileName: targetName);
      _pendingApkPath = apkFile.path;
      _pendingVersionLabel = release.tagName;

      if (!_installLaunchedForCurrentFile) {
        await _triggerInstall(apkFile.path);
      }
    } catch (_) {
      // Silencieux : ne jamais perturber la lecture TV sur erreur réseau passagère.
    } finally {
      _checking = false;
    }
  }

  Future<GitHubReleaseInfo?> fetchLatestRelease({
    required SemanticAppVersion localVersion,
    SharedPreferences? prefs,
  }) async {
    for (final slug in <String>[repoSlug, fallbackRepoSlug]) {
      if (slug.trim().isEmpty) continue;
      final rel = await _fetchGitHubReleaseForSlug(
        slug: slug,
        localVersion: localVersion,
        prefs: slug == repoSlug ? prefs : null,
      );
      if (rel != null) return rel;
    }
    return _fetchManifestRelease(localVersion: localVersion);
  }

  Future<GitHubReleaseInfo?> _fetchManifestRelease({
    required SemanticAppVersion localVersion,
  }) async {
    if (manifestUrl.trim().isEmpty) return null;
    try {
      final response = await _client
          .get(
            Uri.parse(manifestUrl),
            headers: const <String, String>{
              'Accept': 'application/json',
              'User-Agent': 'WanAndroidUpdater/1.0',
            },
          )
          .timeout(const Duration(seconds: 10));
      if (response.statusCode != 200) return null;
      final decoded = jsonDecode(response.body);
      if (decoded is! Map<String, dynamic>) return null;
      final verRaw =
          (decoded['app_version'] ?? decoded['version'] ?? decoded['tag_name'] ?? '')
              .toString()
              .trim();
      final apkUrl = (decoded['apk_url'] ?? decoded['url'] ?? '').toString().trim();
      if (verRaw.isEmpty || !apkUrl.startsWith('https://')) return null;
      final remoteVersion = SemanticAppVersion.tryParse(verRaw);
      if (remoteVersion == null || !remoteVersion.isNewerThan(localVersion)) {
        return null;
      }
      final rawSize = decoded['apk_size'] ?? decoded['size'];
      final apkSize = rawSize is num
          ? rawSize.toInt()
          : int.tryParse(rawSize?.toString() ?? '') ?? 0;
      return GitHubReleaseInfo(
        tagName: verRaw,
        version: remoteVersion,
        apkUrl: apkUrl,
        apkName: (decoded['apk_name'] ?? 'wan-release-latest-arm64.apk').toString(),
        apkSize: apkSize,
        sha256Hex: parseSha256Digest(decoded['apk_sha256'] ?? decoded['sha256']),
      );
    } catch (_) {
      return null;
    }
  }

  Future<GitHubReleaseInfo?> _fetchGitHubReleaseForSlug({
    required String slug,
    required SemanticAppVersion localVersion,
    SharedPreferences? prefs,
  }) async {
    try {
      final uri = Uri.parse(
        'https://api.github.com/repos/$slug/releases/latest',
      );
      final headers = <String, String>{
        'Accept': 'application/vnd.github+json',
        'X-GitHub-Api-Version': '2022-11-28',
        'User-Agent': 'WanAndroidUpdater/1.0',
      };
      final savedEtag = prefs?.getString(_etagKey);
      if (savedEtag != null && savedEtag.isNotEmpty) {
        headers['If-None-Match'] = savedEtag;
      }

      final response = await _client
          .get(uri, headers: headers)
          .timeout(const Duration(seconds: 12));

      if (response.statusCode == 304 || response.statusCode != 200) {
        return null;
      }

      final newEtag = response.headers['etag'];
      if (newEtag != null && newEtag.isNotEmpty && prefs != null) {
        await prefs.setString(_etagKey, newEtag);
      }

      final decoded = jsonDecode(response.body);
      if (decoded is! Map<String, dynamic>) return null;
      if (decoded['draft'] == true || decoded['prerelease'] == true) return null;

      final tagName = (decoded['tag_name'] ?? '').toString().trim();
      final remoteVersion = SemanticAppVersion.tryParse(tagName) ??
          SemanticAppVersion.tryParse((decoded['name'] ?? '').toString());
      if (remoteVersion == null || !remoteVersion.isNewerThan(localVersion)) {
        return null;
      }

      final assets = decoded['assets'];
      if (assets is! List<dynamic>) return null;
      final apkAsset = selectApkAsset(assets);
      if (apkAsset == null) return null;
      final apkUrl = (apkAsset['browser_download_url'] ?? '').toString().trim();
      if (!apkUrl.startsWith('https://')) return null;

      return GitHubReleaseInfo(
        tagName: tagName,
        version: remoteVersion,
        apkUrl: apkUrl,
        apkName: (apkAsset['name'] ?? 'wan.apk').toString(),
        apkSize: (apkAsset['size'] as num?)?.toInt() ?? 0,
        sha256Hex: parseSha256Digest(apkAsset['digest']),
      );
    } catch (_) {
      return null;
    }
  }

  Future<bool> _isReadyValidApk(
    File apkFile,
    GitHubReleaseInfo release,
    AppSystemInfo appInfo,
  ) async {
    if (!await apkFile.exists()) return false;
    final len = await apkFile.length();
    if (len <= 0 || (release.apkSize > 0 && len != release.apkSize)) {
      return false;
    }
    if (release.sha256Hex != null) {
      final actualHash = await _systemBridge.sha256File(apkFile.path);
      if (actualHash != release.sha256Hex) return false;
    }
    final verified = await _systemBridge.verifyApk(apkFile.path);
    if (!verified.valid) return false;
    if (verified.packageName != null &&
        verified.packageName != appInfo.packageName) {
      return false;
    }
    if (verified.versionCode != null &&
        verified.versionCode! < appInfo.versionCode) {
      return false;
    }
    return true;
  }

  Future<bool> _downloadAndVerifyApk({
    required GitHubReleaseInfo release,
    required File targetFile,
    required AppSystemInfo appInfo,
  }) async {
    final partFile = File('${targetFile.path}.part');
    await targetFile.parent.create(recursive: true);

    var existingBytes = await partFile.exists() ? await partFile.length() : 0;
    if (release.apkSize > 0 && existingBytes > release.apkSize) {
      await partFile.delete();
      existingBytes = 0;
    }

    final req = http.Request('GET', Uri.parse(release.apkUrl));
    req.headers['User-Agent'] = 'WanAndroidUpdater/1.0';
    if (existingBytes > 0) {
      req.headers['Range'] = 'bytes=$existingBytes-';
    }

    final streamed = await _client.send(req).timeout(const Duration(seconds: 30));
    if (streamed.statusCode != 200 && streamed.statusCode != 206) {
      return false;
    }

    final append = streamed.statusCode == 206 && existingBytes > 0;
    final sink = partFile.openWrite(
      mode: append ? FileMode.append : FileMode.write,
    );
    try {
      await for (final chunk in streamed.stream) {
        sink.add(chunk);
      }
      await sink.flush();
    } finally {
      await sink.close();
    }

    final finalLen = await partFile.length();
    if (finalLen <= 0 || (release.apkSize > 0 && finalLen != release.apkSize)) {
      return false;
    }

    if (release.sha256Hex != null) {
      final actualHash = await _systemBridge.sha256File(partFile.path);
      if (actualHash != release.sha256Hex) {
        await partFile.delete();
        return false;
      }
    }

    final verified = await _systemBridge.verifyApk(partFile.path);
    if (!verified.valid ||
        (verified.packageName != null &&
            verified.packageName != appInfo.packageName)) {
      await partFile.delete();
      return false;
    }

    if (await targetFile.exists()) {
      await targetFile.delete();
    }
    await partFile.rename(targetFile.path);
    _installLaunchedForCurrentFile = false;
    return true;
  }

  Future<void> _triggerInstall(String apkPath) async {
    final status = await _systemBridge.installApk(apkPath);
    if (status == 'LAUNCHED') {
      _installLaunchedForCurrentFile = true;
      _needsInstallPermission = false;
      notifyListeners();
    } else if (status == 'NEED_PERMISSION') {
      _needsInstallPermission = true;
      notifyListeners();
    }
  }

  Future<void> _cleanupUpdatesDir(
    String dirPath, {
    required String? keepFileName,
  }) async {
    try {
      final dir = Directory(dirPath);
      if (!await dir.exists()) return;
      await for (final entity in dir.list()) {
        final name = entity.uri.pathSegments.last;
        if (keepFileName != null &&
            (name == keepFileName || name == '$keepFileName.part')) {
          continue;
        }
        await entity.delete();
      }
    } catch (_) {
      // Ignore les erreurs de nettoyage mineures.
    }
  }

  @override
  void dispose() {
    _disposed = true;
    _startupTimer?.cancel();
    _periodicTimer?.cancel();
    super.dispose();
  }
}
