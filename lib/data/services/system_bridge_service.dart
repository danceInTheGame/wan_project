import 'package:flutter/services.dart';
import 'package:shared_preferences/shared_preferences.dart';

class AppSystemInfo {
  const AppSystemInfo({
    required this.packageName,
    required this.versionName,
    required this.versionCode,
    required this.updatesDir,
    required this.canRequestPackageInstalls,
    this.isTv = false,
    this.tvOs = 'android_mobile',
  });

  final String packageName;
  final String versionName;
  final int versionCode;
  final String updatesDir;
  final bool canRequestPackageInstalls;
  final bool isTv;
  final String tvOs;

  String get fullVersion => '$versionName+$versionCode';
}

class ApkVerificationResult {
  const ApkVerificationResult({
    required this.valid,
    this.packageName,
    this.versionName,
    this.versionCode,
  });

  final bool valid;
  final String? packageName;
  final String? versionName;
  final int? versionCode;
}

/// Pont natif Android (infos app, installation APK, coffre chiffré Keystore).
class SystemBridgeService {
  SystemBridgeService({MethodChannel? channel})
      : _channel = channel ?? const MethodChannel('com.witv.tv/system');

  final MethodChannel _channel;
  static const String _fallbackPrefix = 'wan_vault_fallback_';

  Future<AppSystemInfo> getAppInfo() async {
    try {
      final raw = await _channel.invokeMapMethod<String, dynamic>('getAppInfo');
      if (raw != null) {
        return AppSystemInfo(
          packageName: (raw['packageName'] ?? 'com.witv.witv_tv').toString(),
          versionName: (raw['versionName'] ?? '1.0.0').toString(),
          versionCode: (raw['versionCode'] as num?)?.toInt() ?? 1,
          updatesDir: (raw['updatesDir'] ?? '').toString(),
          canRequestPackageInstalls: raw['canRequestPackageInstalls'] == true,
          isTv: raw['isTv'] == true,
          tvOs: (raw['tvOs'] ?? 'android_mobile').toString(),
        );
      }
    } on MissingPluginException {
      // Environnement de test / non-Android.
    }
    return const AppSystemInfo(
      packageName: 'com.witv.witv_tv',
      versionName: '1.0.0',
      versionCode: 1,
      updatesDir: '',
      canRequestPackageInstalls: true,
    );
  }

  Future<String?> sha256File(String path) async {
    try {
      return await _channel.invokeMethod<String>(
        'sha256File',
        <String, dynamic>{'path': path},
      );
    } on MissingPluginException {
      return null;
    }
  }

  Future<ApkVerificationResult> verifyApk(String path) async {
    try {
      final raw = await _channel.invokeMapMethod<String, dynamic>(
        'verifyApk',
        <String, dynamic>{'path': path},
      );
      if (raw != null) {
        return ApkVerificationResult(
          valid: raw['valid'] == true,
          packageName: raw['packageName']?.toString(),
          versionName: raw['versionName']?.toString(),
          versionCode: (raw['versionCode'] as num?)?.toInt(),
        );
      }
    } on MissingPluginException {
      return const ApkVerificationResult(valid: true);
    }
    return const ApkVerificationResult(valid: false);
  }

  Future<bool> canRequestPackageInstalls() async {
    try {
      return await _channel.invokeMethod<bool>('canRequestPackageInstalls') ??
          true;
    } on MissingPluginException {
      return true;
    }
  }

  Future<void> openInstallPermissionSettings() async {
    try {
      await _channel.invokeMethod<bool>('openInstallPermissionSettings');
    } on MissingPluginException {
      // Ignoré hors Android.
    }
  }

  Future<String> installApk(String path) async {
    try {
      return await _channel.invokeMethod<String>(
            'installApk',
            <String, dynamic>{'path': path},
          ) ??
          'UNKNOWN';
    } on MissingPluginException {
      return 'UNSUPPORTED';
    }
  }

  Future<void> saveSecretAccount(String key, String value) async {
    try {
      await _channel.invokeMethod<bool>(
        'saveSecretAccount',
        <String, dynamic>{'key': key, 'value': value},
      );
      return;
    } on MissingPluginException {
      final prefs = await SharedPreferences.getInstance();
      await prefs.setString('$_fallbackPrefix$key', value);
    }
  }

  Future<String?> loadSecretAccount(String key) async {
    try {
      return await _channel.invokeMethod<String>(
        'loadSecretAccount',
        <String, dynamic>{'key': key},
      );
    } on MissingPluginException {
      final prefs = await SharedPreferences.getInstance();
      return prefs.getString('$_fallbackPrefix$key');
    }
  }
}
