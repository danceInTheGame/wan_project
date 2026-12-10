import 'package:flutter/foundation.dart';
import 'package:flutter/services.dart';
import 'package:http/http.dart' as http;

/// Pont natif vers Chaquopy (Android) qui démarre wan_extract.py en local.
///
/// Si l'APK est compilé avec `--dart-define=WAN_SERVER=http://IP:PORT`, le
/// serveur distant est utilisé en priorité (pratique pour tester depuis un PC).
/// S'il ne répond pas, on retombe automatiquement sur le Python embarqué.
class PythonBridgeService {
  PythonBridgeService({
    MethodChannel? channel,
    http.Client? httpClient,
    String? serverUrl,
  })  : _channel = channel ?? const MethodChannel('com.wan.tv/python'),
        _client = httpClient ?? http.Client(),
        _serverUrl =
            (serverUrl ?? const String.fromEnvironment('WAN_SERVER')).trim();

  final MethodChannel _channel;
  final http.Client _client;
  final String _serverUrl;

  Future<String> ensureLocalServerBaseUrl() async {
    final remote = await _probeRemoteServer();
    if (remote != null) return remote;

    final port = await _channel.invokeMethod<int>('ensureServerStarted');
    if (port == null || port <= 0) {
      throw StateError('Port du serveur Python invalide : $port');
    }
    return 'http://127.0.0.1:$port';
  }

  Future<String?> _probeRemoteServer() async {
    if (_serverUrl.isEmpty) return null;
    final base = _serverUrl.replaceFirst(RegExp(r'/+$'), '');
    try {
      final response = await _client
          .get(
            Uri.parse('$base/health'),
            headers: const <String, String>{'Accept': 'application/json'},
          )
          .timeout(const Duration(milliseconds: 1200));
      if (response.statusCode == 200) {
        debugPrint('Wan: serveur distant actif sur $base');
        return base;
      }
    } catch (_) {
      // PC injoignable : on utilise le serveur Python embarque.
    }
    return null;
  }
}
