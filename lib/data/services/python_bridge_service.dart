import 'package:flutter/services.dart';

/// Pont natif vers Chaquopy (Android) qui démarre witv_extract.py en local.
class PythonBridgeService {
  PythonBridgeService({MethodChannel? channel})
      : _channel = channel ?? const MethodChannel('com.witv.tv/python');

  final MethodChannel _channel;

  Future<String> ensureLocalServerBaseUrl() async {
    final port = await _channel.invokeMethod<int>('ensureServerStarted');
    if (port == null || port <= 0) {
      throw StateError('Port du serveur Python invalide : $port');
    }
    return 'http://127.0.0.1:$port';
  }
}
