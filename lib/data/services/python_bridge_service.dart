import 'package:flutter/services.dart';

/// Pont natif vers Chaquopy (Android) qui démarre le moteur Python embarqué
/// de Wan en local, sur 127.0.0.1.
///
/// L'application est entièrement autonome : aucun serveur externe ni PC n'est
/// requis. Tout le catalogue et le proxy HLS sont servis par le Python
/// embarqué dans l'APK.
class PythonBridgeService {
  PythonBridgeService({
    MethodChannel? channel,
  }) : _channel = channel ?? const MethodChannel('com.wan.tv/python');

  final MethodChannel _channel;

  Future<String> ensureLocalServerBaseUrl() async {
    final port = await _channel.invokeMethod<int>('ensureServerStarted');
    if (port == null || port <= 0) {
      throw StateError('Port du serveur local invalide : $port');
    }
    return 'http://127.0.0.1:$port';
  }
}
