import 'dart:convert';

import 'package:flutter/foundation.dart';
import 'package:http/http.dart' as http;

import '../models/stream_info.dart';
import '../models/tv_channel.dart';

List<TvChannel> _parseChannels(Map<String, Object?> payload) {
  final body = payload['body'] as String;
  final baseUrl = payload['baseUrl'] as String;
  final decoded = jsonDecode(body) as Map<String, dynamic>;
  final rawList = (decoded['channels'] as List<dynamic>? ?? <dynamic>[])
      .cast<Map<String, dynamic>>();
  return rawList.map((item) => TvChannel.fromJson(item, baseUrl)).toList();
}

/// Client HTTP vers l'API locale exposée par witv_extract.py.
class WitvApiService {
  WitvApiService({http.Client? httpClient})
      : _client = httpClient ?? http.Client();

  final http.Client _client;

  Future<List<TvChannel>> fetchWitvChannels(String baseUrl) async {
    final uri = Uri.parse('$baseUrl/api/channels').replace(
      queryParameters: const <String, String>{
        'provider': 'witv',
        'limit': '500',
      },
    );
    final response = await _client
        .get(uri, headers: const {'Accept': 'application/json'})
        .timeout(const Duration(seconds: 15));

    if (response.statusCode != 200) {
      throw Exception('Erreur catalogue (${response.statusCode})');
    }
    return compute(_parseChannels, <String, Object?>{
      'body': response.body,
      'baseUrl': baseUrl,
    });
  }

  Future<StreamInfo> resolveWitvStream(
    String baseUrl,
    String channelId, {
    String provider = 'witv',
    bool refresh = false,
    bool nextSource = false,
    String quality = 'auto',
  }) async {
    final uri = Uri.parse('$baseUrl/api/stream').replace(
      queryParameters: <String, String>{
        'provider': provider,
        'id': channelId,
        'verify': '1',
        'quality': quality,
        if (refresh) 'refresh': '1',
        if (nextSource) 'next_source': '1',
      },
    );
    final response = await _client
        .get(uri, headers: const {'Accept': 'application/json'})
        .timeout(const Duration(seconds: 30));

    final decoded = jsonDecode(response.body) as Map<String, dynamic>;
    if (response.statusCode != 200) {
      final err = decoded['error']?.toString() ?? 'Erreur HTTP ${response.statusCode}';
      throw Exception(err);
    }
    return StreamInfo.fromJson(decoded, baseUrl);
  }
}
