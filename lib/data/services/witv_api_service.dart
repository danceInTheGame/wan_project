import 'dart:convert';

import 'package:flutter/foundation.dart';
import 'package:http/http.dart' as http;

import '../../ui/core/error_formatter.dart';
import '../models/stream_info.dart';
import '../models/tv_channel.dart';

List<TvChannel> _parseChannels(Map<String, Object?> payload) {
  final body = payload['body'] as String;
  final baseUrl = payload['baseUrl'] as String;
  final decoded = jsonDecode(body) as Map<String, dynamic>;
  final rawList = (decoded['channels'] as List<dynamic>? ?? <dynamic>[])
      .cast<Map<String, dynamic>>();
  final result = <TvChannel>[];
  for (var i = 0; i < rawList.length; i++) {
    final parsed = TvChannel.fromJson(rawList[i], baseUrl);
    if (parsed.channelNumber == null) {
      result.add(
        TvChannel(
          id: parsed.id,
          provider: parsed.provider,
          name: parsed.name,
          pageUrl: parsed.pageUrl,
          hlsProxyUrl: parsed.hlsProxyUrl,
          category: parsed.category,
          country: parsed.country,
          channelNumber: i + 1,
        ),
      );
    } else {
      result.add(parsed);
    }
  }
  return result;
}

/// Client HTTP vers l'API locale exposée par witv_extract.py.
class WitvApiService {
  WitvApiService({http.Client? httpClient})
      : _client = httpClient ?? http.Client();

  final http.Client _client;

  Future<List<TvChannel>> fetchWitvChannels(String baseUrl) async {
    final uri = Uri.parse('$baseUrl/api/channels').replace(
      queryParameters: const <String, String>{
        'provider': 'wan',
        'limit': '0',
      },
    );
    final response = await _client
        .get(uri, headers: const {'Accept': 'application/json'})
        .timeout(const Duration(seconds: 25));

    if (response.statusCode != 200) {
      throw const WanUserException(
        'Impossible de charger la liste des chaînes pour le moment.',
      );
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
    bool strictVerify = false,
    String quality = 'auto',
  }) async {
    final uri = Uri.parse('$baseUrl/api/stream').replace(
      queryParameters: <String, String>{
        'provider': provider,
        'id': channelId,
        'quality': quality,
        if (strictVerify) 'verify': '1',
        if (strictVerify) 'strict': '1',
        if (refresh) 'refresh': '1',
        if (nextSource) 'next_source': '1',
      },
    );
    final response = await _client
        .get(uri, headers: const {'Accept': 'application/json'})
        .timeout(const Duration(seconds: 30));

    if (response.statusCode != 200) {
      throw const WanUserException(
        'Cette chaîne est momentanément indisponible. Essayez une autre source ou passez à la suivante.',
      );
    }
    final decoded = jsonDecode(response.body) as Map<String, dynamic>;
    return StreamInfo.fromJson(decoded, baseUrl);
  }
}
