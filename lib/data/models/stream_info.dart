/// Informations de flux extraites par le serveur Python embarqué.
class StreamInfo {
  const StreamInfo({
    required this.channelId,
    required this.name,
    required this.directUrl,
    required this.proxyUrl,
    required this.verified,
    this.expiresInSeconds,
    this.sourceLabel,
    this.quality = 'auto',
  });

  final String channelId;
  final String name;
  final String directUrl;
  final String proxyUrl;
  final bool verified;
  final int? expiresInSeconds;
  final String? sourceLabel;
  final String quality;

  factory StreamInfo.fromJson(Map<String, dynamic> json, String baseUrl) {
    final id = (json['channel_id'] ?? '').toString();
    final prov = (json['provider'] ?? 'tvgarden').toString();
    final proxy =
        (json['proxy_url'] ?? '$baseUrl/hls/$prov/$id.m3u8').toString();
    final exp = json['expires_in'];
    final label = json['source_label']?.toString();
    final qual = (json['quality'] ?? 'auto').toString();
    return StreamInfo(
      channelId: id,
      name: (json['name'] ?? '').toString(),
      directUrl: (json['url'] ?? '').toString(),
      proxyUrl: proxy,
      verified: json['verified'] == true,
      expiresInSeconds: exp is int ? exp : int.tryParse(exp?.toString() ?? ''),
      sourceLabel: (label != null && label.isNotEmpty) ? label : null,
      quality: qual,
    );
  }
}
