/// Modèle représentant une chaîne WiTV ou Garden TV unifiée dans Wan.
class TvChannel {
  const TvChannel({
    required this.id,
    required this.name,
    required this.pageUrl,
    required this.hlsProxyUrl,
    required this.category,
    this.provider = 'witv',
    this.country,
    this.channelNumber,
  });

  final String id;
  final String provider;
  final String name;
  final String pageUrl;
  final String hlsProxyUrl;
  final String category;
  final String? country;
  final int? channelNumber;

  String get key => '$provider:$id';

  String get badgeLabel =>
      channelNumber?.toString() ??
      ((country != null && country!.isNotEmpty)
          ? country!.toUpperCase()
          : 'TV');

  factory TvChannel.fromJson(Map<String, dynamic> json, String baseUrl) {
    final id = (json['id'] ?? '').toString();
    final provider = (json['provider'] ?? 'witv').toString();
    final rawName = (json['name'] ?? 'Chaîne $id').toString();
    final pageUrl = (json['page_url'] ?? '').toString();
    final rawCountry = json['country']?.toString();
    final proxy = (json['hls_proxy'] ?? '$baseUrl/hls/$provider/$id.m3u8')
        .toString();
    final rawNum = json['channel_number'];
    final numId = rawNum is int
        ? rawNum
        : (rawNum is num ? rawNum.toInt() : int.tryParse(rawNum?.toString() ?? ''));
    return TvChannel(
      id: id,
      provider: provider,
      name: _cleanChannelName(rawName),
      pageUrl: pageUrl,
      hlsProxyUrl: proxy,
      category: inferCategory(rawName),
      country: rawCountry,
      channelNumber: numId,
    );
  }

  static String _cleanChannelName(String name) {
    return name
        .replaceAll(RegExp(r'\s+[0-9a-fA-F]{12,}$'), '')
        .replaceAll(RegExp(r'\s+Fr$', caseSensitive: false), '')
        .replaceAll(RegExp(r'\s+Hd$', caseSensitive: false), ' HD')
        .trim();
  }

  static String inferCategory(String name) {
    final low = name.toLowerCase();
    if (low.contains('sport') ||
        low.contains('bein') ||
        low.contains('eurosport') ||
        low.contains('foot') ||
        low.contains('equipe') ||
        low.contains('golf') ||
        low.contains('moto') ||
        low.contains('racing')) {
      return 'Sport';
    }
    if (low.contains('cine') ||
        low.contains('ocs') ||
        low.contains('tcm') ||
        low.contains('action') ||
        low.contains('paramount') ||
        low.contains('series') ||
        low.contains('film') ||
        low.contains('movie') ||
        low.contains('13eme') ||
        low.contains('syfy') ||
        low.contains('polar')) {
      return 'Cinéma & Séries';
    }
    if (low.contains('bfm') ||
        low.contains('cnews') ||
        low.contains('lci') ||
        low.contains('franceinfo') ||
        low.contains('euronews') ||
        low.contains('africanews') ||
        low.contains('news') ||
        low.contains('info')) {
      return 'Info';
    }
    if (low.contains('disney') ||
        low.contains('nick') ||
        low.contains('gulli') ||
        low.contains('cartoon') ||
        low.contains('boomerang') ||
        low.contains('tiji') ||
        low.contains('canal j') ||
        low.contains('manga') ||
        low.contains('piwi') ||
        low.contains('teletoon') ||
        low.contains('kids') ||
        low.contains('junior') ||
        low.contains('anime')) {
      return 'Jeunesse';
    }
    if (low.contains('nat geo') ||
        low.contains('planete') ||
        low.contains('histoire') ||
        low.contains('science') ||
        low.contains('discovery') ||
        low.contains('ushuaia') ||
        low.contains('animaux') ||
        low.contains('chasse') ||
        low.contains('nature') ||
        low.contains('voyage')) {
      return 'Découverte';
    }
    return 'Général';
  }
}
