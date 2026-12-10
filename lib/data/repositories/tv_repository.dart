import '../models/stream_info.dart';
import '../models/tv_channel.dart';
import '../services/preferences_service.dart';
import '../services/python_bridge_service.dart';
import '../services/system_bridge_service.dart';
import '../services/witv_api_service.dart';

/// Source unique de vérité pour les chaînes WiTV et le serveur Python local.
class TvRepository {
  TvRepository({
    required PythonBridgeService bridgeService,
    required WitvApiService apiService,
    required PreferencesService preferencesService,
    SystemBridgeService? systemBridge,
  })  : _bridgeService = bridgeService,
        _apiService = apiService,
        _preferencesService = preferencesService,
        _systemBridge = systemBridge ?? SystemBridgeService();

  final PythonBridgeService _bridgeService;
  final WitvApiService _apiService;
  final PreferencesService _preferencesService;
  final SystemBridgeService _systemBridge;

  String? _baseUrl;
  List<TvChannel>? _cachedChannels;

  Future<String> ensureBaseUrl() async {
    if (_baseUrl != null) return _baseUrl!;
    _baseUrl = await _bridgeService.ensureLocalServerBaseUrl();
    return _baseUrl!;
  }

  Future<List<TvChannel>> getChannels({bool forceRefresh = false}) async {
    if (!forceRefresh && _cachedChannels != null) {
      return _cachedChannels!;
    }
    final baseUrl = await ensureBaseUrl();
    final channels = await _apiService.fetchWitvChannels(baseUrl);
    _cachedChannels = channels;
    return channels;
  }

  Future<StreamInfo> resolveStream(
    String channelId, {
    String provider = 'witv',
    bool refresh = false,
    bool nextSource = false,
    String quality = 'auto',
  }) async {
    final baseUrl = await ensureBaseUrl();
    return _apiService.resolveWitvStream(
      baseUrl,
      channelId,
      provider: provider,
      refresh: refresh,
      nextSource: nextSource,
      quality: quality,
    );
  }

  Future<Set<String>> loadFavorites() => _preferencesService.loadFavorites();

  Future<void> saveFavorites(Set<String> ids) =>
      _preferencesService.saveFavorites(ids);

  Future<String?> loadLastChannelId() =>
      _preferencesService.loadLastChannelId();

  Future<void> saveLastChannelId(String channelId) =>
      _preferencesService.saveLastChannelId(channelId);

  Future<String> loadQualityMode() => _preferencesService.loadQualityMode();

  Future<void> saveQualityMode(String mode) =>
      _preferencesService.saveQualityMode(mode);

  Future<AppSystemInfo> getAppInfo() => _systemBridge.getAppInfo();
}
