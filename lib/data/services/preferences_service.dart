import 'package:shared_preferences/shared_preferences.dart';

/// Persistance locale des favoris et de la dernière chaîne regardée.
class PreferencesService {
  static const String _favoritesKey = 'witv_favorites';
  static const String _lastChannelKey = 'witv_last_channel';
  static const String _qualityModeKey = 'witv_quality_mode';

  Future<Set<String>> loadFavorites() async {
    final prefs = await SharedPreferences.getInstance();
    return (prefs.getStringList(_favoritesKey) ?? const <String>[]).toSet();
  }

  Future<void> saveFavorites(Set<String> ids) async {
    final prefs = await SharedPreferences.getInstance();
    await prefs.setStringList(_favoritesKey, ids.toList()..sort());
  }

  Future<String?> loadLastChannelId() async {
    final prefs = await SharedPreferences.getInstance();
    return prefs.getString(_lastChannelKey);
  }

  Future<void> saveLastChannelId(String channelId) async {
    final prefs = await SharedPreferences.getInstance();
    await prefs.setString(_lastChannelKey, channelId);
  }

  Future<String> loadQualityMode() async {
    final prefs = await SharedPreferences.getInstance();
    final val = prefs.getString(_qualityModeKey);
    if (val == 'eco' || val == 'hd' || val == 'auto') {
      return val!;
    }
    return 'auto';
  }

  Future<void> saveQualityMode(String mode) async {
    final prefs = await SharedPreferences.getInstance();
    await prefs.setString(_qualityModeKey, mode);
  }
}
