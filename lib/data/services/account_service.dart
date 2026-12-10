import 'dart:convert';
import 'dart:math';

import 'package:http/http.dart' as http;

import '../../ui/core/error_formatter.dart';
import '../models/wan_account.dart';
import 'system_bridge_service.dart';

/// Gestion de l'enregistrement unique du numéro de téléphone sur Cloud Firestore
/// et de son stockage chiffré caché sur l'appareil.
class AccountService {
  AccountService({
    http.Client? httpClient,
    SystemBridgeService? systemBridge,
    Random? random,
    this.projectId = defaultProjectId,
    this.collection = defaultCollection,
  })  : _client = httpClient ?? http.Client(),
        _systemBridge = systemBridge ?? SystemBridgeService(),
        _random = random ?? Random.secure();

  static const String defaultProjectId = 'wanproject-3bfa9';
  static const String defaultCollection = 'users';
  static const String _vaultKey = 'wan_user_account_v1';
  static const String _alphabet = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';

  final http.Client _client;
  final SystemBridgeService _systemBridge;
  final Random _random;
  final String projectId;
  final String collection;

  /// Normalise un numéro saisi en format compact (`+` optionnel + chiffres).
  static String? normalizePhone(String raw) {
    final trimmed = raw.trim();
    if (trimmed.isEmpty) return null;
    final hasPlus = trimmed.startsWith('+');
    final digits = trimmed.replaceAll(RegExp(r'[^0-9]'), '');
    if (digits.length < 7 || digits.length > 15) {
      return null;
    }
    return hasPlus ? '+$digits' : digits;
  }

  /// Génère un identifiant unique lisible et aléatoire (ex: `WAN-K7M9P2X4`).
  String generateUserId() {
    final buf = StringBuffer('WAN-');
    for (var i = 0; i < 8; i++) {
      buf.write(_alphabet[_random.nextInt(_alphabet.length)]);
    }
    return buf.toString();
  }

  Future<WanAccount?> loadLocalAccount() async {
    try {
      final raw = await _systemBridge.loadSecretAccount(_vaultKey);
      if (raw == null || raw.isEmpty) return null;
      final decoded = jsonDecode(raw);
      if (decoded is! Map<String, dynamic>) return null;
      final account = WanAccount.fromJson(decoded);
      if (account.id.isEmpty || account.phone.isEmpty) return null;
      return account;
    } catch (_) {
      return null;
    }
  }

  Future<WanAccount> registerWithPhone(String rawPhone) async {
    final phone = normalizePhone(rawPhone);
    if (phone == null) {
      throw const FormatException(
        'Numéro invalide. Entrez un numéro valide (7 à 15 chiffres, ex: +2250700000000).',
      );
    }
    final phoneHash = await _computeAccountHash(phone);

    final appInfo = await _systemBridge.getAppInfo();
    final createdAt = DateTime.now().toUtc().toIso8601String();

    for (var attempt = 0; attempt < 2; attempt++) {
      final userId = generateUserId();
      final account = WanAccount(
        id: userId,
        phone: phone,
        createdAt: createdAt,
        appVersion: appInfo.fullVersion,
      );

      final uri = Uri.parse(
        'https://firestore.googleapis.com/v1/projects/$projectId/'
        'databases/(default)/documents/$collection'
        '?documentId=${Uri.encodeQueryComponent(userId)}',
      );

      final rawDoc = account.toFirestoreDocument();
      final fields = rawDoc['fields'] as Map<String, dynamic>;
      fields['integrity_hash'] = <String, String>{'stringValue': phoneHash};

      final response = await _client
          .post(
            uri,
            headers: const <String, String>{
              'Content-Type': 'application/json; charset=utf-8',
              'Accept': 'application/json',
            },
            body: jsonEncode(rawDoc),
          )
          .timeout(const Duration(seconds: 20));

      if (response.statusCode == 409 && attempt == 0) {
        continue;
      }
      if (response.statusCode == 200 || response.statusCode == 201) {
        await _systemBridge.saveSecretAccount(
          _vaultKey,
          jsonEncode(account.toJson()),
        );
        return account;
      }
      if (response.statusCode == 403) {
        throw const WanUserException(
          'Service d’inscription temporairement indisponible. Réessayez plus tard.',
        );
      }
      throw const WanUserException(
        'Impossible d’enregistrer votre compte pour le moment. Vérifiez votre connexion.',
      );
    }

    throw const WanUserException(
      'Impossible de finaliser la création du compte. Veuillez réessayer.',
    );
  }

  /// Hachage deterministe FNV-1a 256-bit (sans dépendance externe) utilisé comme empreinte d'intégrité.
  Future<String> _computeAccountHash(String phone) async {
    final bytes = utf8.encode('wan:$projectId:$phone');
    var h1 = 0xcbf29ce484222325;
    var h2 = 0x84222325cbf29ce4;
    for (final b in bytes) {
      h1 ^= b;
      h1 = (h1 * 0x100000001b3) & 0xFFFFFFFFFFFFFFFF;
      h2 ^= (b + 0x5A) & 0xFF;
      h2 = (h2 * 0x100000001b3) & 0xFFFFFFFFFFFFFFFF;
    }
    return '${h1.toRadixString(16).padLeft(16, '0')}${h2.toRadixString(16).padLeft(16, '0')}';
  }
}
