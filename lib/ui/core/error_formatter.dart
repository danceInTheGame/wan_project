import 'dart:async';
import 'dart:io';

/// Exception métier portant un message déjà adapté à l'utilisateur final.
class WanUserException implements Exception {
  const WanUserException(this.userMessage);

  final String userMessage;

  @override
  String toString() => userMessage;
}

/// Convertit toute erreur technique (réseau, HTTP, Python, ExoPlayer) en
/// message clair et rassurant sans jamais exposer de détails techniques.
class ErrorFormatter {
  const ErrorFormatter._();

  static bool _looksLikeNetworkError(Object err, String rawLow) {
    if (err is TimeoutException || err is SocketException || err is HttpException) {
      return true;
    }
    return rawLow.contains('socketexception') ||
        rawLow.contains('timeout') ||
        rawLow.contains('timed out') ||
        rawLow.contains('failed host lookup') ||
        rawLow.contains('connection refused') ||
        rawLow.contains('connection reset') ||
        rawLow.contains('network is unreachable') ||
        rawLow.contains('clientexception');
  }

  static String formatRegistrationError(Object error) {
    if (error is WanUserException) return error.userMessage;
    if (error is FormatException) return error.message;
    final low = error.toString().toLowerCase();
    if (_looksLikeNetworkError(error, low)) {
      return 'Connexion internet indisponible ou trop lente. Vérifiez votre réseau et réessayez.';
    }
    return 'Impossible de finaliser l’inscription pour le moment. Veuillez réessayer dans un instant.';
  }

  static String formatBootError(Object error) {
    if (error is WanUserException) return error.userMessage;
    final low = error.toString().toLowerCase();
    if (_looksLikeNetworkError(error, low)) {
      return 'Connexion internet insuffisante au démarrage. Vérifiez votre réseau et réessayez.';
    }
    return 'Le lecteur TV n’a pas pu démarrer correctement. Appuyez sur Réessayer.';
  }

  static String formatPlaybackError(Object? error, {String? channelName}) {
    if (error is WanUserException) return error.userMessage;
    final raw = (error ?? '').toString();
    final low = raw.toLowerCase();
    if (error != null && _looksLikeNetworkError(error, low)) {
      return 'Connexion trop lente ou instable. Vérifiez votre réseau ou activez le mode Éco.';
    }
    if (channelName != null && channelName.isNotEmpty) {
      return '$channelName est momentanément indisponible. Essayez une autre source ou passez à la chaîne suivante.';
    }
    return 'Cette chaîne est momentanément indisponible. Essayez une autre source ou passez à la chaîne suivante.';
  }
}
