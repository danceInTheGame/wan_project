import 'package:flutter/foundation.dart';

import 'package:witv_tv/data/models/wan_account.dart';
import 'package:witv_tv/data/services/account_service.dart';

/// État de l'écran de connexion initiale (numéro de téléphone).
class RegistrationViewModel extends ChangeNotifier {
  RegistrationViewModel({required AccountService accountService})
      : _accountService = accountService;

  final AccountService _accountService;

  bool _isSubmitting = false;
  String? _errorMessage;

  bool get isSubmitting => _isSubmitting;
  String? get errorMessage => _errorMessage;

  Future<WanAccount?> submitPhone(String phone) async {
    if (_isSubmitting) return null;
    _isSubmitting = true;
    _errorMessage = null;
    notifyListeners();

    try {
      final account = await _accountService.registerWithPhone(phone);
      _isSubmitting = false;
      notifyListeners();
      return account;
    } catch (e) {
      final msg = e.toString();
      _errorMessage = msg.startsWith('Exception: ')
          ? msg.substring(11)
          : (msg.startsWith('FormatException: ') ? msg.substring(17) : msg);
      _isSubmitting = false;
      notifyListeners();
      return null;
    }
  }
}
