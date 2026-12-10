import 'dart:async';
import 'dart:ui';

import 'package:flutter/material.dart';

import 'data/models/wan_account.dart';
import 'data/repositories/tv_repository.dart';
import 'data/services/account_service.dart';
import 'data/services/app_update_service.dart';
import 'data/services/preferences_service.dart';
import 'data/services/python_bridge_service.dart';
import 'data/services/witv_api_service.dart';
import 'ui/core/app_theme.dart';
import 'ui/features/auth/view_models/registration_view_model.dart';
import 'ui/features/auth/views/registration_view.dart';
import 'ui/features/tv/view_models/tv_view_model.dart';
import 'ui/features/tv/views/tv_home_view.dart';

void main() {
  WidgetsFlutterBinding.ensureInitialized();

  // Empêche l'exposition de messages ou écrans techniques bruts aux utilisateurs.
  FlutterError.onError = (details) {
    FlutterError.presentError(details);
  };
  PlatformDispatcher.instance.onError = (error, stack) {
    return true;
  };
  ErrorWidget.builder = (_) {
    return const Material(
      color: AppTheme.background,
      child: Center(
        child: Padding(
          padding: EdgeInsets.all(24),
          child: Text(
            'Un problème d’affichage est survenu. Veuillez relancer cette chaîne.',
            textAlign: TextAlign.center,
            style: TextStyle(color: AppTheme.textSecondary, fontSize: 14),
          ),
        ),
      ),
    );
  };

  runApp(const WitvApp());
}

class WitvApp extends StatefulWidget {
  const WitvApp({
    super.key,
    this.viewModel,
    this.accountService,
    this.updateService,
  });

  final TvViewModel? viewModel;
  final AccountService? accountService;
  final AppUpdateService? updateService;

  @override
  State<WitvApp> createState() => _WitvAppState();
}

class _WitvAppState extends State<WitvApp> with WidgetsBindingObserver {
  TvViewModel? _viewModel;
  late final bool _ownsViewModel;

  AccountService? _accountService;
  RegistrationViewModel? _registrationViewModel;
  AppUpdateService? _updateService;
  late final bool _ownsUpdateService;

  bool _checkingAccount = true;
  bool _isRegistered = false;

  @override
  void initState() {
    super.initState();
    WidgetsBinding.instance.addObserver(this);

    if (widget.viewModel != null) {
      _viewModel = widget.viewModel!;
      _ownsViewModel = false;
      _ownsUpdateService = false;
      _checkingAccount = false;
      _isRegistered = true;
      _updateService = widget.updateService;
      return;
    }

    _ownsViewModel = true;
    _accountService = widget.accountService ?? AccountService();
    _ownsUpdateService = widget.updateService == null;
    _updateService = widget.updateService ?? AppUpdateService();
    unawaited(_bootstrapAccountAndApp());
  }

  Future<void> _bootstrapAccountAndApp() async {
    final existing = await _accountService!.loadLocalAccount();
    if (!mounted) return;
    if (existing != null) {
      _startTvExperience();
    } else {
      _registrationViewModel = RegistrationViewModel(
        accountService: _accountService!,
      );
      setState(() {
        _checkingAccount = false;
        _isRegistered = false;
      });
    }
  }

  void _onAccountRegistered(WanAccount _) {
    _registrationViewModel?.dispose();
    _registrationViewModel = null;
    _startTvExperience();
  }

  void _startTvExperience() {
    if (_viewModel == null) {
      final repository = TvRepository(
        bridgeService: PythonBridgeService(),
        apiService: WitvApiService(),
        preferencesService: PreferencesService(),
      );
      _viewModel = TvViewModel(repository: repository);
      unawaited(_viewModel!.initialize());
    }
    _updateService?.start();
    if (mounted) {
      setState(() {
        _checkingAccount = false;
        _isRegistered = true;
      });
    }
  }

  @override
  void didChangeAppLifecycleState(AppLifecycleState state) {
    if (state == AppLifecycleState.resumed) {
      unawaited(_updateService?.onAppResumed());
    }
  }

  @override
  void dispose() {
    WidgetsBinding.instance.removeObserver(this);
    _registrationViewModel?.dispose();
    if (_ownsViewModel) {
      _viewModel?.dispose();
    }
    if (_ownsUpdateService) {
      _updateService?.dispose();
    }
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    Widget home;
    if (_checkingAccount) {
      home = const Scaffold(
        backgroundColor: AppTheme.background,
        body: Center(
          child: CircularProgressIndicator(color: AppTheme.accent),
        ),
      );
    } else if (!_isRegistered && _registrationViewModel != null) {
      home = RegistrationView(
        viewModel: _registrationViewModel!,
        onRegistered: _onAccountRegistered,
      );
    } else {
      home = TvHomeView(
        viewModel: _viewModel!,
        updateService: _updateService,
      );
    }

    return MaterialApp(
      title: 'Wan',
      debugShowCheckedModeBanner: false,
      theme: AppTheme.darkTheme(),
      home: home,
    );
  }
}
