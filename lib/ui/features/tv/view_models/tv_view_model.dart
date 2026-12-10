import 'dart:async';

import 'package:flutter/foundation.dart';
import 'package:video_player/video_player.dart';
import 'package:wakelock_plus/wakelock_plus.dart';

import 'package:witv_tv/data/models/stream_info.dart';
import 'package:witv_tv/data/models/tv_channel.dart';
import 'package:witv_tv/data/repositories/tv_repository.dart';
import 'package:witv_tv/ui/core/error_formatter.dart';

typedef VideoControllerFactory = VideoPlayerController Function(Uri url);
typedef WakelockHandler = Future<void> Function(bool enabled);

/// État de l'interface TV géré selon le pattern MVVM.
class TvViewModel extends ChangeNotifier {
  TvViewModel({
    required TvRepository repository,
    VideoControllerFactory? controllerFactory,
    WakelockHandler? wakelockHandler,
    bool? initialTvMode,
  })  : _repository = repository,
        _controllerFactory =
            controllerFactory ?? VideoPlayerController.networkUrl,
        _wakelockHandler = wakelockHandler ?? _defaultWakelock,
        _tvModeOverride = initialTvMode;

  final TvRepository _repository;
  final VideoControllerFactory _controllerFactory;
  final WakelockHandler _wakelockHandler;

  static const List<String> categories = <String>[
    'Toutes',
    'Favoris',
    'Général',
    'Sport',
    'Cinéma & Séries',
    'Info',
    'Jeunesse',
    'Découverte',
  ];

  List<TvChannel> _allChannels = <TvChannel>[];
  Set<String> _favorites = <String>{};
  String _selectedCategory = 'Toutes';
  String _searchQuery = '';

  TvChannel? _currentChannel;
  StreamInfo? _currentStream;
  VideoPlayerController? _controller;
  VoidCallback? _controllerListener;

  bool _isBootstrapping = true;
  bool _isResolvingStream = false;
  bool _isMuted = false;
  bool _isFullscreen = false;
  int _errorRecoveryStep = 0;
  Timer? _recoveryTimer;
  bool _disposed = false;
  int _selectionToken = 0;
  String _qualityMode = 'auto';
  bool _isTvMode = false;
  bool? _tvModeOverride;
  String _tvOs = 'android_mobile';

  String? _bootError;
  String? _playerError;

  bool get isBootstrapping => _isBootstrapping;
  bool get isResolvingStream => _isResolvingStream;
  bool get isMuted => _isMuted;
  bool get isFullscreen => _isFullscreen;
  bool get isTvMode => _tvModeOverride ?? _isTvMode;
  String get tvOs => _tvOs;
  List<TvChannel> get allChannels => List<TvChannel>.unmodifiable(_allChannels);
  String get qualityMode => _qualityMode;
  String get qualityLabel {
    switch (_qualityMode) {
      case 'eco':
        return 'Éco';
      case 'hd':
        return 'HD';
      default:
        return 'Auto';
    }
  }
  String? get bootError => _bootError;
  String? get playerError => _playerError;
  String get selectedCategory => _selectedCategory;
  String get searchQuery => _searchQuery;
  TvChannel? get currentChannel => _currentChannel;
  StreamInfo? get currentStream => _currentStream;
  VideoPlayerController? get controller => _controller;
  Set<String> get favorites => Set<String>.unmodifiable(_favorites);
  int get totalChannelCount => _allChannels.length;

  List<TvChannel> get filteredChannels {
    final query = _searchQuery.trim().toLowerCase();
    return _allChannels.where((ch) {
      if (_selectedCategory == 'Favoris' && !isFavorite(ch)) {
        return false;
      }
      if (_selectedCategory != 'Toutes' &&
          _selectedCategory != 'Favoris' &&
          ch.category != _selectedCategory) {
        return false;
      }
      if (query.isNotEmpty) {
        final matchName = ch.name.toLowerCase().contains(query);
        final matchId = ch.id.toLowerCase().contains(query);
        final matchCountry =
            (ch.country ?? '').toLowerCase().contains(query);
        if (!matchName && !matchId && !matchCountry) return false;
      }
      return true;
    }).toList(growable: false);
  }

  Future<void> initialize() async {
    _isBootstrapping = true;
    _bootError = null;
    notifyListeners();

    try {
      final sysInfo = await _repository.getAppInfo();
      _isTvMode = sysInfo.isTv;
      _tvOs = sysInfo.tvOs;
      _favorites = await _repository.loadFavorites();
      _qualityMode = await _repository.loadQualityMode();
      final lastId = await _repository.loadLastChannelId();
      _allChannels = await _repository.getChannels();

      _isBootstrapping = false;
      notifyListeners();

      if (_allChannels.isNotEmpty) {
        final initial = _allChannels.firstWhere(
          (ch) => ch.key == lastId || ch.id == lastId,
          orElse: () => _allChannels.first,
        );
        unawaited(selectChannel(initial));
      }
    } catch (e) {
      _bootError = ErrorFormatter.formatBootError(e);
      _isBootstrapping = false;
      notifyListeners();
    }
  }

  Future<void> reloadCatalog() async {
    try {
      _allChannels = await _repository.getChannels(forceRefresh: true);
      notifyListeners();
    } catch (e) {
      _bootError = ErrorFormatter.formatBootError(e);
      notifyListeners();
    }
  }

  void setTvMode(bool enabled) {
    _tvModeOverride = enabled;
    notifyListeners();
  }

  void setCategory(String category) {
    if (_selectedCategory == category) return;
    _selectedCategory = category;
    notifyListeners();
  }

  void setSearchQuery(String query) {
    if (_searchQuery == query) return;
    _searchQuery = query;
    notifyListeners();
  }

  Future<void> setQualityMode(String mode) async {
    final normalized = (mode == 'eco' || mode == 'hd') ? mode : 'auto';
    if (_qualityMode == normalized) return;
    _qualityMode = normalized;
    notifyListeners();
    unawaited(_repository.saveQualityMode(normalized));
    final ch = _currentChannel;
    if (ch != null) {
      await selectChannel(ch, forceRefresh: true);
    }
  }

  Future<void> toggleFavorite(TvChannel channel) async {
    final next = Set<String>.from(_favorites);
    next.remove(channel.id);
    if (_favorites.contains(channel.key) || _favorites.contains(channel.id)) {
      next.remove(channel.key);
    } else {
      next.add(channel.key);
    }
    _favorites = next;
    notifyListeners();
    await _repository.saveFavorites(_favorites);
  }

  bool isFavorite(TvChannel channel) =>
      _favorites.contains(channel.key) || _favorites.contains(channel.id);

  Future<void> selectChannel(
    TvChannel channel, {
    bool forceRefresh = false,
    bool nextSource = false,
    bool isAutoRecovery = false,
  }) async {
    final token = ++_selectionToken;
    _currentChannel = channel;
    _isResolvingStream = true;
    _playerError = null;
    if (!isAutoRecovery) {
      _errorRecoveryStep = 0;
      _recoveryTimer?.cancel();
      _recoveryTimer = null;
    }
    notifyListeners();

    unawaited(_repository.saveLastChannelId(channel.key));
    await _disposeCurrentController();

    VideoPlayerController? pendingCtrl;
    try {
      final info = await _repository.resolveStream(
        channel.id,
        provider: channel.provider,
        refresh: forceRefresh,
        nextSource: nextSource,
        quality: _qualityMode,
      );
      if (token != _selectionToken || _disposed) return;

      _currentStream = info;
      final ctrl = _controllerFactory(Uri.parse(info.proxyUrl));
      pendingCtrl = ctrl;
      _attachControllerListener(ctrl, channel, token);

      await ctrl.initialize();
      if (token != _selectionToken || _disposed) {
        await ctrl.dispose();
        pendingCtrl = null;
        return;
      }

      await ctrl.setVolume(_isMuted ? 0.0 : 1.0);
      await ctrl.play();
      if (token != _selectionToken || _disposed) {
        await ctrl.dispose();
        pendingCtrl = null;
        return;
      }

      _controller = ctrl;
      pendingCtrl = null;
      _isResolvingStream = false;
      unawaited(_setWakelockSafe(true));
      notifyListeners();
    } catch (e) {
      if (pendingCtrl != null) {
        final listener = _controllerListener;
        if (listener != null) {
          pendingCtrl.removeListener(listener);
        }
        _controllerListener = null;
        unawaited(pendingCtrl.dispose());
      }
      if (token != _selectionToken || _disposed) return;
      _isResolvingStream = false;

      // Échec pendant une récupération automatique : si on a seulement
      // renouvelé le même serveur, on tente une autre source avant d'afficher
      // l'erreur. Un premier démarrage manuel reste arrêté (pas de boucle).
      if (isAutoRecovery && _errorRecoveryStep < 2) {
        _errorRecoveryStep++;
        _recoveryTimer?.cancel();
        _recoveryTimer = Timer(const Duration(milliseconds: 800), () {
          _recoveryTimer = null;
          if (token != _selectionToken || _disposed) return;
          unawaited(
            selectChannel(
              channel,
              forceRefresh: true,
              nextSource: true,
              isAutoRecovery: true,
            ),
          );
        });
        notifyListeners();
        return;
      }

      _playerError = _formatError(e);
      unawaited(_setWakelockSafe(false));
      notifyListeners();
    }
  }

  Future<void> refreshCurrentChannel() async {
    final ch = _currentChannel;
    if (ch == null) return;
    await selectChannel(ch, forceRefresh: true, nextSource: true);
  }

  Future<void> zapRelative(int delta) async {
    final list = filteredChannels.isNotEmpty ? filteredChannels : _allChannels;
    if (list.isEmpty) return;

    final current = _currentChannel;
    if (current == null) {
      await selectChannel(list.first);
      return;
    }

    final idx = list.indexWhere((c) => c.key == current.key);
    final nextIdx = idx == -1 ? 0 : (idx + delta) % list.length;
    final wrappedIdx = nextIdx < 0 ? nextIdx + list.length : nextIdx;
    await selectChannel(list[wrappedIdx]);
  }

  Future<bool> zapToChannelNumber(int number) async {
    if (number < 1 || _allChannels.isEmpty) return false;
    TvChannel? match;
    for (final ch in _allChannels) {
      if (ch.channelNumber == number) {
        match = ch;
        break;
      }
    }
    match ??= number <= _allChannels.length ? _allChannels[number - 1] : null;
    if (match == null) return false;
    await selectChannel(match);
    return true;
  }

  Future<void> togglePlayPause() async {
    final ctrl = _controller;
    if (ctrl == null || !ctrl.value.isInitialized) return;
    if (ctrl.value.isPlaying) {
      await ctrl.pause();
      unawaited(_setWakelockSafe(false));
    } else {
      await ctrl.play();
      unawaited(_setWakelockSafe(true));
    }
    notifyListeners();
  }

  Future<void> toggleMute() async {
    _isMuted = !_isMuted;
    final ctrl = _controller;
    if (ctrl != null && ctrl.value.isInitialized) {
      await ctrl.setVolume(_isMuted ? 0.0 : 1.0);
    }
    notifyListeners();
  }

  void setFullscreen(bool value) {
    if (_isFullscreen == value) return;
    _isFullscreen = value;
    notifyListeners();
  }

  void _attachControllerListener(
    VideoPlayerController ctrl,
    TvChannel channel,
    int token,
  ) {
    void listener() {
      if (token != _selectionToken || _disposed) return;
      final val = ctrl.value;
      // Lecture stable : on réarme la récupération pour qu'une erreur future
      // reparte d'abord sur le même serveur au lieu de basculer directement.
      if (!val.hasError &&
          val.isPlaying &&
          val.position >= const Duration(seconds: 8)) {
        _errorRecoveryStep = 0;
      }
      if (!val.hasError || _isResolvingStream) return;

      // Ne jamais changer de serveur sur la première erreur : on renouvelle
      // d'abord le même flux (token/session), puis seulement si l'erreur
      // persiste on bascule vers une autre source.
      if (_errorRecoveryStep >= 2) {
        _playerError = ErrorFormatter.formatPlaybackError(
          val.errorDescription,
          channelName: channel.name,
        );
        notifyListeners();
        return;
      }
      if (_recoveryTimer != null) return;

      final step = _errorRecoveryStep++;
      _recoveryTimer = Timer(const Duration(milliseconds: 800), () {
        _recoveryTimer = null;
        if (token != _selectionToken || _disposed) return;
        unawaited(
          selectChannel(
            channel,
            forceRefresh: true,
            nextSource: step >= 1,
            isAutoRecovery: true,
          ),
        );
      });
    }

    _controllerListener = listener;
    ctrl.addListener(listener);
  }

  Future<void> _disposeCurrentController() async {
    final old = _controller;
    final oldListener = _controllerListener;
    _controller = null;
    _controllerListener = null;
    if (old != null) {
      if (oldListener != null) {
        old.removeListener(oldListener);
      }
      await old.dispose();
    }
  }

  String _formatError(Object e) {
    return ErrorFormatter.formatPlaybackError(
      e,
      channelName: _currentChannel?.name,
    );
  }

  Future<void> _setWakelockSafe(bool enabled) async {
    try {
      await _wakelockHandler(enabled);
    } catch (_) {
      // Ignore si non supporté dans l'environnement de test.
    }
  }

  static Future<void> _defaultWakelock(bool enabled) {
    return enabled ? WakelockPlus.enable() : WakelockPlus.disable();
  }

  Future<void> disposeAsync() async {
    if (_disposed) return;
    _disposed = true;
    _selectionToken++;
    _recoveryTimer?.cancel();
    _recoveryTimer = null;
    await _setWakelockSafe(false);
    await _disposeCurrentController();
    super.dispose();
  }

  @override
  void dispose() {
    if (_disposed) return;
    _disposed = true;
    _selectionToken++;
    _recoveryTimer?.cancel();
    _recoveryTimer = null;
    unawaited(_setWakelockSafe(false));
    unawaited(_disposeCurrentController());
    super.dispose();
  }
}
