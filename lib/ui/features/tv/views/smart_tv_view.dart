import 'dart:async';

import 'package:flutter/material.dart';
import 'package:flutter/services.dart';
import 'package:video_player/video_player.dart';

import 'package:witv_tv/data/models/tv_channel.dart';
import 'package:witv_tv/data/services/app_update_service.dart';
import 'package:witv_tv/ui/core/app_theme.dart';
import 'package:witv_tv/ui/features/tv/view_models/tv_view_model.dart';

/// Interface Smart TV multiplateforme (Android TV, Google TV, Fire TV)
/// conçue pour la navigation à la télécommande avec chaînes numérotées sans catégories.
class SmartTvView extends StatefulWidget {
  const SmartTvView({
    super.key,
    required this.viewModel,
    this.updateService,
  });

  final TvViewModel viewModel;
  final AppUpdateService? updateService;

  @override
  State<SmartTvView> createState() => _SmartTvViewState();
}

class _SmartTvViewState extends State<SmartTvView> {
  final FocusNode _rootFocus = FocusNode(debugLabel: 'SmartTvRoot');
  final ScrollController _listController = ScrollController();

  bool _showGuide = false;
  bool _showOsd = true;
  Timer? _osdTimer;
  Timer? _digitTimer;
  String _typedDigits = '';
  String? _statusNotice;
  Timer? _noticeTimer;

  @override
  void initState() {
    super.initState();
    _scheduleOsdHide();
  }

  @override
  void dispose() {
    _osdTimer?.cancel();
    _digitTimer?.cancel();
    _noticeTimer?.cancel();
    _listController.dispose();
    _rootFocus.dispose();
    super.dispose();
  }

  void _scheduleOsdHide() {
    _osdTimer?.cancel();
    _osdTimer = Timer(const Duration(seconds: 5), () {
      if (mounted &&
          !_showGuide &&
          widget.viewModel.playerError == null &&
          widget.viewModel.controller?.value.isPlaying == true) {
        setState(() => _showOsd = false);
      }
    });
  }

  void _revealOsd() {
    setState(() => _showOsd = true);
    _scheduleOsdHide();
  }

  void _showBriefNotice(String message) {
    _noticeTimer?.cancel();
    setState(() => _statusNotice = message);
    _noticeTimer = Timer(const Duration(seconds: 3), () {
      if (mounted) {
        setState(() => _statusNotice = null);
      }
    });
  }

  void _toggleGuide([bool? forceOpen]) {
    final next = forceOpen ?? !_showGuide;
    setState(() {
      _showGuide = next;
      _showOsd = true;
    });
    if (next) {
      _osdTimer?.cancel();
      _scrollToActiveChannel();
    } else {
      _scheduleOsdHide();
      _rootFocus.requestFocus();
    }
  }

  void _scrollToActiveChannel() {
    final vm = widget.viewModel;
    final current = vm.currentChannel;
    if (current == null) return;
    final channels = vm.allChannels;
    final idx = channels.indexWhere((c) => c.key == current.key);
    if (idx < 0) return;
    WidgetsBinding.instance.addPostFrameCallback((_) {
      if (!_listController.hasClients) return;
      const itemExtent = 66.0;
      final target = (idx * itemExtent - 160).clamp(
        0.0,
        _listController.position.maxScrollExtent,
      );
      _listController.jumpTo(target);
    });
  }

  String? _digitForKey(LogicalKeyboardKey key) {
    if (key == LogicalKeyboardKey.digit0 || key == LogicalKeyboardKey.numpad0) return '0';
    if (key == LogicalKeyboardKey.digit1 || key == LogicalKeyboardKey.numpad1) return '1';
    if (key == LogicalKeyboardKey.digit2 || key == LogicalKeyboardKey.numpad2) return '2';
    if (key == LogicalKeyboardKey.digit3 || key == LogicalKeyboardKey.numpad3) return '3';
    if (key == LogicalKeyboardKey.digit4 || key == LogicalKeyboardKey.numpad4) return '4';
    if (key == LogicalKeyboardKey.digit5 || key == LogicalKeyboardKey.numpad5) return '5';
    if (key == LogicalKeyboardKey.digit6 || key == LogicalKeyboardKey.numpad6) return '6';
    if (key == LogicalKeyboardKey.digit7 || key == LogicalKeyboardKey.numpad7) return '7';
    if (key == LogicalKeyboardKey.digit8 || key == LogicalKeyboardKey.numpad8) return '8';
    if (key == LogicalKeyboardKey.digit9 || key == LogicalKeyboardKey.numpad9) return '9';
    return null;
  }

  void _onDigitPressed(String digit) {
    if (_typedDigits.length >= 4) {
      _typedDigits = digit;
    } else {
      _typedDigits += digit;
    }
    setState(() {});
    _digitTimer?.cancel();
    _digitTimer = Timer(const Duration(milliseconds: 1200), _commitTypedNumber);
  }

  Future<void> _commitTypedNumber() async {
    _digitTimer?.cancel();
    final raw = _typedDigits;
    if (raw.isEmpty) return;
    setState(() => _typedDigits = '');
    final numVal = int.tryParse(raw);
    if (numVal == null) return;
    final ok = await widget.viewModel.zapToChannelNumber(numVal);
    if (!mounted) return;
    if (ok) {
      _revealOsd();
    } else {
      _showBriefNotice('Chaîne $numVal introuvable');
    }
  }

  void _cycleQuality() {
    final vm = widget.viewModel;
    final next = switch (vm.qualityMode) {
      'auto' => 'eco',
      'eco' => 'hd',
      _ => 'auto',
    };
    unawaited(vm.setQualityMode(next));
    final label = switch (next) {
      'eco' => 'Éco (données réduites)',
      'hd' => 'HD (qualité max)',
      _ => 'Auto (adaptatif)',
    };
    _showBriefNotice('Qualité : $label');
    _revealOsd();
  }

  KeyEventResult _handleKeyEvent(FocusNode node, KeyEvent event) {
    if (event is! KeyDownEvent) return KeyEventResult.ignored;
    final key = event.logicalKey;
    final vm = widget.viewModel;

    final digit = _digitForKey(key);
    if (digit != null) {
      _onDigitPressed(digit);
      return KeyEventResult.handled;
    }

    if (_typedDigits.isNotEmpty &&
        (key == LogicalKeyboardKey.enter ||
            key == LogicalKeyboardKey.select ||
            key == LogicalKeyboardKey.numpadEnter)) {
      unawaited(_commitTypedNumber());
      return KeyEventResult.handled;
    }

    if (key == LogicalKeyboardKey.channelUp ||
        key == LogicalKeyboardKey.mediaTrackNext) {
      unawaited(vm.zapRelative(1));
      _revealOsd();
      return KeyEventResult.handled;
    }

    if (key == LogicalKeyboardKey.channelDown ||
        key == LogicalKeyboardKey.mediaTrackPrevious) {
      unawaited(vm.zapRelative(-1));
      _revealOsd();
      return KeyEventResult.handled;
    }

    if (key == LogicalKeyboardKey.mediaPlayPause ||
        key == LogicalKeyboardKey.space) {
      unawaited(vm.togglePlayPause());
      _revealOsd();
      return KeyEventResult.handled;
    }

    if (key == LogicalKeyboardKey.audioVolumeMute) {
      unawaited(vm.toggleMute());
      _revealOsd();
      return KeyEventResult.handled;
    }

    if (key == LogicalKeyboardKey.contextMenu ||
        key == LogicalKeyboardKey.info) {
      _toggleGuide();
      return KeyEventResult.handled;
    }

    if (_showGuide) {
      if (key == LogicalKeyboardKey.escape ||
          key == LogicalKeyboardKey.goBack ||
          key == LogicalKeyboardKey.arrowRight) {
        _toggleGuide(false);
        return KeyEventResult.handled;
      }
      return KeyEventResult.ignored;
    }

    if (key == LogicalKeyboardKey.arrowUp) {
      unawaited(vm.zapRelative(1));
      _revealOsd();
      return KeyEventResult.handled;
    }
    if (key == LogicalKeyboardKey.arrowDown) {
      unawaited(vm.zapRelative(-1));
      _revealOsd();
      return KeyEventResult.handled;
    }
    if (key == LogicalKeyboardKey.arrowLeft ||
        key == LogicalKeyboardKey.select ||
        key == LogicalKeyboardKey.enter ||
        key == LogicalKeyboardKey.numpadEnter) {
      _toggleGuide(true);
      return KeyEventResult.handled;
    }
    if (key == LogicalKeyboardKey.arrowRight) {
      _cycleQuality();
      return KeyEventResult.handled;
    }
    return KeyEventResult.ignored;
  }

  String _osDisplayLabel(String rawOs) {
    return switch (rawOs) {
      'fire_tv' => 'Fire TV',
      'google_tv' => 'Google TV',
      'android_tv' => 'Android TV',
      _ => 'Smart TV',
    };
  }

  @override
  Widget build(BuildContext context) {
    final vm = widget.viewModel;
    final ctrl = vm.controller;
    final isReady = ctrl != null && ctrl.value.isInitialized;
    final channels = vm.allChannels;
    final current = vm.currentChannel;

    return PopScope(
      canPop: !_showGuide,
      onPopInvokedWithResult: (didPop, _) {
        if (!didPop && _showGuide) {
          _toggleGuide(false);
        }
      },
      child: Focus(
        focusNode: _rootFocus,
        autofocus: true,
        onKeyEvent: _handleKeyEvent,
        child: GestureDetector(
          behavior: HitTestBehavior.opaque,
          onTap: () {
            if (_showGuide) {
              _toggleGuide(false);
            } else {
              _revealOsd();
            }
          },
          child: Container(
            color: Colors.black,
            child: Stack(
              fit: StackFit.expand,
              children: [
                if (isReady)
                  Center(
                    child: AspectRatio(
                      aspectRatio: ctrl.value.aspectRatio > 0
                          ? ctrl.value.aspectRatio
                          : 16 / 9,
                      child: VideoPlayer(ctrl),
                    ),
                  )
                else
                  _TvBackdrop(channel: current),

                if (vm.isResolvingStream ||
                    (isReady && ctrl.value.isBuffering))
                  const Center(
                    child: Column(
                      mainAxisSize: MainAxisSize.min,
                      children: [
                        CircularProgressIndicator(color: AppTheme.accent),
                        SizedBox(height: 14),
                        Text(
                          'Chargement de la chaîne...',
                          style: TextStyle(
                            color: Colors.white,
                            fontSize: 18,
                            fontWeight: FontWeight.w600,
                          ),
                        ),
                      ],
                    ),
                  ),

                if (vm.playerError != null)
                  _TvErrorOverlay(
                    message: vm.playerError!,
                    onRetry: vm.refreshCurrentChannel,
                    onNext: () => vm.zapRelative(1),
                    onOpenGuide: () => _toggleGuide(true),
                  ),

                if (_showOsd && current != null)
                  _TvTopBottomOsd(
                    channel: current,
                    totalCount: channels.length,
                    qualityLabel: vm.qualityLabel,
                    tvOsLabel: _osDisplayLabel(vm.tvOs),
                    sourceLabel: vm.currentStream?.sourceLabel,
                    onOpenGuide: () => _toggleGuide(true),
                    onCycleQuality: _cycleQuality,
                    onSwitchSource: vm.refreshCurrentChannel,
                    onExitTvMode: () => vm.setTvMode(false),
                  ),

                if (_typedDigits.isNotEmpty)
                  Positioned(
                    top: 28,
                    right: 32,
                    child: Container(
                      padding: const EdgeInsets.symmetric(
                        horizontal: 22,
                        vertical: 12,
                      ),
                      decoration: BoxDecoration(
                        color: const Color(0xEE101622),
                        borderRadius: BorderRadius.circular(14),
                        border: Border.all(color: AppTheme.accent, width: 2),
                      ),
                      child: Text(
                        'Ch. $_typedDigits',
                        style: const TextStyle(
                          color: Colors.white,
                          fontSize: 30,
                          fontWeight: FontWeight.w800,
                          letterSpacing: 1.5,
                        ),
                      ),
                    ),
                  ),

                if (_statusNotice != null)
                  Positioned(
                    top: 28,
                    right: 32,
                    child: Container(
                      padding: const EdgeInsets.symmetric(
                        horizontal: 18,
                        vertical: 10,
                      ),
                      decoration: BoxDecoration(
                        color: const Color(0xDD131823),
                        borderRadius: BorderRadius.circular(12),
                        border: Border.all(color: Colors.white24),
                      ),
                      child: Text(
                        _statusNotice!,
                        style: const TextStyle(
                          color: Colors.white,
                          fontSize: 15,
                          fontWeight: FontWeight.w600,
                        ),
                      ),
                    ),
                  ),

                if (_showGuide)
                  Positioned(
                    top: 0,
                    bottom: 0,
                    left: 0,
                    width: 390,
                    child: _TvNumberedChannelDrawer(
                      channels: channels,
                      currentChannel: current,
                      controller: _listController,
                      onSelect: (ch) {
                        unawaited(vm.selectChannel(ch));
                        _toggleGuide(false);
                      },
                      onClose: () => _toggleGuide(false),
                    ),
                  ),

                if (widget.updateService != null)
                  Positioned(
                    left: 24,
                    right: 24,
                    top: 16,
                    child: ListenableBuilder(
                      listenable: widget.updateService!,
                      builder: (context, _) {
                        if (!widget.updateService!.needsInstallPermission) {
                          return const SizedBox.shrink();
                        }
                        return Material(
                          color: const Color(0xEE131D33),
                          borderRadius: BorderRadius.circular(12),
                          child: Padding(
                            padding: const EdgeInsets.symmetric(
                              horizontal: 16,
                              vertical: 10,
                            ),
                            child: Row(
                              children: [
                                const Icon(
                                  Icons.system_update_rounded,
                                  color: AppTheme.accent,
                                ),
                                const SizedBox(width: 12),
                                Expanded(
                                  child: Text(
                                    'Mise à jour ${widget.updateService!.pendingVersionLabel ?? ''} prête : autorisez l’installation.',
                                    style: const TextStyle(
                                      color: Colors.white,
                                      fontSize: 14,
                                    ),
                                  ),
                                ),
                                FilledButton(
                                  onPressed: widget.updateService!
                                      .requestInstallPermissionAndRetry,
                                  child: const Text('Autoriser'),
                                ),
                              ],
                            ),
                          ),
                        );
                      },
                    ),
                  ),
              ],
            ),
          ),
        ),
      ),
    );
  }
}

class _TvBackdrop extends StatelessWidget {
  const _TvBackdrop({this.channel});

  final TvChannel? channel;

  @override
  Widget build(BuildContext context) {
    return Container(
      decoration: const BoxDecoration(
        gradient: LinearGradient(
          begin: Alignment.topLeft,
          end: Alignment.bottomRight,
          colors: [Color(0xFF0E1422), Color(0xFF05070B)],
        ),
      ),
      child: Center(
        child: Column(
          mainAxisSize: MainAxisSize.min,
          children: [
            const Icon(Icons.tv_rounded, size: 72, color: Colors.white24),
            if (channel != null) ...[
              const SizedBox(height: 12),
              Text(
                '${channel!.badgeLabel} · ${channel!.name}',
                style: const TextStyle(
                  color: Colors.white70,
                  fontSize: 22,
                  fontWeight: FontWeight.w700,
                ),
              ),
            ],
          ],
        ),
      ),
    );
  }
}

class _TvErrorOverlay extends StatelessWidget {
  const _TvErrorOverlay({
    required this.message,
    required this.onRetry,
    required this.onNext,
    required this.onOpenGuide,
  });

  final String message;
  final VoidCallback onRetry;
  final VoidCallback onNext;
  final VoidCallback onOpenGuide;

  @override
  Widget build(BuildContext context) {
    return Container(
      color: Colors.black.withValues(alpha: 0.82),
      padding: const EdgeInsets.all(24),
      child: Center(
        child: ConstrainedBox(
          constraints: const BoxConstraints(maxWidth: 480),
          child: Column(
            mainAxisSize: MainAxisSize.min,
            children: [
              const Icon(
                Icons.signal_wifi_bad_rounded,
                color: AppTheme.liveRed,
                size: 52,
              ),
              const SizedBox(height: 12),
              Text(
                message,
                textAlign: TextAlign.center,
                style: const TextStyle(
                  color: Colors.white,
                  fontSize: 17,
                  fontWeight: FontWeight.w500,
                ),
              ),
              const SizedBox(height: 18),
              Wrap(
                spacing: 12,
                runSpacing: 10,
                alignment: WrapAlignment.center,
                children: [
                  FilledButton.icon(
                    autofocus: true,
                    onPressed: onRetry,
                    icon: const Icon(Icons.refresh_rounded),
                    label: const Text('Réessayer'),
                  ),
                  OutlinedButton.icon(
                    onPressed: onNext,
                    icon: const Icon(Icons.skip_next_rounded),
                    label: const Text('Chaîne suivante'),
                  ),
                  OutlinedButton.icon(
                    onPressed: onOpenGuide,
                    icon: const Icon(Icons.format_list_numbered_rounded),
                    label: const Text('Liste des chaînes'),
                  ),
                ],
              ),
            ],
          ),
        ),
      ),
    );
  }
}

class _TvTopBottomOsd extends StatelessWidget {
  const _TvTopBottomOsd({
    required this.channel,
    required this.totalCount,
    required this.qualityLabel,
    required this.tvOsLabel,
    required this.onOpenGuide,
    required this.onCycleQuality,
    required this.onSwitchSource,
    required this.onExitTvMode,
    this.sourceLabel,
  });

  final TvChannel channel;
  final int totalCount;
  final String qualityLabel;
  final String tvOsLabel;
  final String? sourceLabel;
  final VoidCallback onOpenGuide;
  final VoidCallback onCycleQuality;
  final VoidCallback onSwitchSource;
  final VoidCallback onExitTvMode;

  @override
  Widget build(BuildContext context) {
    return Column(
      mainAxisAlignment: MainAxisAlignment.spaceBetween,
      children: [
        Container(
          padding: const EdgeInsets.fromLTRB(24, 18, 24, 24),
          decoration: const BoxDecoration(
            gradient: LinearGradient(
              begin: Alignment.topCenter,
              end: Alignment.bottomCenter,
              colors: [Color(0xCC000000), Color(0x00000000)],
            ),
          ),
          child: Row(
            children: [
              const Icon(Icons.live_tv_rounded, color: AppTheme.accent, size: 24),
              const SizedBox(width: 8),
              const Text(
                'Wan',
                style: TextStyle(
                  color: Colors.white,
                  fontSize: 20,
                  fontWeight: FontWeight.w800,
                ),
              ),
              const SizedBox(width: 8),
              Expanded(
                child: Align(
                  alignment: Alignment.centerLeft,
                  child: Container(
                    padding: const EdgeInsets.symmetric(horizontal: 10, vertical: 3),
                    decoration: BoxDecoration(
                      color: Colors.white12,
                      borderRadius: BorderRadius.circular(20),
                    ),
                    child: Text(
                      '$tvOsLabel · $totalCount chaînes',
                      maxLines: 1,
                      overflow: TextOverflow.ellipsis,
                      style: const TextStyle(color: Colors.white70, fontSize: 12),
                    ),
                  ),
                ),
              ),
              const SizedBox(width: 8),
              TextButton.icon(
                onPressed: onCycleQuality,
                style: TextButton.styleFrom(
                  padding: const EdgeInsets.symmetric(horizontal: 8),
                  minimumSize: Size.zero,
                  tapTargetSize: MaterialTapTargetSize.shrinkWrap,
                ),
                icon: const Icon(Icons.tune_rounded, size: 17),
                label: Text(qualityLabel),
              ),
              TextButton.icon(
                onPressed: onOpenGuide,
                style: TextButton.styleFrom(
                  padding: const EdgeInsets.symmetric(horizontal: 8),
                  minimumSize: Size.zero,
                  tapTargetSize: MaterialTapTargetSize.shrinkWrap,
                ),
                icon: const Icon(Icons.format_list_numbered_rounded, size: 17),
                label: const Text('Chaînes'),
              ),
              TextButton(
                onPressed: onExitTvMode,
                style: TextButton.styleFrom(
                  padding: const EdgeInsets.symmetric(horizontal: 8),
                  minimumSize: Size.zero,
                  tapTargetSize: MaterialTapTargetSize.shrinkWrap,
                ),
                child: const Text('Tactile'),
              ),
            ],
          ),
        ),
        Container(
          padding: const EdgeInsets.fromLTRB(28, 28, 28, 22),
          decoration: const BoxDecoration(
            gradient: LinearGradient(
              begin: Alignment.bottomCenter,
              end: Alignment.topCenter,
              colors: [Color(0xDD000000), Color(0x00000000)],
            ),
          ),
          child: Row(
            children: [
              Container(
                padding: const EdgeInsets.symmetric(
                  horizontal: 16,
                  vertical: 10,
                ),
                decoration: BoxDecoration(
                  color: AppTheme.accent,
                  borderRadius: BorderRadius.circular(12),
                ),
                child: Text(
                  channel.badgeLabel,
                  style: const TextStyle(
                    color: Colors.white,
                    fontSize: 24,
                    fontWeight: FontWeight.w800,
                  ),
                ),
              ),
              const SizedBox(width: 16),
              Expanded(
                child: Column(
                  crossAxisAlignment: CrossAxisAlignment.start,
                  mainAxisSize: MainAxisSize.min,
                  children: [
                    Text(
                      channel.name,
                      maxLines: 1,
                      overflow: TextOverflow.ellipsis,
                      style: const TextStyle(
                        color: Colors.white,
                        fontSize: 22,
                        fontWeight: FontWeight.w700,
                      ),
                    ),
                    const SizedBox(height: 3),
                    Text(
                      '${sourceLabel ?? 'Flux direct'} · OK/Gauche: Chaînes · Haut/Bas: Zapper · 0-9: Numéro · Droite: Qualité',
                      maxLines: 1,
                      overflow: TextOverflow.ellipsis,
                      style: const TextStyle(
                        color: Colors.white70,
                        fontSize: 13,
                      ),
                    ),
                  ],
                ),
              ),
              IconButton(
                tooltip: 'Changer de source',
                icon: const Icon(Icons.refresh_rounded, color: Colors.white),
                onPressed: onSwitchSource,
              ),
            ],
          ),
        ),
      ],
    );
  }
}

class _TvNumberedChannelDrawer extends StatelessWidget {
  const _TvNumberedChannelDrawer({
    required this.channels,
    required this.currentChannel,
    required this.controller,
    required this.onSelect,
    required this.onClose,
  });

  final List<TvChannel> channels;
  final TvChannel? currentChannel;
  final ScrollController controller;
  final ValueChanged<TvChannel> onSelect;
  final VoidCallback onClose;

  @override
  Widget build(BuildContext context) {
    return Container(
      decoration: const BoxDecoration(
        color: Color(0xEB0B0F18),
        border: Border(right: BorderSide(color: Color(0xFF253047))),
      ),
      child: Column(
        children: [
          Padding(
            padding: const EdgeInsets.fromLTRB(18, 18, 12, 12),
            child: Row(
              children: [
                const Icon(
                  Icons.format_list_numbered_rounded,
                  color: AppTheme.accent,
                  size: 22,
                ),
                const SizedBox(width: 10),
                Expanded(
                  child: Text(
                    'Chaînes (${channels.length})',
                    style: const TextStyle(
                      color: Colors.white,
                      fontSize: 18,
                      fontWeight: FontWeight.w700,
                    ),
                  ),
                ),
                IconButton(
                  tooltip: 'Fermer',
                  icon: const Icon(Icons.close_rounded, color: Colors.white70),
                  onPressed: onClose,
                ),
              ],
            ),
          ),
          const Divider(height: 1, color: Color(0xFF1F283A)),
          Expanded(
            child: FocusTraversalGroup(
              child: ListView.builder(
                key: const Key('smart_tv_channel_list'),
                controller: controller,
                itemExtent: 66,
                padding: const EdgeInsets.symmetric(vertical: 8, horizontal: 10),
                itemCount: channels.length,
                itemBuilder: (context, index) {
                  final ch = channels[index];
                  final isSelected = currentChannel?.key == ch.key;
                  return _TvChannelRow(
                    channel: ch,
                    number: ch.channelNumber ?? (index + 1),
                    isSelected: isSelected,
                    autofocus: isSelected || (currentChannel == null && index == 0),
                    onPressed: () => onSelect(ch),
                  );
                },
              ),
            ),
          ),
        ],
      ),
    );
  }
}

class _TvChannelRow extends StatefulWidget {
  const _TvChannelRow({
    required this.channel,
    required this.number,
    required this.isSelected,
    required this.autofocus,
    required this.onPressed,
  });

  final TvChannel channel;
  final int number;
  final bool isSelected;
  final bool autofocus;
  final VoidCallback onPressed;

  @override
  State<_TvChannelRow> createState() => _TvChannelRowState();
}

class _TvChannelRowState extends State<_TvChannelRow> {
  bool _focused = false;

  @override
  Widget build(BuildContext context) {
    final highlighted = _focused || widget.isSelected;
    final country = (widget.channel.country ?? '').toUpperCase();
    final sourceHint = widget.channel.provider == 'tvgarden'
        ? (country.isNotEmpty ? 'Garden · $country' : 'Garden')
        : (country.isNotEmpty ? country : 'Direct');

    return Padding(
      padding: const EdgeInsets.symmetric(vertical: 3),
      child: Focus(
        autofocus: widget.autofocus,
        onFocusChange: (hasFocus) => setState(() => _focused = hasFocus),
        onKeyEvent: (node, event) {
          if (event is KeyDownEvent &&
              (event.logicalKey == LogicalKeyboardKey.select ||
                  event.logicalKey == LogicalKeyboardKey.enter ||
                  event.logicalKey == LogicalKeyboardKey.numpadEnter)) {
            widget.onPressed();
            return KeyEventResult.handled;
          }
          return KeyEventResult.ignored;
        },
        child: Material(
          color: _focused
              ? AppTheme.accent.withValues(alpha: 0.28)
              : (widget.isSelected
                  ? AppTheme.surfaceElevated
                  : Colors.transparent),
          borderRadius: BorderRadius.circular(12),
          child: InkWell(
            borderRadius: BorderRadius.circular(12),
            onTap: widget.onPressed,
            child: Container(
              padding: const EdgeInsets.symmetric(horizontal: 10),
              decoration: BoxDecoration(
                borderRadius: BorderRadius.circular(12),
                border: Border.all(
                  color: _focused
                      ? Colors.white
                      : (widget.isSelected
                          ? AppTheme.accent
                          : Colors.transparent),
                  width: _focused ? 2.2 : 1.2,
                ),
              ),
              child: Row(
                children: [
                  ConstrainedBox(
                    constraints: const BoxConstraints(minWidth: 52),
                    child: Container(
                      padding: const EdgeInsets.symmetric(
                        horizontal: 8,
                        vertical: 5,
                      ),
                      alignment: Alignment.center,
                      decoration: BoxDecoration(
                        color: highlighted
                            ? AppTheme.accent
                            : const Color(0xFF1A2233),
                        borderRadius: BorderRadius.circular(8),
                      ),
                      child: Text(
                        '${widget.number}',
                        style: const TextStyle(
                          color: Colors.white,
                          fontWeight: FontWeight.w800,
                          fontSize: 14,
                        ),
                      ),
                    ),
                  ),
                  const SizedBox(width: 12),
                  Expanded(
                    child: Column(
                      mainAxisAlignment: MainAxisAlignment.center,
                      crossAxisAlignment: CrossAxisAlignment.start,
                      children: [
                        Text(
                          widget.channel.name,
                          maxLines: 1,
                          overflow: TextOverflow.ellipsis,
                          style: TextStyle(
                            color: Colors.white,
                            fontWeight: highlighted
                                ? FontWeight.w700
                                : FontWeight.w500,
                            fontSize: 15,
                          ),
                        ),
                        Text(
                          sourceHint,
                          maxLines: 1,
                          overflow: TextOverflow.ellipsis,
                          style: const TextStyle(
                            color: AppTheme.textSecondary,
                            fontSize: 11,
                          ),
                        ),
                      ],
                    ),
                  ),
                  if (widget.isSelected)
                    const Icon(
                      Icons.play_arrow_rounded,
                      color: AppTheme.accent,
                      size: 22,
                    ),
                ],
              ),
            ),
          ),
        ),
      ),
    );
  }
}
