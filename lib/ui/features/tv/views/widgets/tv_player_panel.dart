import 'dart:async';

import 'package:flutter/material.dart';
import 'package:video_player/video_player.dart';

import 'package:witv_tv/ui/core/app_theme.dart';
import 'package:witv_tv/ui/features/tv/view_models/tv_view_model.dart';

/// Lecteur TV avec incrustation OSD (zapping, plein écran, rafraîchissement token).
class TvPlayerPanel extends StatefulWidget {
  const TvPlayerPanel({
    super.key,
    required this.viewModel,
    required this.onToggleFullscreen,
    this.onOpenDrawerGuide,
  });

  final TvViewModel viewModel;
  final VoidCallback onToggleFullscreen;
  final VoidCallback? onOpenDrawerGuide;

  @override
  State<TvPlayerPanel> createState() => _TvPlayerPanelState();
}

class _TvPlayerPanelState extends State<TvPlayerPanel> {
  bool _showOverlay = true;
  Timer? _hideTimer;

  @override
  void initState() {
    super.initState();
    _scheduleHide();
  }

  @override
  void dispose() {
    _hideTimer?.cancel();
    super.dispose();
  }

  void _scheduleHide() {
    _hideTimer?.cancel();
    _hideTimer = Timer(const Duration(seconds: 4), () {
      if (mounted &&
          widget.viewModel.controller?.value.isPlaying == true &&
          widget.viewModel.playerError == null) {
        setState(() => _showOverlay = false);
      }
    });
  }

  void _toggleOverlay() {
    setState(() => _showOverlay = !_showOverlay);
    if (_showOverlay) {
      _scheduleHide();
    }
  }

  @override
  Widget build(BuildContext context) {
    final vm = widget.viewModel;
    final channel = vm.currentChannel;
    final ctrl = vm.controller;
    final isReady = ctrl != null && ctrl.value.isInitialized;
    final alwaysShowOsd =
        _showOverlay || vm.isResolvingStream || vm.playerError != null || !isReady;

    return GestureDetector(
      behavior: HitTestBehavior.opaque,
      onTap: _toggleOverlay,
      onDoubleTap: widget.onToggleFullscreen,
      onHorizontalDragEnd: (details) {
        final vx = details.primaryVelocity ?? 0;
        if (vx < -280) {
          vm.zapRelative(1);
        } else if (vx > 280) {
          vm.zapRelative(-1);
        }
      },
      child: Container(
        color: Colors.black,
        child: AspectRatio(
          aspectRatio: vm.isFullscreen ? _screenAspect(context) : 16 / 9,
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
                _EmptyBackdrop(channelName: channel?.name),

              if (vm.isResolvingStream ||
                  (isReady && ctrl.value.isBuffering))
                const Center(
                  child: Column(
                    mainAxisSize: MainAxisSize.min,
                    children: [
                      CircularProgressIndicator(color: AppTheme.accent),
                      SizedBox(height: 12),
                      Text(
                        'Chargement du flux...',
                        style: TextStyle(
                          color: Colors.white,
                          fontWeight: FontWeight.w500,
                        ),
                      ),
                    ],
                  ),
                ),

              if (vm.playerError != null)
                _ErrorOverlay(
                  message: vm.playerError!,
                  onRetry: vm.refreshCurrentChannel,
                  onNext: () => vm.zapRelative(1),
                ),

              if (alwaysShowOsd)
                _OsdControls(
                  viewModel: vm,
                  onToggleFullscreen: widget.onToggleFullscreen,
                  onOpenDrawerGuide: widget.onOpenDrawerGuide,
                  onInteraction: _scheduleHide,
                ),
            ],
          ),
        ),
      ),
    );
  }

  double _screenAspect(BuildContext context) {
    final size = MediaQuery.sizeOf(context);
    if (size.height <= 0) return 16 / 9;
    return size.width / size.height;
  }
}

class _EmptyBackdrop extends StatelessWidget {
  const _EmptyBackdrop({this.channelName});

  final String? channelName;

  @override
  Widget build(BuildContext context) {
    return Container(
      decoration: const BoxDecoration(
        gradient: LinearGradient(
          begin: Alignment.topLeft,
          end: Alignment.bottomRight,
          colors: [Color(0xFF0E1320), Color(0xFF05070B)],
        ),
      ),
      child: Center(
        child: Column(
          mainAxisSize: MainAxisSize.min,
          children: [
            const Icon(Icons.tv_rounded, size: 48, color: Colors.white24),
            if (channelName != null) ...[
              const SizedBox(height: 8),
              Text(
                channelName!,
                style: const TextStyle(
                  color: Colors.white70,
                  fontSize: 16,
                  fontWeight: FontWeight.w600,
                ),
              ),
            ],
          ],
        ),
      ),
    );
  }
}

class _ErrorOverlay extends StatelessWidget {
  const _ErrorOverlay({
    required this.message,
    required this.onRetry,
    required this.onNext,
  });

  final String message;
  final VoidCallback onRetry;
  final VoidCallback onNext;

  @override
  Widget build(BuildContext context) {
    return Container(
      color: Colors.black.withValues(alpha: 0.78),
      padding: const EdgeInsets.all(16),
      child: Center(
        child: ConstrainedBox(
          constraints: const BoxConstraints(maxWidth: 380),
          child: Column(
            mainAxisSize: MainAxisSize.min,
            children: [
              const Icon(Icons.signal_wifi_bad_rounded,
                  color: AppTheme.liveRed, size: 38),
              const SizedBox(height: 8),
              Text(
                message,
                textAlign: TextAlign.center,
                maxLines: 3,
                overflow: TextOverflow.ellipsis,
                style: const TextStyle(color: Colors.white, fontSize: 13),
              ),
              const SizedBox(height: 12),
              Wrap(
                spacing: 10,
                children: [
                  FilledButton.icon(
                    onPressed: onRetry,
                    icon: const Icon(Icons.refresh, size: 18),
                    label: const Text('Réessayer'),
                  ),
                  OutlinedButton.icon(
                    onPressed: onNext,
                    icon: const Icon(Icons.skip_next, size: 18),
                    label: const Text('Chaîne suivante'),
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

class _OsdControls extends StatelessWidget {
  const _OsdControls({
    required this.viewModel,
    required this.onToggleFullscreen,
    required this.onInteraction,
    this.onOpenDrawerGuide,
  });

  final TvViewModel viewModel;
  final VoidCallback onToggleFullscreen;
  final VoidCallback onInteraction;
  final VoidCallback? onOpenDrawerGuide;

  @override
  Widget build(BuildContext context) {
    final ch = viewModel.currentChannel;
    final ctrl = viewModel.controller;
    final isPlaying = ctrl != null && ctrl.value.isPlaying;

    return IgnorePointer(
      ignoring: false,
      child: Container(
        decoration: const BoxDecoration(
          gradient: LinearGradient(
            begin: Alignment.topCenter,
            end: Alignment.bottomCenter,
            colors: [
              Color(0xBB000000),
              Color(0x00000000),
              Color(0x00000000),
              Color(0xCC000000),
            ],
            stops: [0.0, 0.3, 0.65, 1.0],
          ),
        ),
        padding: const EdgeInsets.symmetric(horizontal: 10, vertical: 8),
        child: Column(
          mainAxisAlignment: MainAxisAlignment.spaceBetween,
          children: [
            Row(
              children: [
                if (ch != null) ...[
                  Container(
                    padding: const EdgeInsets.symmetric(
                      horizontal: 8,
                      vertical: 3,
                    ),
                    decoration: BoxDecoration(
                      color: AppTheme.liveRed,
                      borderRadius: BorderRadius.circular(6),
                    ),
                    child: const Row(
                      mainAxisSize: MainAxisSize.min,
                      children: [
                        Icon(Icons.circle, size: 7, color: Colors.white),
                        SizedBox(width: 4),
                        Text(
                          'DIRECT',
                          style: TextStyle(
                            color: Colors.white,
                            fontSize: 10,
                            fontWeight: FontWeight.w700,
                            letterSpacing: 0.6,
                          ),
                        ),
                      ],
                    ),
                  ),
                  const SizedBox(width: 8),
                  Expanded(
                    child: Text(
                      '${ch.badgeLabel} · ${ch.name}',
                      maxLines: 1,
                      overflow: TextOverflow.ellipsis,
                      style: const TextStyle(
                        color: Colors.white,
                        fontSize: 15,
                        fontWeight: FontWeight.w600,
                      ),
                    ),
                  ),
                ] else
                  const Spacer(),
                if (onOpenDrawerGuide != null)
                  IconButton(
                    tooltip: 'Guide des chaînes',
                    icon: const Icon(Icons.list_alt_rounded, color: Colors.white),
                    onPressed: () {
                      onInteraction();
                      onOpenDrawerGuide!();
                    },
                  ),
                PopupMenuButton<String>(
                  tooltip: 'Qualité (${viewModel.qualityLabel})',
                  initialValue: viewModel.qualityMode,
                  color: AppTheme.surfaceElevated,
                  onSelected: (value) {
                    onInteraction();
                    viewModel.setQualityMode(value);
                  },
                  itemBuilder: (context) => const [
                    PopupMenuItem<String>(value: 'auto', child: Text('Auto')),
                    PopupMenuItem<String>(value: 'eco', child: Text('Éco')),
                    PopupMenuItem<String>(value: 'hd', child: Text('HD')),
                  ],
                  child: Container(
                    margin: const EdgeInsets.symmetric(horizontal: 4),
                    padding: const EdgeInsets.symmetric(
                      horizontal: 8,
                      vertical: 3,
                    ),
                    decoration: BoxDecoration(
                      color: Colors.black54,
                      borderRadius: BorderRadius.circular(14),
                      border: Border.all(color: Colors.white24),
                    ),
                    child: Text(
                      viewModel.qualityLabel,
                      style: const TextStyle(
                        color: Colors.white,
                        fontSize: 11,
                        fontWeight: FontWeight.w600,
                      ),
                    ),
                  ),
                ),
                IconButton(
                  tooltip: 'Changer de serveur / source',
                  icon: const Icon(Icons.refresh_rounded, color: Colors.white),
                  onPressed: () {
                    onInteraction();
                    viewModel.refreshCurrentChannel();
                  },
                ),
                IconButton(
                  tooltip: viewModel.isFullscreen
                      ? 'Quitter plein écran'
                      : 'Plein écran',
                  icon: Icon(
                    viewModel.isFullscreen
                        ? Icons.fullscreen_exit_rounded
                        : Icons.fullscreen_rounded,
                    color: Colors.white,
                  ),
                  onPressed: () {
                    onInteraction();
                    onToggleFullscreen();
                  },
                ),
              ],
            ),
            Row(
              mainAxisAlignment: MainAxisAlignment.spaceBetween,
              children: [
                Row(
                  children: [
                    IconButton(
                      tooltip: 'Chaîne précédente',
                      icon: const Icon(
                        Icons.skip_previous_rounded,
                        color: Colors.white,
                      ),
                      onPressed: () {
                        onInteraction();
                        viewModel.zapRelative(-1);
                      },
                    ),
                    IconButton(
                      tooltip: isPlaying ? 'Pause' : 'Lecture',
                      icon: Icon(
                        isPlaying
                            ? Icons.pause_circle_filled_rounded
                            : Icons.play_circle_filled_rounded,
                        color: Colors.white,
                        size: 32,
                      ),
                      onPressed: () {
                        onInteraction();
                        viewModel.togglePlayPause();
                      },
                    ),
                    IconButton(
                      tooltip: 'Chaîne suivante',
                      icon: const Icon(
                        Icons.skip_next_rounded,
                        color: Colors.white,
                      ),
                      onPressed: () {
                        onInteraction();
                        viewModel.zapRelative(1);
                      },
                    ),
                  ],
                ),
                Row(
                  children: [
                    if (ch != null)
                      IconButton(
                        tooltip: 'Favori',
                        icon: Icon(
                          viewModel.isFavorite(ch)
                              ? Icons.star_rounded
                              : Icons.star_border_rounded,
                          color: viewModel.isFavorite(ch)
                              ? Colors.amber
                              : Colors.white,
                        ),
                        onPressed: () {
                          onInteraction();
                          viewModel.toggleFavorite(ch);
                        },
                      ),
                    IconButton(
                      tooltip: viewModel.isMuted ? 'Activer le son' : 'Muet',
                      icon: Icon(
                        viewModel.isMuted
                            ? Icons.volume_off_rounded
                            : Icons.volume_up_rounded,
                        color: Colors.white,
                      ),
                      onPressed: () {
                        onInteraction();
                        viewModel.toggleMute();
                      },
                    ),
                  ],
                ),
              ],
            ),
          ],
        ),
      ),
    );
  }
}
