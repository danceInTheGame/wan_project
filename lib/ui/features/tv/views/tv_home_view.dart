import 'dart:async';

import 'package:flutter/material.dart';
import 'package:flutter/services.dart';
import 'package:witv_tv/data/services/app_update_service.dart';

import '../../../core/app_theme.dart';
import '../view_models/tv_view_model.dart';
import 'smart_tv_view.dart';
import 'widgets/channel_tile.dart';
import 'widgets/tv_player_panel.dart';

/// Écran principal de la télévision WiTV sur téléphone (adaptatif portrait/paysage).
class TvHomeView extends StatefulWidget {
  const TvHomeView({
    super.key,
    required this.viewModel,
    this.updateService,
  });

  final TvViewModel viewModel;
  final AppUpdateService? updateService;

  @override
  State<TvHomeView> createState() => _TvHomeViewState();
}

class _TvHomeViewState extends State<TvHomeView> {
  final TextEditingController _searchController = TextEditingController();
  final GlobalKey<ScaffoldState> _scaffoldKey = GlobalKey<ScaffoldState>();

  @override
  void dispose() {
    _searchController.dispose();
    if (widget.viewModel.isFullscreen) {
      unawaited(_restoreSystemUi());
    }
    super.dispose();
  }

  Future<void> _toggleFullscreen() async {
    final next = !widget.viewModel.isFullscreen;
    widget.viewModel.setFullscreen(next);
    if (next) {
      await SystemChrome.setEnabledSystemUIMode(SystemUiMode.immersiveSticky);
      await SystemChrome.setPreferredOrientations(const [
        DeviceOrientation.landscapeLeft,
        DeviceOrientation.landscapeRight,
      ]);
    } else {
      await _restoreSystemUi();
    }
  }

  Future<void> _restoreSystemUi() async {
    await SystemChrome.setEnabledSystemUIMode(SystemUiMode.edgeToEdge);
    await SystemChrome.setPreferredOrientations(const [
      DeviceOrientation.portraitUp,
      DeviceOrientation.portraitDown,
      DeviceOrientation.landscapeLeft,
      DeviceOrientation.landscapeRight,
    ]);
  }

  @override
  Widget build(BuildContext context) {
    return ListenableBuilder(
      listenable: widget.viewModel,
      builder: (context, _) {
        final vm = widget.viewModel;

        return PopScope(
          canPop: !vm.isFullscreen,
          onPopInvokedWithResult: (didPop, _) {
            if (!didPop && vm.isFullscreen) {
              unawaited(_toggleFullscreen());
            }
          },
          child: Scaffold(
            key: _scaffoldKey,
            endDrawer: vm.isFullscreen
                ? Drawer(
                    backgroundColor: AppTheme.background,
                    width: 340,
                    child: SafeArea(
                      child: _ChannelGuide(
                        viewModel: vm,
                        searchController: _searchController,
                        onChannelPicked: () => Navigator.of(context).pop(),
                      ),
                    ),
                  )
                : null,
            body: SafeArea(
              top: !vm.isFullscreen && !vm.isTvMode,
              bottom: !vm.isFullscreen && !vm.isTvMode,
              left: !vm.isFullscreen && !vm.isTvMode,
              right: !vm.isFullscreen && !vm.isTvMode,
              child: _buildBody(vm),
            ),
          ),
        );
      },
    );
  }

  Widget _buildBody(TvViewModel vm) {
    if (vm.isBootstrapping) {
      return const Center(
        child: Padding(
          padding: EdgeInsets.all(24),
          child: Column(
            mainAxisSize: MainAxisSize.min,
            children: [
              CircularProgressIndicator(color: AppTheme.accent),
              SizedBox(height: 16),
              Text(
                'Démarrage de Wan...',
                style: TextStyle(fontSize: 16, fontWeight: FontWeight.w600),
              ),
              SizedBox(height: 6),
              Text(
                'Préparation des chaînes en direct...',
                textAlign: TextAlign.center,
                style: TextStyle(color: AppTheme.textSecondary, fontSize: 13),
              ),
            ],
          ),
        ),
      );
    }

    if (vm.bootError != null && vm.totalChannelCount == 0) {
      return Center(
        child: Padding(
          padding: const EdgeInsets.all(24),
          child: ConstrainedBox(
            constraints: const BoxConstraints(maxWidth: 420),
            child: Column(
              mainAxisSize: MainAxisSize.min,
              children: [
                const Icon(
                  Icons.error_outline_rounded,
                  color: AppTheme.liveRed,
                  size: 48,
                ),
                const SizedBox(height: 12),
                const Text(
                  'Impossible de démarrer le moteur Wan',
                  style: TextStyle(fontSize: 17, fontWeight: FontWeight.w700),
                  textAlign: TextAlign.center,
                ),
                const SizedBox(height: 8),
                Text(
                  vm.bootError!,
                  textAlign: TextAlign.center,
                  style: const TextStyle(color: AppTheme.textSecondary),
                ),
                const SizedBox(height: 16),
                FilledButton.icon(
                  onPressed: vm.initialize,
                  icon: const Icon(Icons.refresh),
                  label: const Text('Réessayer'),
                ),
              ],
            ),
          ),
        ),
      );
    }

    if (vm.isTvMode) {
      return SmartTvView(
        viewModel: vm,
        updateService: widget.updateService,
      );
    }

    if (vm.isFullscreen) {
      return TvPlayerPanel(
        viewModel: vm,
        onToggleFullscreen: _toggleFullscreen,
        onOpenDrawerGuide: () => _scaffoldKey.currentState?.openEndDrawer(),
      );
    }

    return LayoutBuilder(
      builder: (context, constraints) {
        if (constraints.maxWidth > 680) {
          return Row(
            children: [
              Expanded(
                flex: 3,
                child: Column(
                  children: [
                    _TopHeader(viewModel: vm),
                    if (widget.updateService != null)
                      _UpdatePermissionBanner(
                        updateService: widget.updateService!,
                      ),
                    Expanded(
                      child: Center(
                        child: TvPlayerPanel(
                          viewModel: vm,
                          onToggleFullscreen: _toggleFullscreen,
                        ),
                      ),
                    ),
                    _NowPlayingBar(viewModel: vm),
                  ],
                ),
              ),
              const VerticalDivider(width: 1, color: Color(0xFF1F2737)),
              SizedBox(
                width: 340,
                child: _ChannelGuide(
                  viewModel: vm,
                  searchController: _searchController,
                ),
              ),
            ],
          );
        }

        return Column(
          children: [
            _TopHeader(viewModel: vm),
            if (widget.updateService != null)
              _UpdatePermissionBanner(updateService: widget.updateService!),
            TvPlayerPanel(
              viewModel: vm,
              onToggleFullscreen: _toggleFullscreen,
            ),
            _NowPlayingBar(viewModel: vm),
            Expanded(
              child: _ChannelGuide(
                viewModel: vm,
                searchController: _searchController,
              ),
            ),
          ],
        );
      },
    );
  }
}

class _TopHeader extends StatelessWidget {
  const _TopHeader({required this.viewModel});

  final TvViewModel viewModel;

  @override
  Widget build(BuildContext context) {
    return Container(
      padding: const EdgeInsets.symmetric(horizontal: 14, vertical: 8),
      color: AppTheme.background,
      child: Row(
        children: [
          const Icon(Icons.live_tv_rounded, color: AppTheme.accent, size: 22),
          const SizedBox(width: 8),
          const Text(
            'Wan',
            style: TextStyle(fontSize: 17, fontWeight: FontWeight.w700),
          ),
          const Spacer(),
          IconButton(
            key: const Key('tv_mode_btn'),
            tooltip: 'Mode Smart TV (télécommande)',
            visualDensity: VisualDensity.compact,
            icon: const Icon(
              Icons.tv_rounded,
              size: 19,
              color: AppTheme.textSecondary,
            ),
            onPressed: () => viewModel.setTvMode(true),
          ),
          const SizedBox(width: 4),
          _QualitySelectorButton(viewModel: viewModel),
          const SizedBox(width: 10),
          Text(
            '${viewModel.totalChannelCount} chaînes',
            style: const TextStyle(color: AppTheme.textSecondary, fontSize: 12),
          ),
        ],
      ),
    );
  }
}

class _QualitySelectorButton extends StatelessWidget {
  const _QualitySelectorButton({required this.viewModel});

  final TvViewModel viewModel;

  @override
  Widget build(BuildContext context) {
    final mode = viewModel.qualityMode;
    final IconData icon = switch (mode) {
      'eco' => Icons.eco_rounded,
      'hd' => Icons.hd_rounded,
      _ => Icons.tune_rounded,
    };
    final Color tint = switch (mode) {
      'eco' => const Color(0xFF4ADE80),
      'hd' => AppTheme.accent,
      _ => AppTheme.textSecondary,
    };

    return PopupMenuButton<String>(
      key: const Key('quality_selector'),
      tooltip: 'Qualité et consommation data',
      initialValue: mode,
      color: AppTheme.surfaceElevated,
      onSelected: (value) => viewModel.setQualityMode(value),
      itemBuilder: (context) => const [
        PopupMenuItem<String>(
          value: 'auto',
          child: Row(
            children: [
              Icon(Icons.tune_rounded, size: 18, color: Colors.white70),
              SizedBox(width: 8),
              Flexible(child: Text('Auto · adaptatif')),
            ],
          ),
        ),
        PopupMenuItem<String>(
          value: 'eco',
          child: Row(
            children: [
              Icon(Icons.eco_rounded, size: 18, color: Color(0xFF4ADE80)),
              SizedBox(width: 8),
              Flexible(child: Text('Éco · data réduite')),
            ],
          ),
        ),
        PopupMenuItem<String>(
          value: 'hd',
          child: Row(
            children: [
              Icon(Icons.hd_rounded, size: 18, color: AppTheme.accent),
              SizedBox(width: 8),
              Flexible(child: Text('HD · max')),
            ],
          ),
        ),
      ],
      child: Container(
        padding: const EdgeInsets.symmetric(horizontal: 9, vertical: 4),
        decoration: BoxDecoration(
          color: AppTheme.surfaceElevated,
          borderRadius: BorderRadius.circular(20),
          border: Border.all(
            color: tint.withValues(alpha: 0.45),
          ),
        ),
        child: Row(
          mainAxisSize: MainAxisSize.min,
          children: [
            Icon(icon, size: 14, color: tint),
            const SizedBox(width: 4),
            Text(
              viewModel.qualityLabel,
              style: TextStyle(
                color: mode == 'auto' ? Colors.white70 : tint,
                fontSize: 11,
                fontWeight: FontWeight.w600,
              ),
            ),
          ],
        ),
      ),
    );
  }
}

class _UpdatePermissionBanner extends StatelessWidget {
  const _UpdatePermissionBanner({required this.updateService});

  final AppUpdateService updateService;

  @override
  Widget build(BuildContext context) {
    return ListenableBuilder(
      listenable: updateService,
      builder: (context, _) {
        if (!updateService.needsInstallPermission) {
          return const SizedBox.shrink();
        }
        return Material(
          color: AppTheme.accent.withValues(alpha: 0.16),
          child: Padding(
            padding: const EdgeInsets.symmetric(horizontal: 14, vertical: 6),
            child: Row(
              children: [
                const Icon(
                  Icons.system_update_rounded,
                  size: 16,
                  color: AppTheme.accent,
                ),
                const SizedBox(width: 8),
                Expanded(
                  child: Text(
                    'Mise à jour ${updateService.pendingVersionLabel ?? ''} prête : autorisez l’installation.',
                    maxLines: 1,
                    overflow: TextOverflow.ellipsis,
                    style: const TextStyle(fontSize: 12),
                  ),
                ),
                TextButton(
                  onPressed: updateService.requestInstallPermissionAndRetry,
                  child: const Text('Autoriser'),
                ),
              ],
            ),
          ),
        );
      },
    );
  }
}

class _NowPlayingBar extends StatelessWidget {
  const _NowPlayingBar({required this.viewModel});

  final TvViewModel viewModel;

  @override
  Widget build(BuildContext context) {
    final ch = viewModel.currentChannel;
    if (ch == null) return const SizedBox.shrink();

    return Container(
      padding: const EdgeInsets.symmetric(horizontal: 14, vertical: 8),
      decoration: const BoxDecoration(
        color: AppTheme.surface,
        border: Border(
          bottom: BorderSide(color: Color(0xFF1F2737)),
        ),
      ),
      child: Row(
        children: [
          Expanded(
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                Text(
                  ch.name,
                  maxLines: 1,
                  overflow: TextOverflow.ellipsis,
                  style: const TextStyle(
                    fontWeight: FontWeight.w700,
                    fontSize: 15,
                  ),
                ),
                Text(
                  viewModel.currentStream?.sourceLabel != null
                      ? '${ch.category} · ${viewModel.currentStream!.sourceLabel}'
                      : '${ch.category} · Proxy auto-renouvelé',
                  maxLines: 1,
                  overflow: TextOverflow.ellipsis,
                  style: const TextStyle(
                    color: AppTheme.textSecondary,
                    fontSize: 12,
                  ),
                ),
              ],
            ),
          ),
          IconButton(
            tooltip: 'Chaîne précédente',
            icon: const Icon(Icons.keyboard_arrow_up_rounded),
            onPressed: () => viewModel.zapRelative(-1),
          ),
          IconButton(
            tooltip: 'Chaîne suivante',
            icon: const Icon(Icons.keyboard_arrow_down_rounded),
            onPressed: () => viewModel.zapRelative(1),
          ),
        ],
      ),
    );
  }
}

class _ChannelGuide extends StatelessWidget {
  const _ChannelGuide({
    required this.viewModel,
    required this.searchController,
    this.onChannelPicked,
  });

  final TvViewModel viewModel;
  final TextEditingController searchController;
  final VoidCallback? onChannelPicked;

  @override
  Widget build(BuildContext context) {
    final channels = viewModel.filteredChannels;

    return Column(
      children: [
        Padding(
          padding: const EdgeInsets.fromLTRB(12, 10, 12, 8),
          child: TextField(
            controller: searchController,
            onChanged: viewModel.setSearchQuery,
            decoration: InputDecoration(
              hintText: 'Rechercher une chaîne (ex: TF1, France 2, beIN...)',
              prefixIcon: const Icon(Icons.search_rounded, size: 20),
              suffixIcon: viewModel.searchQuery.isNotEmpty
                  ? IconButton(
                      icon: const Icon(Icons.clear_rounded, size: 18),
                      onPressed: () {
                        searchController.clear();
                        viewModel.setSearchQuery('');
                      },
                    )
                  : null,
            ),
          ),
        ),
        SizedBox(
          height: 40,
          child: ListView.separated(
            key: const Key('category_list'),
            scrollDirection: Axis.horizontal,
            padding: const EdgeInsets.symmetric(horizontal: 12),
            itemCount: TvViewModel.categories.length,
            separatorBuilder: (_, _) => const SizedBox(width: 8),
            itemBuilder: (context, index) {
              final cat = TvViewModel.categories[index];
              final selected = viewModel.selectedCategory == cat;
              return ChoiceChip(
                label: Text(cat),
                selected: selected,
                selectedColor: AppTheme.accent,
                backgroundColor: AppTheme.surfaceElevated,
                labelStyle: TextStyle(
                  color: selected ? Colors.white : AppTheme.textSecondary,
                  fontSize: 12,
                  fontWeight: selected ? FontWeight.w600 : FontWeight.w500,
                ),
                side: BorderSide.none,
                onSelected: (_) => viewModel.setCategory(cat),
              );
            },
          ),
        ),
        const SizedBox(height: 8),
        Expanded(
          child: channels.isEmpty
              ? const Center(
                  child: Text(
                    'Aucune chaîne trouvée.',
                    style: TextStyle(color: AppTheme.textSecondary),
                  ),
                )
              : ListView.separated(
                  padding: const EdgeInsets.fromLTRB(12, 0, 12, 16),
                  itemCount: channels.length,
                  separatorBuilder: (_, _) => const SizedBox(height: 8),
                  itemBuilder: (context, index) {
                    final ch = channels[index];
                    return ChannelTile(
                      channel: ch,
                      isSelected: viewModel.currentChannel?.key == ch.key,
                      isFavorite: viewModel.isFavorite(ch),
                      onTap: () {
                        viewModel.selectChannel(ch);
                        onChannelPicked?.call();
                      },
                      onToggleFavorite: () => viewModel.toggleFavorite(ch),
                    );
                  },
                ),
        ),
      ],
    );
  }
}
