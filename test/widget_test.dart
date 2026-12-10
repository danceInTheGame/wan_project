import 'dart:async';

import 'package:flutter/material.dart';
import 'package:flutter/services.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:http/http.dart' as http;
// ignore: depend_on_referenced_packages
import 'package:video_player_platform_interface/video_player_platform_interface.dart';

import 'package:witv_tv/data/models/stream_info.dart';
import 'package:witv_tv/data/models/tv_channel.dart';
import 'package:witv_tv/data/repositories/tv_repository.dart';
import 'package:witv_tv/data/services/preferences_service.dart';
import 'package:witv_tv/data/services/python_bridge_service.dart';
import 'package:witv_tv/data/services/system_bridge_service.dart';
import 'package:witv_tv/data/services/witv_api_service.dart';
import 'package:witv_tv/main.dart';
import 'package:witv_tv/ui/features/tv/view_models/tv_view_model.dart';
import 'package:witv_tv/ui/features/tv/views/widgets/channel_tile.dart';

class _FakeVideoPlayerPlatform extends VideoPlayerPlatform {
  int _nextId = 1;
  final Map<int, StreamController<VideoEvent>> _streams =
      <int, StreamController<VideoEvent>>{};

  @override
  Future<void> init() async {}

  @override
  Future<void> dispose(int playerId) async {
    await _streams.remove(playerId)?.close();
  }

  @override
  Future<int?> create(DataSource dataSource) async => _create();

  @override
  Future<int?> createWithOptions(VideoCreationOptions options) async =>
      _create();

  int _create() {
    final id = _nextId++;
    final sc = StreamController<VideoEvent>.broadcast();
    _streams[id] = sc;
    scheduleMicrotask(() {
      if (!sc.isClosed) {
        sc.add(
          VideoEvent(
            eventType: VideoEventType.initialized,
            size: const Size(1280, 720),
            duration: const Duration(hours: 1),
          ),
        );
      }
    });
    return id;
  }

  @override
  Future<void> setLooping(int playerId, bool looping) async {}

  @override
  Future<void> play(int playerId) async {}

  @override
  Future<void> pause(int playerId) async {}

  @override
  Future<void> setVolume(int playerId, double volume) async {}

  @override
  Future<void> setPlaybackSpeed(int playerId, double speed) async {}

  @override
  Future<void> seekTo(int playerId, Duration position) async {}

  @override
  Future<Duration> getPosition(int playerId) async => Duration.zero;

  @override
  Stream<VideoEvent> videoEventsFor(int playerId) =>
      _streams[playerId]?.stream ?? const Stream<VideoEvent>.empty();

  @override
  Widget buildView(int playerId) => const SizedBox.expand();

  @override
  Widget buildViewWithOptions(VideoViewOptions options) =>
      const SizedBox.expand();
}

class _FakeTvRepository extends TvRepository {
  _FakeTvRepository()
      : super(
          bridgeService: PythonBridgeService(),
          apiService: WitvApiService(httpClient: http.Client()),
          preferencesService: PreferencesService(),
        );

  final List<TvChannel> _channels = const [
    TvChannel(
      id: '8',
      provider: 'witv',
      name: 'France 2',
      pageUrl: 'https://witv.channel/chaines-live/8-france-2.html',
      hlsProxyUrl: 'http://127.0.0.1:8080/hls/witv/8.m3u8',
      category: 'Général',
      country: 'fr',
      channelNumber: 1,
    ),
    TvChannel(
      id: '4',
      provider: 'witv',
      name: 'Bein Sport 1',
      pageUrl: 'https://witv.channel/chaines-live/4-bein-sport-1-fr.html',
      hlsProxyUrl: 'http://127.0.0.1:8080/hls/witv/4.m3u8',
      category: 'Sport',
      country: 'fr',
      channelNumber: 2,
    ),
    TvChannel(
      id: '79',
      provider: 'witv',
      name: 'Nickelodeon',
      pageUrl: 'https://witv.channel/chaines-live/79-nickelodeon.html',
      hlsProxyUrl: 'http://127.0.0.1:8080/hls/witv/79.m3u8',
      category: 'Jeunesse',
      country: 'fr',
      channelNumber: 3,
    ),
  ];

  Set<String> _favs = <String>{'witv:4'};
  String? _lastId;
  String _savedQuality = 'auto';
  String? lastResolvedProvider;
  String? lastQuality;
  bool lastNextSource = false;
  int _serverIdx = 1;

  @override
  Future<List<TvChannel>> getChannels({bool forceRefresh = false}) async =>
      _channels;

  @override
  Future<StreamInfo> resolveStream(
    String channelId, {
    String provider = 'witv',
    bool refresh = false,
    bool nextSource = false,
    String quality = 'auto',
  }) async {
    lastResolvedProvider = provider;
    lastQuality = quality;
    lastNextSource = nextSource;
    if (nextSource) {
      _serverIdx++;
    }
    final ch = _channels.firstWhere(
      (c) => c.id == channelId && c.provider == provider,
    );
    return StreamInfo(
      channelId: ch.id,
      name: ch.name,
      directUrl: 'https://witv.channel/player/source2/?vp=test',
      proxyUrl: ch.hlsProxyUrl,
      verified: true,
      expiresInSeconds: 180,
      sourceLabel: 'Source 1 · Serveur $_serverIdx (HD Direct)',
      quality: quality,
    );
  }

  @override
  Future<Set<String>> loadFavorites() async => _favs;

  @override
  Future<void> saveFavorites(Set<String> ids) async {
    _favs = Set<String>.from(ids);
  }

  @override
  Future<String?> loadLastChannelId() async => _lastId;

  @override
  Future<void> saveLastChannelId(String channelId) async {
    _lastId = channelId;
  }

  @override
  Future<String> loadQualityMode() async => _savedQuality;

  @override
  Future<void> saveQualityMode(String mode) async {
    _savedQuality = mode;
  }

  @override
  Future<AppSystemInfo> getAppInfo() async => const AppSystemInfo(
        packageName: 'com.witv.witv_tv',
        versionName: '1.0.0',
        versionCode: 1,
        updatesDir: '',
        canRequestPackageInstalls: true,
        isTv: false,
        tvOs: 'android_mobile',
      );
}

void main() {
  TestWidgetsFlutterBinding.ensureInitialized();

  setUp(() {
    VideoPlayerPlatform.instance = _FakeVideoPlayerPlatform();
  });

  test('TvChannel infers categories and cleans trailing Fr', () {
    final ch = TvChannel.fromJson(
      <String, dynamic>{
        'id': '4',
        'name': 'Bein Sport 1 Fr',
        'page_url': 'https://witv.channel/chaines-live/4-bein-sport-1-fr.html',
      },
      'http://127.0.0.1:8080',
    );
    expect(ch.name, 'Bein Sport 1');
    expect(ch.category, 'Sport');
    expect(ch.hlsProxyUrl, 'http://127.0.0.1:8080/hls/witv/4.m3u8');
  });

  testWidgets(
    'WiTV TV UI filters, zaps, and switches channels',
    timeout: const Timeout(Duration(seconds: 30)),
    (WidgetTester tester) async {
    final repo = _FakeTvRepository();
    final vm = TvViewModel(
      repository: repo,
      wakelockHandler: (_) async {},
    );
    await vm.initialize();

    await tester.pumpWidget(WitvApp(viewModel: vm));
    await tester.pump();
    await tester.pump(const Duration(milliseconds: 50));

    expect(find.text('Wan'), findsOneWidget);
    expect(find.text('3 chaînes'), findsOneWidget);
    expect(find.text('Nickelodeon'), findsOneWidget);

    final catList = find.byKey(const Key('category_list'));
    await tester.drag(catList, const Offset(-140, 0));
    await tester.pump();
    final sportChip = find.widgetWithText(ChoiceChip, 'Sport');
    expect(sportChip, findsOneWidget);
    await tester.tap(sportChip);
    await tester.pump();
    expect(
      find.descendant(
        of: find.byType(ChannelTile),
        matching: find.text('Bein Sport 1'),
      ),
      findsOneWidget,
    );
    expect(
      find.descendant(
        of: find.byType(ChannelTile),
        matching: find.text('Nickelodeon'),
      ),
      findsNothing,
    );

    await tester.drag(catList, const Offset(200, 0));
    await tester.pump();
    final allChip = find.widgetWithText(ChoiceChip, 'Toutes');
    await tester.tap(allChip);
    await tester.pump();
    await tester.enterText(find.byType(TextField), 'nick');
    await tester.pump();
    final nickTile = find.descendant(
      of: find.byType(ChannelTile),
      matching: find.text('Nickelodeon'),
    );
    expect(nickTile, findsOneWidget);

    await tester.tap(nickTile);
    await tester.pump();
    await tester.pump(const Duration(milliseconds: 50));
    expect(vm.currentChannel?.id, '79');
    expect(repo.lastResolvedProvider, 'witv');

    // Refresh switches to next WiTV server/source
    unawaited(vm.refreshCurrentChannel());
    await tester.pump();
    await tester.pump(const Duration(milliseconds: 50));
    expect(repo.lastNextSource, isTrue);
    expect(vm.currentStream?.sourceLabel, contains('Serveur 2'));

    // Discrete quality selector switches mode & persists preference
    await tester.tap(find.byKey(const Key('quality_selector')));
    await tester.pump();
    await tester.pump(const Duration(milliseconds: 300));
    await tester.tap(find.text('Éco · data réduite'));
    await tester.pump();
    await tester.pump(const Duration(milliseconds: 50));
    expect(vm.qualityMode, 'eco');
    expect(repo.lastQuality, 'eco');
    expect(await repo.loadQualityMode(), 'eco');

    await vm.toggleFavorite(vm.currentChannel!);
    expect(vm.isFavorite(vm.currentChannel!), isTrue);

    // Bascule en mode Smart TV : liste numérotée sans catégories + télécommande
    await tester.tap(find.byKey(const Key('tv_mode_btn')));
    await tester.pump();
    expect(vm.isTvMode, isTrue);
    expect(find.byKey(const Key('category_list')), findsNothing);

    // Ouvre la liste numérotée des chaînes avec Flèche Gauche
    await tester.sendKeyEvent(LogicalKeyboardKey.arrowLeft);
    await tester.pump();
    expect(find.byKey(const Key('smart_tv_channel_list')), findsOneWidget);

    // Zapping direct par numéro de chaîne
    unawaited(vm.zapToChannelNumber(2));
    await tester.pump();
    await tester.pump(const Duration(milliseconds: 50));
    expect(vm.currentChannel?.id, '4');

    await tester.pumpWidget(const SizedBox.shrink());
    await vm.disposeAsync();
    await tester.pump();
  });
}
