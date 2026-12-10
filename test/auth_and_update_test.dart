import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:flutter/material.dart';
import 'package:flutter_test/flutter_test.dart' hide ErrorFormatter;
import 'package:http/http.dart' as http;
import 'package:http/testing.dart';
import 'package:shared_preferences/shared_preferences.dart';

import 'package:witv_tv/data/models/wan_account.dart';
import 'package:witv_tv/data/services/account_service.dart';
import 'package:witv_tv/data/services/app_update_service.dart';
import 'package:witv_tv/data/services/system_bridge_service.dart';
import 'package:witv_tv/ui/core/app_theme.dart';
import 'package:witv_tv/ui/core/error_formatter.dart';
import 'package:witv_tv/ui/features/auth/view_models/registration_view_model.dart';
import 'package:witv_tv/ui/features/auth/views/registration_view.dart';

class _FakeSystemBridge extends SystemBridgeService {
  _FakeSystemBridge({required this.updatesDir});

  final String updatesDir;
  final Map<String, String> _vault = <String, String>{};
  String? installedApkPath;
  bool installPermission = true;
  String? mockedSha256;

  @override
  Future<AppSystemInfo> getAppInfo() async => AppSystemInfo(
        packageName: 'com.witv.witv_tv',
        versionName: '1.0.0',
        versionCode: 1,
        updatesDir: updatesDir,
        canRequestPackageInstalls: installPermission,
      );

  @override
  Future<String?> sha256File(String path) async => mockedSha256;

  @override
  Future<ApkVerificationResult> verifyApk(String path) async =>
      const ApkVerificationResult(
        valid: true,
        packageName: 'com.witv.witv_tv',
        versionName: '1.0.1',
        versionCode: 2,
      );

  @override
  Future<bool> canRequestPackageInstalls() async => installPermission;

  @override
  Future<String> installApk(String path) async {
    if (!installPermission) return 'NEED_PERMISSION';
    installedApkPath = path;
    return 'LAUNCHED';
  }

  @override
  Future<void> saveSecretAccount(String key, String value) async {
    _vault[key] = value;
  }

  @override
  Future<String?> loadSecretAccount(String key) async => _vault[key];
}

void main() {
  TestWidgetsFlutterBinding.ensureInitialized();

  setUp(() {
    SharedPreferences.setMockInitialValues(<String, Object>{});
  });

  test('AccountService validates phones, generates WAN IDs and writes Firestore doc', () async {
    expect(AccountService.normalizePhone('+225 07 11-22.33 44'), '+2250711223344');
    expect(AccountService.normalizePhone('0612345678'), '0612345678');
    expect(AccountService.normalizePhone('123'), isNull);

    Uri? capturedUri;
    Map<String, dynamic>? capturedDoc;
    final client = MockClient((req) async {
      capturedUri = req.url;
      capturedDoc = jsonDecode(req.body) as Map<String, dynamic>;
      return http.Response(req.body, 200);
    });

    final bridge = _FakeSystemBridge(updatesDir: '');
    final service = AccountService(httpClient: client, systemBridge: bridge);

    expect(await service.loadLocalAccount(), isNull);
    final acc = await service.registerWithPhone('+225 07 11 22 33 44');

    expect(acc.id, matches(RegExp(r'^WAN-[A-Z2-9]{8}$')));
    expect(acc.phone, '+2250711223344');
    expect(acc.appVersion, '1.0.0+1');
    expect(capturedUri.toString(), contains('/projects/wanproject-3bfa9/databases/(default)/documents/users?documentId=WAN-'));

    final fields = (capturedDoc!['fields'] as Map<String, dynamic>);
    expect((fields['id'] as Map<String, dynamic>)['stringValue'], acc.id);
    expect((fields['phone'] as Map<String, dynamic>)['stringValue'], '+2250711223344');
    expect((fields['created_at'] as Map<String, dynamic>)['stringValue'], isNotEmpty);
    expect((fields['app_version'] as Map<String, dynamic>)['stringValue'], '1.0.0+1');

    final reloaded = await service.loadLocalAccount();
    expect(reloaded?.id, acc.id);
    expect(reloaded?.phone, '+2250711223344');
  });

  test('AppUpdateService compares versions and downloads/verifies GitHub release APK', () async {
    final v100 = SemanticAppVersion.tryParse('1.0.0+1')!;
    final v101 = SemanticAppVersion.tryParse('v1.0.1+2')!;
    final v110 = SemanticAppVersion.tryParse('release-1.1.0')!;
    expect(v101.isNewerThan(v100), isTrue);
    expect(v110.isNewerThan(v101), isTrue);
    expect(v100.isNewerThan(v100), isFalse);

    final tmpDir = await Directory.systemTemp.createTemp('wan_update_test_');
    addTearDown(() => tmpDir.delete(recursive: true));

    final mockApkBytes = utf8.encode('PK\x03\x04fake-wan-apk-bytes-12345');
    const mockSha =
        '0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef';

    final client = MockClient.streaming((req, _) async {
      if (req.url.path.endsWith('/releases/latest')) {
        final payload = jsonEncode(<String, dynamic>{
          'tag_name': 'v1.0.1+2',
          'draft': false,
          'prerelease': false,
          'assets': <Map<String, dynamic>>[
            <String, dynamic>{
              'name': 'app-debug.apk',
              'browser_download_url': 'https://example.com/app-debug.apk',
              'size': 999,
            },
            <String, dynamic>{
              'name': 'app-release.apk',
              'browser_download_url': 'https://example.com/app-release.apk',
              'size': mockApkBytes.length,
              'digest': 'sha256:$mockSha',
            },
          ],
        });
        return http.StreamedResponse(
          Stream<List<int>>.value(utf8.encode(payload)),
          200,
          headers: <String, String>{'etag': '"etag-v101"'},
        );
      }
      if (req.url.toString() == 'https://example.com/app-release.apk') {
        return http.StreamedResponse(
          Stream<List<int>>.value(mockApkBytes),
          200,
          contentLength: mockApkBytes.length,
        );
      }
      return http.StreamedResponse(const Stream<List<int>>.empty(), 404);
    });

    final bridge = _FakeSystemBridge(updatesDir: tmpDir.path)
      ..mockedSha256 = mockSha;
    final updater = AppUpdateService(httpClient: client, systemBridge: bridge);

    await updater.checkAndApplyUpdate(forceNetwork: true);

    expect(bridge.installedApkPath, endsWith('wan_1.0.1_2.apk'));
    expect(File(bridge.installedApkPath!).existsSync(), isTrue);
    updater.dispose();
  });

  testWidgets('RegistrationView validates phone and invokes onRegistered', (tester) async {
    final client = MockClient((req) async => http.Response(req.body, 200));
    final bridge = _FakeSystemBridge(updatesDir: '');
    final service = AccountService(httpClient: client, systemBridge: bridge);
    final vm = RegistrationViewModel(accountService: service);
    WanAccount? registered;

    await tester.pumpWidget(
      MaterialApp(
        theme: AppTheme.darkTheme(),
        home: RegistrationView(
          viewModel: vm,
          onRegistered: (acc) => registered = acc,
        ),
      ),
    );

    await tester.enterText(find.byKey(const Key('phone_input')), '+33 6 12 34 56 78');
    await tester.tap(find.byKey(const Key('register_submit_btn')));
    await tester.pump();
    await tester.pump(const Duration(milliseconds: 50));

    expect(registered, isNotNull);
    expect(registered!.phone, '+33612345678');
    expect(registered!.id, startsWith('WAN-'));
  });

  test('ErrorFormatter hides raw technical errors from end users', () {
    final sockMsg = ErrorFormatter.formatPlaybackError(
      const SocketException('Failed host lookup: 127.0.0.1:45123'),
      channelName: 'TF1',
    );
    expect(sockMsg, contains('Connexion'));
    expect(sockMsg, isNot(contains('SocketException')));
    expect(sockMsg, isNot(contains('127.0.0.1')));

    final timeoutMsg = ErrorFormatter.formatRegistrationError(
      TimeoutException('Future not completed after 20s'),
    );
    expect(timeoutMsg, contains('Connexion'));
    expect(timeoutMsg, isNot(contains('TimeoutException')));

    final technicalPlayback = ErrorFormatter.formatPlaybackError(
      'ExoPlaybackException: Source error http://127.0.0.1:8080/hls/seg HTTP 502',
      channelName: 'France 2',
    );
    expect(technicalPlayback, contains('France 2'));
    expect(technicalPlayback, isNot(contains('ExoPlaybackException')));
    expect(technicalPlayback, isNot(contains('502')));
    expect(technicalPlayback, isNot(contains('http://')));
  });
}
