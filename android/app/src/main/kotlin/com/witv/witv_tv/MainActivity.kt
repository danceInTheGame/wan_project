package com.witv.witv_tv

import android.app.UiModeManager
import android.content.Context
import android.content.Intent
import android.content.pm.PackageInfo
import android.content.pm.PackageManager
import android.content.res.Configuration
import android.net.Uri
import android.os.Build
import android.os.Handler
import android.os.Looper
import android.provider.Settings
import android.security.keystore.KeyGenParameterSpec
import android.security.keystore.KeyProperties
import android.util.Base64
import androidx.core.content.FileProvider
import com.chaquo.python.Python
import com.chaquo.python.android.AndroidPlatform
import io.flutter.embedding.android.FlutterActivity
import io.flutter.embedding.engine.FlutterEngine
import io.flutter.plugin.common.MethodChannel
import java.io.File
import java.io.FileInputStream
import java.security.KeyStore
import java.security.MessageDigest
import java.util.concurrent.Executors
import javax.crypto.Cipher
import javax.crypto.KeyGenerator
import javax.crypto.SecretKey
import javax.crypto.spec.GCMParameterSpec

class MainActivity : FlutterActivity() {
    private val pythonChannelName = "com.witv.tv/python"
    private val systemChannelName = "com.witv.tv/system"
    private val executor = Executors.newCachedThreadPool()
    private val mainHandler = Handler(Looper.getMainLooper())

    override fun configureFlutterEngine(flutterEngine: FlutterEngine) {
        super.configureFlutterEngine(flutterEngine)

        MethodChannel(flutterEngine.dartExecutor.binaryMessenger, pythonChannelName)
            .setMethodCallHandler { call, result ->
                when (call.method) {
                    "ensureServerStarted" -> {
                        executor.execute {
                            try {
                                if (!Python.isStarted()) {
                                    Python.start(AndroidPlatform(applicationContext))
                                }
                                val py = Python.getInstance()
                                val bridge = py.getModule("witv_bridge")
                                val cachePath = applicationContext.cacheDir.absolutePath
                                val port = bridge.callAttr("start_server", cachePath).toInt()
                                mainHandler.post { result.success(port) }
                            } catch (e: Throwable) {
                                mainHandler.post {
                                    result.error(
                                        "PYTHON_BRIDGE_ERROR",
                                        e.message ?: e.toString(),
                                        null
                                    )
                                }
                            }
                        }
                    }
                    else -> result.notImplemented()
                }
            }

        MethodChannel(flutterEngine.dartExecutor.binaryMessenger, systemChannelName)
            .setMethodCallHandler { call, result ->
                when (call.method) {
                    "getAppInfo" -> {
                        try {
                            val pkgInfo = getCurrentPackageInfo()
                            val vCode = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.P) {
                                pkgInfo.longVersionCode
                            } else {
                                @Suppress("DEPRECATION")
                                pkgInfo.versionCode.toLong()
                            }
                            val tvProfile = detectTvPlatform()
                            result.success(
                                mapOf(
                                    "packageName" to packageName,
                                    "versionName" to (pkgInfo.versionName ?: "1.0.0"),
                                    "versionCode" to vCode,
                                    "updatesDir" to File(filesDir, "updates").apply { mkdirs() }.absolutePath,
                                    "canRequestPackageInstalls" to canInstallPackages(),
                                    "isTv" to tvProfile.first,
                                    "tvOs" to tvProfile.second
                                )
                            )
                        } catch (e: Throwable) {
                            result.error("APP_INFO_ERROR", e.message ?: e.toString(), null)
                        }
                    }
                    "sha256File" -> {
                        val path = call.argument<String>("path")
                        if (path.isNullOrBlank()) {
                            result.error("INVALID_ARGS", "path required", null)
                            return@setMethodCallHandler
                        }
                        executor.execute {
                            try {
                                val file = File(path)
                                val digest = MessageDigest.getInstance("SHA-256")
                                FileInputStream(file).use { fis ->
                                    val buf = ByteArray(16384)
                                    var read: Int
                                    while (fis.read(buf).also { read = it } != -1) {
                                        digest.update(buf, 0, read)
                                    }
                                }
                                val hex = digest.digest().joinToString("") { "%02x".format(it) }
                                mainHandler.post { result.success(hex) }
                            } catch (e: Throwable) {
                                mainHandler.post {
                                    result.error("HASH_ERROR", e.message ?: e.toString(), null)
                                }
                            }
                        }
                    }
                    "verifyApk" -> {
                        val path = call.argument<String>("path")
                        if (path.isNullOrBlank()) {
                            result.error("INVALID_ARGS", "path required", null)
                            return@setMethodCallHandler
                        }
                        executor.execute {
                            try {
                                val archiveInfo = getArchivePackageInfo(path, withSignatures = true)
                                if (archiveInfo == null) {
                                    mainHandler.post {
                                        result.success(mapOf("valid" to false))
                                    }
                                    return@execute
                                }
                                val vCode = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.P) {
                                    archiveInfo.longVersionCode
                                } else {
                                    @Suppress("DEPRECATION")
                                    archiveInfo.versionCode.toLong()
                                }
                                val installedCerts = extractCertDigests(
                                    getCurrentPackageInfo(withSignatures = true)
                                )
                                val archiveCerts = extractCertDigests(archiveInfo)
                                val certMatches = installedCerts.isNotEmpty() &&
                                    archiveCerts.isNotEmpty() &&
                                    installedCerts.any { it in archiveCerts }
                                val validPkg = archiveInfo.packageName == packageName && certMatches
                                mainHandler.post {
                                    result.success(
                                        mapOf(
                                            "valid" to validPkg,
                                            "packageName" to archiveInfo.packageName,
                                            "versionName" to (archiveInfo.versionName ?: ""),
                                            "versionCode" to vCode
                                        )
                                    )
                                }
                            } catch (e: Throwable) {
                                mainHandler.post {
                                    result.success(mapOf("valid" to false, "error" to (e.message ?: e.toString())))
                                }
                            }
                        }
                    }
                    "canRequestPackageInstalls" -> {
                        result.success(canInstallPackages())
                    }
                    "openInstallPermissionSettings" -> {
                        try {
                            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                                val intent = Intent(
                                    Settings.ACTION_MANAGE_UNKNOWN_APP_SOURCES,
                                    Uri.parse("package:$packageName")
                                ).apply {
                                    addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
                                }
                                startActivity(intent)
                            }
                            result.success(true)
                        } catch (e: Throwable) {
                            result.error("SETTINGS_ERROR", e.message ?: e.toString(), null)
                        }
                    }
                    "installApk" -> {
                        val path = call.argument<String>("path")
                        if (path.isNullOrBlank()) {
                            result.error("INVALID_ARGS", "path required", null)
                            return@setMethodCallHandler
                        }
                        try {
                            val file = File(path)
                            if (!file.exists() || file.length() <= 0L) {
                                result.success("MISSING_FILE")
                                return@setMethodCallHandler
                            }
                            if (!canInstallPackages()) {
                                result.success("NEED_PERMISSION")
                                return@setMethodCallHandler
                            }
                            val archive = getArchivePackageInfo(path, withSignatures = true)
                            val installedCerts = extractCertDigests(
                                getCurrentPackageInfo(withSignatures = true)
                            )
                            val archiveCerts = archive?.let { extractCertDigests(it) } ?: emptySet()
                            val certOk = installedCerts.isNotEmpty() &&
                                installedCerts.any { it in archiveCerts }
                            if (archive == null || archive.packageName != packageName || !certOk) {
                                result.success("INVALID_APK")
                                return@setMethodCallHandler
                            }
                            val apkUri = FileProvider.getUriForFile(
                                applicationContext,
                                "$packageName.fileprovider",
                                file
                            )
                            val installIntent = Intent(Intent.ACTION_VIEW).apply {
                                setDataAndType(apkUri, "application/vnd.android.package-archive")
                                addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
                                addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION)
                            }
                            startActivity(installIntent)
                            result.success("LAUNCHED")
                        } catch (e: Throwable) {
                            result.error("INSTALL_ERROR", e.message ?: e.toString(), null)
                        }
                    }
                    "saveSecretAccount" -> {
                        val key = call.argument<String>("key")
                        val value = call.argument<String>("value")
                        if (key.isNullOrBlank() || value == null) {
                            result.error("INVALID_ARGS", "key and value required", null)
                            return@setMethodCallHandler
                        }
                        try {
                            val encrypted = encryptWithKeystore(value)
                            getSharedPreferences("wan_vault", Context.MODE_PRIVATE)
                                .edit()
                                .putString(key, encrypted)
                                .apply()
                            result.success(true)
                        } catch (e: Throwable) {
                            result.error("VAULT_SAVE_ERROR", e.message ?: e.toString(), null)
                        }
                    }
                    "loadSecretAccount" -> {
                        val key = call.argument<String>("key")
                        if (key.isNullOrBlank()) {
                            result.error("INVALID_ARGS", "key required", null)
                            return@setMethodCallHandler
                        }
                        try {
                            val raw = getSharedPreferences("wan_vault", Context.MODE_PRIVATE)
                                .getString(key, null)
                            if (raw == null) {
                                result.success(null)
                            } else {
                                result.success(decryptWithKeystore(raw))
                            }
                        } catch (e: Throwable) {
                            result.error("VAULT_LOAD_ERROR", e.message ?: e.toString(), null)
                        }
                    }
                    else -> result.notImplemented()
                }
            }
    }

    private fun canInstallPackages(): Boolean {
        return Build.VERSION.SDK_INT < Build.VERSION_CODES.O ||
            packageManager.canRequestPackageInstalls()
    }

    private fun detectTvPlatform(): Pair<Boolean, String> {
        val uiModeManager = getSystemService(Context.UI_MODE_SERVICE) as? UiModeManager
        val isUiTv = uiModeManager?.currentModeType == Configuration.UI_MODE_TYPE_TELEVISION
        val hasLeanback = packageManager.hasSystemFeature(PackageManager.FEATURE_LEANBACK)
        val hasFireTv = packageManager.hasSystemFeature("amazon.hardware.fire_tv")
        val noTouch = !packageManager.hasSystemFeature(PackageManager.FEATURE_TOUCHSCREEN)
        val isAmazon = Build.MANUFACTURER.equals("Amazon", ignoreCase = true)
        val isTv = isUiTv || hasLeanback || hasFireTv || (isAmazon && noTouch)

        val tvOs = when {
            hasFireTv || (isAmazon && isTv) -> "fire_tv"
            isTv && isPackageInstalled("com.google.android.apps.tv.launcherx") -> "google_tv"
            isTv -> "android_tv"
            else -> "android_mobile"
        }
        return Pair(isTv, tvOs)
    }

    private fun isPackageInstalled(pkg: String): Boolean {
        return try {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
                packageManager.getPackageInfo(pkg, PackageManager.PackageInfoFlags.of(0))
            } else {
                @Suppress("DEPRECATION")
                packageManager.getPackageInfo(pkg, 0)
            }
            true
        } catch (_: Throwable) {
            false
        }
    }

    private fun getCurrentPackageInfo(withSignatures: Boolean = false): PackageInfo {
        val flags = if (withSignatures) {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.P) {
                PackageManager.GET_SIGNING_CERTIFICATES
            } else {
                @Suppress("DEPRECATION")
                PackageManager.GET_SIGNATURES
            }
        } else {
            0
        }
        return if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            packageManager.getPackageInfo(packageName, PackageManager.PackageInfoFlags.of(flags.toLong()))
        } else {
            @Suppress("DEPRECATION")
            packageManager.getPackageInfo(packageName, flags)
        }
    }

    private fun getArchivePackageInfo(path: String, withSignatures: Boolean = false): PackageInfo? {
        val flags = if (withSignatures) {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.P) {
                PackageManager.GET_SIGNING_CERTIFICATES
            } else {
                @Suppress("DEPRECATION")
                PackageManager.GET_SIGNATURES
            }
        } else {
            0
        }
        return if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            packageManager.getPackageArchiveInfo(path, PackageManager.PackageInfoFlags.of(flags.toLong()))
        } else {
            @Suppress("DEPRECATION")
            packageManager.getPackageArchiveInfo(path, flags)
        }
    }

    private fun extractCertDigests(info: PackageInfo): Set<String> {
        val sigs = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.P) {
            info.signingInfo?.apkContentsSigners
        } else {
            @Suppress("DEPRECATION")
            info.signatures
        }
        if (sigs.isNullOrEmpty()) return emptySet()
        val md = MessageDigest.getInstance("SHA-256")
        return sigs.map { sig ->
            md.reset()
            md.digest(sig.toByteArray()).joinToString("") { "%02x".format(it) }
        }.toSet()
    }

    private fun getOrCreateVaultKey(): SecretKey {
        val alias = "wan_account_aes_key"
        val keyStore = KeyStore.getInstance("AndroidKeyStore").apply { load(null) }
        val existing = keyStore.getKey(alias, null) as? SecretKey
        if (existing != null) return existing
        val keyGenerator = KeyGenerator.getInstance(
            KeyProperties.KEY_ALGORITHM_AES,
            "AndroidKeyStore"
        )
        keyGenerator.init(
            KeyGenParameterSpec.Builder(
                alias,
                KeyProperties.PURPOSE_ENCRYPT or KeyProperties.PURPOSE_DECRYPT
            )
                .setBlockModes(KeyProperties.BLOCK_MODE_GCM)
                .setEncryptionPaddings(KeyProperties.ENCRYPTION_PADDING_NONE)
                .setKeySize(256)
                .build()
        )
        return keyGenerator.generateKey()
    }

    private fun encryptWithKeystore(plaintext: String): String {
        val cipher = Cipher.getInstance("AES/GCM/NoPadding")
        cipher.init(Cipher.ENCRYPT_MODE, getOrCreateVaultKey())
        val ivB64 = Base64.encodeToString(cipher.iv, Base64.NO_WRAP)
        val ctB64 = Base64.encodeToString(
            cipher.doFinal(plaintext.toByteArray(Charsets.UTF_8)),
            Base64.NO_WRAP
        )
        return "$ivB64:$ctB64"
    }

    private fun decryptWithKeystore(payload: String): String {
        val parts = payload.split(":", limit = 2)
        if (parts.size != 2) throw IllegalArgumentException("Invalid vault payload")
        val iv = Base64.decode(parts[0], Base64.NO_WRAP)
        val ciphertext = Base64.decode(parts[1], Base64.NO_WRAP)
        val cipher = Cipher.getInstance("AES/GCM/NoPadding")
        cipher.init(Cipher.DECRYPT_MODE, getOrCreateVaultKey(), GCMParameterSpec(128, iv))
        return String(cipher.doFinal(ciphertext), Charsets.UTF_8)
    }

    override fun onDestroy() {
        executor.shutdownNow()
        super.onDestroy()
    }
}
