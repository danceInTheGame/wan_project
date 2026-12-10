# Wan TV — application Android autonome

Application Flutter Android pour regarder les chaînes du catalogue Wan.
Tout est embarqué dans l’APK : aucun serveur PC, aucun backend externe.
Le moteur d’extraction Python embarqué (Chaquopy,
`android/app/src/main/python/wan_extract.py`) sert le catalogue et le proxy
HLS sur `127.0.0.1`, directement sur le téléphone.

L’interface n’affiche jamais la provenance des chaînes : seuls le nom, la
catégorie, le pays et le numéro de chaîne sont visibles.

## Compiler l’APK

```bash
cd /home/sah/witv_tv
/home/sah/flutter/bin/flutter pub get
/home/sah/flutter/bin/flutter build apk --release \
  --target-platform android-arm64
```

L’APK est généré dans `build/app/outputs/flutter-apk/app-release.apk`.
Aucun `--dart-define` n’est requis : l’application ne dépend d’aucun PC.

## Mises à jour automatiques via GitHub

L’application vérifie `danceInTheGame/wan_project` sur GitHub :

1. elle interroge la dernière release GitHub ;
2. si aucune release n’est disponible, elle lit
   `updates/manifest.json` sur la branche `main` ;
3. elle télécharge l’APK, vérifie sa taille, son SHA-256, son nom de package
   et sa signature, puis lance l’installateur Android.

Pour publier une nouvelle version :

```bash
cd /home/sah/witv_tv
# 1. Mettre à jour la version dans pubspec.yaml (ex: 1.0.5+6)
# 2. Mettre à jour updates/manifest.json (app_version)
# 3. Committer et pousser sur main
git add .
git commit -m "Wan 1.0.5"
git push origin main

# 4. Créer et pousser le tag : GitHub Actions construit l’APK et publie
#    la release avec l’asset stable wan-release-latest-arm64.apk
git tag "v1.0.5+6"
git push origin "v1.0.5+6"
```

Le workflow `.github/workflows/release.yml` ne construit que l’APK Android
arm64 et publie :

- `wan-release-latest-arm64.apk` (URL stable utilisée par le manifeste) ;
- `wan-v1.0.5+6-arm64.apk` (archive versionnée) ;
- `wan-release-latest-arm64.apk.sha256`.

L’APK de release est signé avec `android/app/wan-debug.keystore`, la même clé
que les versions précédentes, afin que les mises à jour s’installent par-dessus
l’application existante. Cette clé est adaptée à un déploiement de test, pas au
Play Store : pour une distribution publique, générez une vraie clé de release
et conservez-la hors du dépôt.
