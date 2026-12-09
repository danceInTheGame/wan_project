/// Compte utilisateur minimal créé à la première ouverture de Wan.
class WanAccount {
  const WanAccount({
    required this.id,
    required this.phone,
    required this.createdAt,
    required this.appVersion,
  });

  final String id;
  final String phone;
  final String createdAt;
  final String appVersion;

  Map<String, dynamic> toJson() => <String, dynamic>{
        'id': id,
        'phone': phone,
        'created_at': createdAt,
        'app_version': appVersion,
      };

  factory WanAccount.fromJson(Map<String, dynamic> json) {
    return WanAccount(
      id: (json['id'] ?? '').toString(),
      phone: (json['phone'] ?? '').toString(),
      createdAt: (json['created_at'] ?? '').toString(),
      appVersion: (json['app_version'] ?? '').toString(),
    );
  }

  /// Sérialisation au format officiel Cloud Firestore REST API v1.
  Map<String, dynamic> toFirestoreDocument() {
    return <String, dynamic>{
      'fields': <String, dynamic>{
        'id': <String, String>{'stringValue': id},
        'phone': <String, String>{'stringValue': phone},
        'created_at': <String, String>{'stringValue': createdAt},
        'app_version': <String, String>{'stringValue': appVersion},
      },
    };
  }
}
