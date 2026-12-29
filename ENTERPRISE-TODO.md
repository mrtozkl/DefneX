# DefneX kurumsal kullanım yol haritası

Öncelik sırası yukarıdan aşağıya ilerler. İşaretli maddelerde uygulama ve ilgili doğrulama tamamlanmıştır. P0 maddeleri kritik üretim öncesindeki önceliklerdir. P1 operasyonel olgunluğu, P2 ek kullanım senaryolarını kapsar.

## Kalan çalışmaların sırası

29 Aralık 2026 tarihinde 14 kabul maddesinin 13'ü için [yerel testler](docs/clean-install.md#local-enterprise-acceptance-tests) geçti. Kesintisiz yedi günlük koşu sürüyor. Aşağıdaki sıra önce erişim sınırlarını, ardından veri kaybı ve devralma risklerini ele alır. Kurumsal kabul için gereken koşullar son sütunda yer alır. İlgili görevler bu koşullar karşılanana kadar açık kalır.

| Sıra | Öncelik | Yerel doğrulama ve sonuç | Kurumsal kabul için gereken |
| --- | --- | --- | --- |
| 1 | P0 | **Panel ve worker erişimi geçti.** Minikube ve Calico'da varsayılan bağlantı engellendi. İzinli istemci girişe yönlendirildi ve oturumsuz API isteği 401 aldı. Yanlış etiket ve namespace ayrı ayrı engellendi. İki worker'ın Secret anahtarları ayrıldı. | Kurumun CNI, ingress, RBAC ve Secret politikalarıyla tekrarla. |
| 2 | P0 | **Yükseltme geçti.** Aynı Helm şablonuyla v0.1.0'dan `c996431` imajına geçildi. Şema 11'den 12'ye yükseldi. Özel CA ile harici PostgreSQL bağlantısı, PVC kimlikleri ve iki işin kaldığı yerden devamı doğrulandı. | Kurumun hazırlık kümesi, CA zinciri, depolama sınıfı ve sürüm paketleriyle tekrarla. |
| 3 | P0 | **MinIO erişimi geçti.** Güvenilmeyen sertifika ve yetkisiz erişim reddedildi. Koşullu PUT tekrarı 412 verdi, veri değişmedi. Geri yükleme hesabının yazma yetkisi yoktu. | Seçilen S3 veya MinIO hizmetinin gerçek erişim politikalarını doğrula. |
| 4 | P0 | **Nesne koruması geçti.** İki yedek nesnesi bir günlük COMPLIANCE kilidi altında silinemedi. Ayrı bir test sürümünde süre dolduktan sonra hukuki saklama kaldırılana kadar silme engellendi. | Gerçek saklama, imha ve istisna sürelerini kurumun politikasıyla eşleştir. |
| 5 | P0 | **Kurtarma geçti.** Birincil sunucu kaldırıldı. 25.000 test kaydı ve checkpoint 17 geri geldi. Yedek sonrası eklenen tek kayıt beklendiği gibi kayboldu. Son kurtarılan kayıt en çok 1,586 saniye önce yazılmıştı. Yeni sunucuda yazma 6,684 saniyede doğrulandı. | Tesis dışı depoda üretim hacmiyle RPO ve RTO ölç. |
| 6 | P0 | **SQL Server ve Oracle kaynakları geçti.** İki tablodaki işlem açıkken okuyucu kesildi. Hedef kısıt hatası iki yazmayı da geri aldı. Yeniden başlatınca satırlar birer kez ve aynı işlemde yazıldı. | Kuruma ait CDC ve LogMiner yetkileriyle tekrarla. Oracle redo geçmişini koru. |
| 7 | P0 | **Canlı DDL geçti.** Her iki hedefte çalışan worker bir sonraki paketi durdurdu. Eski katalog onayı reddedildi. Güncel onayla teslimat sürdü. | Kurumun DDL takvimi, eşzamanlı iş yükü ve rollerini kullan. |
| 8 | P0 | **Kafka geçti.** İki broker'da yalnızca Describe izniyle yazma reddedildi. Aynı okuyucu iki lider değişimi ve sunucu sertifikası yenilemesi boyunca üç kaydı aldı. | Gerçek kümede ACL, sertifika zinciri ve bağlantı devralmasını doğrula. |
| 9 | P1 | **Keycloak geçti.** Chrome'da parola ve TOTP ile giriş, hatalı kod, viewer yetkisi, rolü olmayan kullanıcı ve çıkış denendi. | Kurumsal sağlayıcı, rol atamaları ve MFA politikalarını sına. |
| 10 | P1 | **Vault geçti.** KV v2 politikasında kapsam dışı okuma ve yazma reddedildi. Belirteç ve parola değişiminde aynı worker 105 benzersiz kayıt yazdı. AWS ajanı yerel test servisiydi. | Gerçek Vault ve AWS IAM ile diğer bağlayıcıların canlı yenilemesini doğrula. |
| 11 | P1 | **SIEM geçti.** HTTPS imzası ve farklı anahtarın reddi doğrulandı. PostgreSQL geri yüklemesinden sonra aynı olay yeniden geldi, bağımsız alıcıda 19 benzersiz kayıt kaldı. | Kurumsal alıcıda saklama ve kesinti sonrası mutabakatı doğrula. |
| 12 | P1 | **Alarm akışı geçti.** Prometheus, Grafana, Alertmanager ve yerel webhook ile tetiklenme, düzelme, susturma ve tekrar teslim denendi. | SLA eşiklerini belirle, nöbetçi ekip ve yetkili bildirim kanalıyla tatbikat yap. |
| 13 | P1 | **Polaris kısmi teslimatı geçti.** İlk snapshot kaydedildi. İkinci tabloda 503 oluştu, kaynak checkpoint'i ilerlemedi. İlk kayıt DefneX ile S3'ten geri okundu. | Kurumun kaynak ve hedef matrisini ve harici Iceberg okuyucularını doğrula. |
| 14 | P1 | **Yedi günlük test sürüyor.** `40eb559` ile 29 Aralık 2026 saat 20.20'de başladı. Önceki denemenin süresi eklenmedi. | Yedi gün kesintisiz çalışma ve son yeniden başlatma sonucunu kaydet. |

Testler Docker Desktop üzerinde yürütüldü. Minikube profilinde Docker Desktop'ın sunmadığı `/sys/kernel/security` bağlaması Calico test pod'undan çıkarıldı. Ağ politikası gerçek bağlantı denemeleriyle doğrulandı. Bu değişiklik üretim şablonlarına uygulanmadı.

Yayımlanmış `v0.1.0` paketi zorunlu panel yetkilendirmesini içermez. Yeni kurulumlarda bu paketin panelini erişime açmayın.

## P0.1 • DefneX yönetim PostgreSQL'i

- [x] Kaynak ve hedeflerden bağımsız PostgreSQL için [Compose ve Helm tanımlarını](docs/metadata-deployment.md) hazırla. Kalıcı disk ve uygulamaya özel rol kullan.
- [x] Harici PostgreSQL seçeneği, varsayılan TLS doğrulaması ve sürümlü şema geçişlerini ekle. Veritabanına erişilemiyorsa dosyaya sessizce geçme.
- [x] UI ve CLI worker için ortak pipeline kaydı, çalışma geçmişi ve kalıcı checkpoint tut. Checkpoint kaydından önce kaynağa ACK gönderme.
- [x] Aynı işi eşzamanlı başlatmayı ve çalışan işin checkpoint'ini sıfırlamayı engelle. Kopan yönetim bağlantısında işi durdur.
- [x] Eski dosya kurulumlarını koru. Dosya checkpoint'ini doğrulayarak bir kez içe aktar. [Geçiş ve geri dönüş adımlarını](docs/management.md#migrate-file-checkpoints) belgele.
- [x] Gerçek PostgreSQL ile yeniden başlatma, eşzamanlı sahiplik, bozuk checkpoint ve bağlantı kaybını test et. CI'a zorunlu canlı test ekle.
- [x] Workspace, bağlantı referansları ve mapping sürümlerini merkezi depoya taşı. Sırları ayrı tut. Eşzamanlı düzenleme çakışmalarını reddet.
- [x] [Sürüm geçmişi ve geri alma](docs/metadata-operations.md) işlemlerini panel ve CLI'a ekle. Geri alırken mevcut checkpoint'i koru.
- [x] Panelin denetim kayıtlarını ve worker olaylarını PostgreSQL'de sakla. Yeniden başlatma sonrası erişimi doğrula.
- [x] [Geçici Kubernetes kümesinde yönetim PostgreSQL'ini Helm ile kur, yükselt ve geri al](docs/metadata-deployment.md#isolated-deployment-tests). Pod değişiminde kalıcı diskin kimliğini ve saklama politikasını doğrula.
- [x] [Harici PostgreSQL için TLS denetimini test et](docs/metadata-deployment.md#isolated-deployment-tests). Özel test CA'sı, yanlış sunucu adı, süresi bitmiş sertifika, eksik veya hatalı güven kökü, şifresiz sunucu ve geçerli sertifikaya dönüşü kapsa.
- [ ] Kurumun hazırlık kümesinde gerçek sürümler arasındaki yükseltmeyi UI ve worker'larla birlikte dene. Depolama ve ağ politikalarını, kurumun CA zincirini ve harici PostgreSQL erişimini doğrula.
- [x] Denetim kayıtları ve çalışma geçmişi için ayrı saklama süreleri, önizleme ve otomatik [PostgreSQL arşivleme](docs/metadata-operations.md#configure-log-retention) ekle. Worker olaylarını ve devralma zincirini koru.
- [x] Canlı ve arşiv tablolarının toplam boyutu, zamanlayıcı ve arşiv hataları için Prometheus metriklerini ve alarm kurallarını doğrula.
- [x] v2 → v6 yükseltmesini ve ayrı test veritabanında mantıksal yedekten geri yüklemeyi doğrula. Politika, saklama istisnaları, arşiv geçmişi ve checkpoint karşılaştırmasını CI'a ekle.
- [x] S3 uyumlu depoya gzip JSONL arşivi gönder. Geri okuma, SHA-256, kesintide tekrar deneme, panel ve Prometheus alarmını doğrula.
- [ ] Üretimde seçilen AWS S3 veya MinIO servisinde erişim yetkileri, TLS, koşullu yazma ve saklama kurallarını doğrula.
- [x] [PostgreSQL arşiv temizliği ve hukuki saklama istisnaları](docs/metadata-operations.md#clean-up-postgresql-archives-and-place-holds) ekle. Silmeden önce nesneyi ve kayıtları yeniden doğrula. Eşzamanlı saklama talebini, denetim kaydı hatasında geri almayı ve zamanlayıcıyı test et.
- [ ] S3 veya MinIO nesneleri ile yedeklerde saklama, kilitleme ve imha kurallarını kurumun politikasıyla eşleştir ve doğrula.
- [x] [Otomatik mantıksal PostgreSQL yedekleme ve geri yükleme](docs/metadata-backup.md) ekle. S3 uyumlu depoda parçaları doğrula, bozuk yedeği ve dolu hedefi reddet, ayrı ortamda checkpoint ve saklama istisnalarını kontrol et.
- [x] [Sürekli WAL arşivleme ve PITR](docs/metadata-resilience.md) için pgBackRest ekle. PostgreSQL 16 üzerinde yerel depodan ve TLS ile S3 uyumlu SeaweedFS üzerinden hedef zamanın iki tarafındaki kayıtları doğrula.
- [ ] Kurumun tesis dışı S3 veya MinIO deposunda üretim hacmiyle tatbikat yap. Kurtarılabilen son işlemi ve servisin tekrar yazmaya başladığı süreyi ölç (RPO/RTO).
- [x] [Üç düğümlü CloudNativePG yapılandırması](charts/defnex-postgres) ile otomatik devralmayı tanımla. Barman arşiv ayarlarını ve kaynak şemalarını denetle. Üç PostgreSQL sürecinde senkron yazımı ve betikle devralmayı test et.
- [x] [Yerel Kubernetes tatbikatında](docs/metadata-resilience.md#losing-a-database-and-worker-together) CloudNativePG'nin yeni birincili seçtiğini, durdurulan eski düğümün yazamadığını, son onaylı kaydı ve senkron yazımı doğrula. Üç PostgreSQL 16 örneği aynı Docker sunucusundaydı.
- [x] [Yedekleme ve kurtarma ekranı](docs/metadata-backup.md#backups-in-the-console) ekle. Yetki, doğrulama, ayrı boş hedef, kesintiye uğrayan istekler ve v5 yedeğinin v6 olarak açılmasını kontrol et.

## P0.2 • Veri bütünlüğü

- [x] PostgreSQL pgoutput TRUNCATE mesajında işi durdur ve önceki checkpoint'i koru.
- [x] İlk checkpoint öncesinde PostgreSQL slotunda biriken işlemleri aktar. Yanlış veya kayıp slotla devam etmeyi reddet. [Gerçek PostgreSQL testi](scripts/check-pg-transactions.py) ekle.
- [x] [PostgreSQL pgoutput → PostgreSQL işlem bütünlüğü](docs/recovery.md#preserve-postgresql-transactions) seçeneğini ekle. Hedefte geri almayı, yeniden başlatmayı, eksik COMMIT ve boyut sınırında durmayı test et.
- [x] PostgreSQL kaynak işlemlerini [sınırlı ve şifreli disk tamponundan](docs/transaction-recovery.md) tek hedef işlemiyle uygula. Kota aşımını, geçici dosya temizliğini ve hata durumunda geri almayı doğrula.
- [x] [İşlem modunu](docs/enterprise-controls.md#relational-transactions) PostgreSQL, SQL Server ve Oracle arasındaki ilişkisel aktarımlara genişlet. Oracle XID ve SQL Server commit LSN sınırlarını protokol testleriyle doğrula.
- [x] PostgreSQL kaynağından SQL Server 2022 Developer ve Oracle Free 23.9 hedeflerine çok tablolu işlem aktarımını, kısıt hatasında geri almayı ve yeniden başlatmayı yerel veritabanlarında doğrula.
- [ ] SQL Server ve Oracle kaynaklı çok tablolu CDC işlemlerini, açık işlem sırasında bağlantı kesintisini ve yeniden başlatmayı kurumun yetkileriyle doğrula.
- [x] PostgreSQL hedefindeki işlem kaydıyla commit sonrası checkpoint hatasında tekrar yazımı engelle. Tetikleyici sayısıyla ve değişen eşlemeyle kontrol et.
- [x] [Yazım öncesi kalıcı kayıt](docs/enterprise-controls.md#guard-cdc-deliveries) ile sonucu belirsiz CDC işlemlerinin otomatik tekrarını durdur. PostgreSQL ve MongoDB hedeflerinde checkpoint hatası, operatör kararı ve yeniden başlatmayı doğrula.
- [x] [MongoDB, SQL Server ve Oracle hedeflerinde işlem kaydı](docs/enterprise-controls.md#native-destination-receipts) tut. Checkpoint kaybolduğunda aynı yazımı atla, hedefteki daha yeni değeri koru ve sonraki işlemden devam et.
- [x] [Hedefe özgü tekrar ve kısmi yazım davranışlarını](docs/enterprise-controls.md#recover-a-partial-destination-write) yerel Kafka, Couchbase, S3 uyumlu SeaweedFS ve gerçek Apache Polaris ile doğrula. S3 yalnızca aynı anahtar ve aynı içerikteki tekrarı kabul eder. Belirsiz yazımları otomatik onaylama.
- [x] PostgreSQL işlem modunda anahtar değişimi, pgoutput ilişki şeması, satır genişliği ve desteklenmeyen OID için güvenli durma kontrolleri ekle. Hedefte tutulan şema özetini yeniden başlatma sonrasında doğrula.
- [x] [Kaynak ve hedef kataloglarını](docs/enterprise-controls.md#guard-schema-changes) PostgreSQL, SQL Server ve Oracle için CDC yazımı öncesinde karşılaştır. PostgreSQL üzerinde sütun, kısıt, tetikleyici ve eski onay reddini doğrula.
- [x] SQL Server ve Oracle hedeflerinde sütun uzunluğu değişikliğini, durdurmayı ve incelenen katalogla yeniden başlatmayı doğrula.
- [ ] SQL Server ve Oracle katalog kontrollerini kurumun yetkileriyle ve eşzamanlı DDL altında sına.
- [x] [Şifreli DLQ](docs/transaction-recovery.md#encrypted-dead-letter-queue) için veri içermeyen özet, sıralı tekrar oynatma, belirsiz işlemlerin uzlaştırılması ve yalnızca uygulanmış kayıtların süreye bağlı temizliğini ekle.
- [x] [Eski DLQ dosyalarını taşı ve anahtarları yenile](docs/transaction-recovery.md#import-jsonl-and-rotate-keys). Eksik veya sırasız kaydı reddet, yeni kuyruğu doğrula ve önceki kopyayı koru.
- [x] Durdurulmuş PostgreSQL → PostgreSQL işlerinde satır sayılarını, desteklenen tek tamsayı anahtarlarda anahtar kümelerini karşılaştır. Eşit sayıda farklı kayıtları test et.
- [x] [PostgreSQL içerik karşılaştırması](docs/enterprise-controls.md#compare-mapped-content) ile bileşik anahtarları, sütun eşlemelerini ve metin maskelemesini kontrol et. Eksik, fazla ve farklı kayıt sayılarını raporla. İşlem kaydı etkinse slot ve commit LSN değerlerini checkpoint ile karşılaştır.
- [x] [PostgreSQL canlı karşılaştırma ve geçmiş görüntü kontrolü](docs/enterprise-controls.md#online-postgresql-comparison) ekle. Worker çalışırken dışa aktarılmış görüntüleri ve hedef işlem konumunu kontrol et. Türleri ve NULL maskelemesini genişlet.
- [x] [PostgreSQL kaynak görüntüsünün commit LSN ile eşleşmesini](docs/enterprise-controls.md#verify-a-recent-source-snapshot) pg_walinspect ile doğrula. Yakın tarihli ve çakışmasız bir işlemi kabul et, daha geç alınmış görüntüyü reddet.

## P0.3 • Güvenlik ve servis sürekliliği

- [x] Kafka kaynak ve hedefte TLS, özel CA ve istemci sertifikası ayarlarını uygula. TLS olmadan SASL/PLAIN kullanımını reddet.
- [x] İki yerel Kafka 3.9.1 broker'ında mTLS ve SASL/PLAIN ile yazmayı, sertifikasız ve hatalı parolalı bağlantıların reddini, lider değişimini ve sunucu ile istemci sertifikaları yenilendikten sonra yeni bağlantıyla teslimatı [temiz kurulumda doğrula](docs/clean-install.md).
- [ ] Kurumun çok broker'lı Kafka kümesinde yetkileri ve sunucu sertifikası değişimi sırasında yeniden bağlantıyı doğrula.
- [x] Dosya ve yönetim PostgreSQL modlarında panel için kimlik doğrulamayı ve açık yetki atamasını zorunlu kıl. Oturumsuz erişimi, yetkisiz hesapları ve iptal edilen oturumları test et.
- [x] Varsayılan panel adresini 127.0.0.1 ile sınırla. Helm ve Kubernetes dışa aktarımında worker sırlarını bağlantı bazında seç. Helm panelinde [gelen ağ trafiğini](docs/metadata-deployment.md#control-plane-network-access) varsayılan olarak kapat ve Secret anahtarlarını tek tek bağla.
- [ ] Kurumun dağıtımında panel için ağ sınırlarını ve her worker'ın yalnızca gerekli sırlara eriştiğini doğrula.
- [x] Worker readiness kontrolünü açık kaynak akışına, UI readiness kontrolünü yapılandırılmış yönetim veritabanına bağla.
- [x] [Linux üzerinde yük altında SIGTERM](docs/clean-install.md) gönder. Açık hedef işleminin atomik kaldığını, düzgün kapanışı ve yeniden başlatmayı doğrula.
- [x] Worker heartbeat kaydı tut. Her hedef yazma denemesinden önce PostgreSQL oturum kilidini doğrula.
- [x] Sürekli işler için isteğe bağlı yedek worker ekle. Oturum kaybında checkpoint üzerinden devralmayı iki ayrı süreçle doğrula.
- [x] [PostgreSQL hedefinde fencing](docs/enterprise-controls.md#fence-worker-writes) uygula. Devralma sırasında açık kalan eski yazımın geri alındığını gerçek PostgreSQL üzerinde doğrula.
- [x] [Yönetim bağlantısı kesildiğinde](scripts/check-clean-install.py) bekleyen yazım çözülene kadar devralmayı engelle. Eski worker çalışırken ikinci worker’ın reddini ve altı tekil yazımı doğrula.
- [x] [Geçici Kubernetes kümesinde](scripts/check-metadata-kind.py) birincil worker'ı SIGKILL ile sonlandır. Yedek Pod'un yeni sahiplik numarası ve mevcut checkpoint ile devralmasını, iki kaydın birer kez yazılmasını doğrula.
- [x] MongoDB, SQL Server ve Oracle hedeflerinde yeni sahiplik numarasına geçildikten sonra önceki worker'ın yazımını reddet.
- [x] Dört düğümlü kind kümesinde aktif worker ile yönetim PostgreSQL birincilinin aynı anda kaybını sına. 0.1.0'da yedek yeniden başlatıldı. Düzeltmeyle yedek Pod yeniden başlamadan devraldı, iki kayıt birer kez yazıldı. Kopma sırasında istenen durdurma da uygulandı.
- [x] [Yönetim PostgreSQL sunucusu kaybını](docs/metadata-backup.md#rehearse-loss-of-the-management-server) iki ayrı Docker veritabanıyla sına. S3 uyumlu depodaki yedekten checkpoint ve yönetişim kurallarını geri getir. Yedek sonrası kaybı ve ilk doğrulanmış yazmaya kadar geçen süreyi ölç.

## P1 • Operasyon ve yönetişim

- [x] [Artımlı ve zamanlanmış mutabakat, raporlama ve onaylı veri onarımı](docs/pipeline-operations.md#incremental-reconciliation) ekle. Durdurulmuş PostgreSQL işinde eksik ve değişen kayıtları, işlem geri almayı, eski ve tekrarlanmış onayları test et. Hedefe özgü satırları koru.
- [x] [OIDC/SSO ve sağlayıcıda zorunlu MFA](docs/enterprise-controls.md#oidc-sign-in-with-mandatory-mfa) desteği ekle. Yerel HTTPS sağlayıcısıyla özel CA, rol, MFA, imza, tarayıcıya bağlı tek kullanımlık giriş ve çıkış kontrollerini gerçek panelde doğrula.
- [ ] Kurumsal kimlik sağlayıcıyla uçtan uca giriş testi yap.
- [x] [Merkezi oturum iptalini](docs/console-security.md#session-revocation) ekle. Oturum ve kullanıcı bazlı iptali, çıkıştan sonra kopyalanmış belirtecin reddini ve geri yüklenen yedeklerde oturumların kapalı kalmasını doğrula.
- [x] [Giriş denemesi sınırlarını, IP ve ağ politikalarını](docs/console-security.md#login-and-network-policies) uygula. Kullanıcı ve IP sayaçlarını PostgreSQL üzerinde paylaş. Güvenilir proxy zincirlerini doğrula.
- [x] [Organizasyon, proje ve pipeline kapsamlarını](docs/console-security.md#organization-project-and-pipeline-scopes) panel ve API üzerinde uygula. Liste filtrelerini ve kapsam dışı doğrudan erişim reddini test et.
- [x] Yönetilen işlerde [Vault KV v2 ve AWS Secrets Manager](docs/console-security.md#external-secrets-for-managed-workspaces) desteği ekle. Yeni bağlantılarda parola ve erişim belirteci değişimini yerel servislerle test et.
- [x] [Çalışan worker için PostgreSQL kaynak ve hedef parolalarını yenile](docs/console-security.md#live-postgresql-password-rotation). Geçici PostgreSQL ve yerel Vault/AWS test servisleriyle hatalı parola, erişim reddi, devam eden işlem, checkpoint ve tekil yazım kontrollerini doğrula.
- [x] [Bağlayıcı kimlik bilgilerini yenile](docs/console-security.md#managed-connector-refresh) ve yönetim parolasını yeni bağlantıda dosyadan oku. PostgreSQL ve MongoDB için hem kaynak hem hedef bağlantısında canlı yenilemeyi doğrula.
- [ ] Kurumsal Vault ile AWS erişim politikalarını ve diğer bağlayıcılarda canlı yenilemeyi üretime benzer kimliklerle doğrula.
- [x] Panel, CLI ve worker olaylarını [merkezi denetim kuyruğuna](docs/siem.md) al. PostgreSQL değişiklik koruması, SHA-256 zinciri ve HMAC imzalı HTTPS aktarımını yerel alıcıyla doğrula. Yeniden deneme, arşivleme ve yedekten dönüşü test et.
- [ ] Kurumsal SIEM alıcısında imza denetimini, tekrarlı olayların ayıklanmasını, bağımsız saklamayı ve felaket kurtarma sonrası mutabakatı doğrula.
- [x] [Gecikme, checkpoint yaşı, kuyruk doluluğu, aktarım hızı, yeniden deneme ve son yazma zamanını ölç](docs/observability.md#metrics-and-opentelemetry). PostgreSQL üzerinde gecikmeyi ve parola değişimi sonrası ilerlemeyi doğrula.
- [x] [Grafana panoları ve OpenTelemetry Collector ile metrik aktarımı ekle](docs/observability.md#run-the-local-stack). İki panonun sorgularını geçici Docker ortamında çalıştır.
- [x] [SLA takibi, alarm geçmişi ve susturma desteği ekle](docs/observability.md#availability-and-incidents). Webhook ve SMTP yapılandırmalarını doğrula. Yerel webhook ile alarm, kapanış ve susturma akışlarını test et.
- [ ] Kurumun SLA hedeflerini ve eşiklerini tanımla. Gerçek bildirim kanallarında teslimatı ve nöbetçi ekibin müdahale akışını doğrula.
- [x] Panelde worker durumunu, çalışma geçmişini ve logları göster. Çalışma kimliğiyle uzaktan durdurmayı ve eski kimliklerin reddini doğrula.
- [x] [İş zamanlama ve şema değişimi ekranlarını](docs/pipeline-operations.md) yönetim PostgreSQL'ine bağla. Aynı işin eşzamanlı sahiplenilmesini, zamanlanmış gerçek worker başlatmayı, katalog farklarını ve eski sürümle kaydetme reddini doğrula.
- [x] [PostgreSQL → PostgreSQL ilk kopyasını](docs/pipeline-operations.md#resumable-postgresql-copy) tutarlı görüntüden şifreli parçalara ayır. Hedef yazımı sırasında kesintiden sonra kaldığı yerden devamı, üç paralel bağlantıyı ve CDC geçişini doğrula.
- [x] [Kafka partition'larını worker'lara dağıt](docs/pipeline-operations.md#kafka-workers) ve pipeline başına olay hızı sınırı koy. Gerçek yerel broker üzerinde iki worker, üç partition ve checkpoint uyumluluğunu doğrula.
- [x] PostgreSQL hedefine parçalı ilk aktarımı Oracle, SQL Server, MongoDB, Couchbase ve Kafka kaynaklarına genişlet. Oracle ve MongoDB'de paralel yazımı, Couchbase ve Kafka'da sıralı aktarımı doğrula.
- [x] [SQL Server 2022 Developer → PostgreSQL parçalı aktarımını](scripts/check-clean-install.py) temiz kurulumda doğrula. İlk parçadan sonra kaynak değişikliğini reddet, aynı kaynaktan devam et ve sonradan eklenen satırı ilk kopyanın dışında tut.
- [x] [Kafka işlerini çalışan süreçler arasında yeniden dağıt](docs/pipeline-operations.md#dynamic-worker-pool). Üç partition, ikinci sürecin katılımı, ani süreç kaybı ve kayıt aktarımını doğrula.
- [x] [Temiz kurulum](docs/clean-install.md), checkpoint diskinin dolması, ağ kesintisi ve ani kapanmadan sonra veri bütünlüğünü doğrula.
- [x] PostgreSQL yük testinin 72 saatlik eşiğini doğrula. 25 Aralık 2026'da başlayan yerel testte 72 saatte 5.184.100 güncelleme doğrulandı.
- [ ] [Kesintisiz 7 günlük testi](docs/clean-install.md#extended-postgresql-run) ve son yeniden başlatma kontrolünü tamamla. İlk denemenin son ilerleme kaydı 6.783.100 güncellemeydi. Docker Desktop kapanınca test kesildi. Önceki süreyi yeni denemeye ekleme.
- [ ] Üretimde kullanılan diğer kaynak ve hedef çiftlerinin canlı test matrisini tamamla. Iceberg kullanılıyorsa gerçek Polaris kataloğunda kısmi teslimatı ve mutabakatı sına.
- [x] [Bağımlılık ve imaj taraması, CycloneDX SBOM ve Cosign ile imzalı sürüm paketlerini](docs/release-security.md) CI'a ekle.
- [x] [v0.1.0](https://github.com/mrtozkl/DefneX/releases/tag/v0.1.0) için [GitHub OIDC imzasını](https://github.com/mrtozkl/DefneX/actions/runs/52576596764) bağımsız Cosign doğrulamasıyla kontrol et. İmzalı dört özeti, yayımlanan altı dosyayı ve Docker imajının sürümünü doğrula.

## P2 • Genişletmeler

- [x] [Uyarlanabilir batch boyutu, çift yönlü aktarım, çakışma çözümü ve döngü önlemeyi değerlendir](docs/pipeline-operations.md#batch-sizing-and-bidirectional-replication).
- [x] [Kayıtlı eşlemelerin veri soy ağacını, ada göre hassas alan keşfini, merkezi maskeleme kurallarını ve sürüm geri alma ile checkpoint sıfırlamada çift onayı ekle](docs/enterprise-controls.md#central-masking-and-dual-approval).
