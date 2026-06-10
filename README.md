# Twitter US Airline Sentiment - Lambda Pipeline

Bu proje, Twitter US Airline Sentiment veri setini Docker üzerinde ayağa kaldırılan bir
big data yığınında işler. Aynı veriyi iki bağımsız yoldan geçirir: tüm veri seti üzerinde
tek seferlik toplulaştırma yapan bir **batch katmanı** ve tweet'leri canlı bir akış gibi
yeniden oynatıp olumsuz tweet'ler için anlık uyarı üreten bir **stream katmanı**. Mimari
yaklaşımı Lambda Architecture'dır; batch tarafı tutarlılık ve tam görünüm sağlar, stream
tarafı düşük gecikme verir.

## Neden bu mimari

- **Batch (Spark)**: 14.837 satırlık veri seti üzerinde havayolu bazında pozitif/negatif/
  nötr sayıları ve negatif oranı hesaplanır. Sonuç Parquet formatında HDFS'e yazılır.
  Parquet sütun tabanlıdır ve sonradan SQL ile sorgulamak için elverişlidir.
- **Stream (Kafka + Flink)**: Aynı CSV satır satır Kafka topic'ine üretilir (saniyede 10
  tweet). Flink job'u topic'i dinler, negatif sentiment için konsola uyarı basar ve tüm
  tweet'leri Avro olarak HDFS'e tarih bazında bölümlenmiş şekilde yazar. Avro satır
  tabanlıdır ve şema evrimini desteklediği için streaming yazımına uygundur.
- **Hive**: Aynı HDFS dosyaları üzerine external table tanımlanır; istenirse Spark/Flink
  çıktısı SQL ile sorgulanabilir.

Spark, Kafka ve Flink seçimi standart bir endüstri yığını oluşturur; her bileşen kendi
sorumluluğunu üstlenir ve birbirinden bağımsız ölçeklenebilir.

## Sistem bileşenleri

| Servis | İmaj | Görev | Port |
|--------|------|-------|------|
| namenode | bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8 | HDFS metadata | 9870, 9000 |
| datanode | bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8 | HDFS veri | 9864 |
| spark-master | bde2020/spark-master:3.3.0-hadoop3.3 | Batch koordinatörü | 8080, 7077 |
| spark-worker | bde2020/spark-worker:3.3.0-hadoop3.3 | Batch worker | 8081 |
| zookeeper | confluentinc/cp-zookeeper:7.4.0 | Kafka koordinasyonu | 2181 |
| kafka | confluentinc/cp-kafka:7.4.0 | Mesaj kuyruğu | 9092, 29092 |
| flink-jobmanager | flink:1.17.1-scala_2.12-java11 | Stream koordinatörü | 8082 |
| flink-taskmanager | flink:1.17.1-scala_2.12-java11 | Stream worker | - |
| hive-metastore-postgresql | bde2020/hive-metastore-postgresql:3.1.0 | Metastore DB | 5432 |
| hive-metastore | bde2020/hive:2.3.2-postgresql-metastore | Hive metastore | 9083 |
| hive-server | bde2020/hive:2.3.2-postgresql-metastore | HiveServer2 (JDBC) | 10000, 10002 |
| kafka-producer | local build | CSV'yi Kafka'ya basar | - |

Web arayüzleri: HDFS NameNode `http://localhost:9870`, Spark Master `http://localhost:8080`,
Flink Dashboard `http://localhost:8082`.

## Proje yapısı

```
baskadocker/
├── docker-compose.yaml              # Tüm servislerin orkestrasyonu
├── hadoop.env                       # Hadoop konfigürasyon değişkenleri
├── data/Tweets.csv                  # Kaynak veri seti (14.837 satır)
├── spark-jobs/
│   └── batch_sentiment_analysis.py  # Spark batch job
├── kafka-producer/
│   ├── Dockerfile                   # Python 3.9 + kafka-python
│   ├── producer.py                  # Full dataset producer (10 tweet/sn)
│   └── requirements.txt
├── flink-jobs/
│   ├── streaming_job.py             # PyFlink job (Kafka -> alert + Avro)
│   └── requirements.txt
└── hive-init/
    └── create_tables.sql            # Hive external table DDL'leri
```

## Veri akışı

```
                      data/Tweets.csv
                            |
            +---------------+----------------+
            |                                |
        BATCH                            STREAM
            |                                |
   HDFS /project/raw           Kafka topic "tweets_topic"
            |                                |
   spark-submit                      flink run -py
   batch_sentiment_analysis.py       streaming_job.py
            |                                |
   GroupBy(airline) +                +-------+--------+
   pozitif/negatif/nötr sayım        |                |
   negative_ratio hesabı       konsol ALERT     HDFS Avro sink
            |                  (negative          (tüm tweetler,
            v                   tweetler)          dt=YYYY-MM-DD ile
   HDFS /project/                                  bölümlenmiş)
   batch_results_parquet/
   (Parquet, snappy)
            |
   Hive batch_airline_sentiment  <-- aynı klasör üzerine external table
```

## Gereksinimler

- Docker Desktop 20.10+ ve Docker Compose
- En az 8 GB RAM (Docker Desktop'a en az 6 GB tanımlı olmalı), 20 GB disk
- Windows için PowerShell 5.1+

## Sıfırdan kurulum ve çalıştırma

Aşağıdaki komutlar `C:\Users\nebi\Desktop\baskadocker` dizininden çalıştırılır.

### 1. Stack'i tam sıfırlayıp ayağa kaldır

```powershell
cd C:\Users\nebi\Desktop\baskadocker

# Container ve volume'ları (HDFS, Hive metastore dahil) siler
docker-compose down -v

# Tüm servisleri arka planda başlatır
docker-compose up -d

# Servis durumlarını listele
docker-compose ps
```

`docker-compose up -d` sonrası tüm servislerin sağlıklı duruma geçmesi 60-90 saniye sürer.
Health check'leri sayesinde namenode, datanode ve kafka hazır olmadan bağımlı servisler
başlamaz.

### 2. HDFS dizinlerini hazırla ve CSV'yi yükle

```powershell
# Proje altındaki üç hedef dizini oluştur (varsa dokunmaz)
docker exec namenode hdfs dfs -mkdir -p /project/raw /project/streamed_tweets_avro /project/batch_results_parquet

# Yazma izni ver (Spark, Flink ve producer kullanıcıları farklı olabilir)
docker exec namenode hdfs dfs -chmod -R 777 /project

# Önceki stream çıktılarını temizle (idempotent başlangıç için)
docker exec namenode hdfs dfs -rm -r -f /project/streamed_tweets_avro
docker exec namenode hdfs dfs -mkdir -p /project/streamed_tweets_avro
docker exec namenode hdfs dfs -chmod -R 777 /project/streamed_tweets_avro

# Tweets.csv'yi HDFS'e koy. /data namenode'a ./data volume'u ile bağlanmıştır.
docker exec namenode hdfs dfs -put -f /data/Tweets.csv /project/raw/

# Kontrol
docker exec namenode hdfs dfs -ls /project
docker exec namenode hdfs dfs -ls /project/raw
```

`-put -f` mevcut dosyanın üzerine yazar; tekrarlı çalıştırmada hata vermez.
`-chmod 777` development içindir; production'da kısıtlanmalıdır.

### 3. Hive tablolarını oluştur

`hive-init/create_tables.sql` üç external table tanımlar: ham CSV, batch Parquet sonucu
ve stream Avro çıktısı.

```powershell
# HiveServer2 ayakta mı kontrol et
docker exec -it hive-server /opt/hive/bin/beeline -u "jdbc:hive2://localhost:10000" -e "SHOW DATABASES;"

# DDL dosyasını çalıştır
docker exec -i hive-server /opt/hive/bin/beeline -u "jdbc:hive2://localhost:10000" -f /hive-init/create_tables.sql

# Tabloların geldiğini doğrula
docker exec -i hive-server /opt/hive/bin/beeline -u "jdbc:hive2://localhost:10000" -e "USE twitter_project; SHOW TABLES;"
docker exec -i hive-server /opt/hive/bin/beeline -u "jdbc:hive2://localhost:10000" -e "USE twitter_project; SELECT * FROM tweets_raw_csv LIMIT 10;"
```

External table olduğu için Hive verinin kendisini yönetmez; sadece şema ve konum kaydı
tutar. Dosyaları HDFS'ten silersen tablo boşalır ama tanım kalır.

## Bölüm 1 - Spark batch işi

`spark-jobs/batch_sentiment_analysis.py` HDFS'teki Tweets.csv'yi okur, `airline` alanına
göre gruplar ve her havayolu için toplam, pozitif, negatif, nötr sayılarını ve
`negative_ratio` değerini hesaplar. Sonucu Parquet olarak HDFS'e yazar.

```powershell
# Batch job'u Spark cluster'a submit et
docker exec spark-master /spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --deploy-mode client `
  --driver-memory 2g `
  --executor-memory 2g `
  /app/batch_sentiment_analysis.py

# Çıktıyı doğrula
docker exec namenode hdfs dfs -ls /project/batch_results_parquet/

# Aynı veriyi Hive üzerinden SQL ile sorgula
docker exec -i hive-server /opt/hive/bin/beeline -u "jdbc:hive2://localhost:10000" -e "USE twitter_project; SELECT * FROM batch_airline_sentiment ORDER BY negative_ratio DESC;"
```

Komut parametreleri:
- `--master spark://spark-master:7077` Spark master'a bağlanır.
- `--deploy-mode client` driver'ı submit eden container içinde çalıştırır; logları
  doğrudan terminalde görürsün.
- `--driver-memory` / `--executor-memory` JVM heap boyutlarını ayarlar.
- `/app/batch_sentiment_analysis.py` script yolu (spark-master içine `./spark-jobs`
  volume'u ile bağlı).

Job ~30 saniyede tamamlanır. Çıktı klasöründe `_SUCCESS` bayrak dosyası ve
`part-*.snappy.parquet` dosyaları oluşur.

## Bölüm 2 - Kafka + Flink stream işi

Bu bölüm iki terminal gerektirir: biri producer için, diğeri Flink job submit için.

### 4. Kafka topic'ini sıfırla

Kafka mesajları tutar. Önceki testten kalan mesaj varsa Flink job'u yeniden başlattığında
hepsini tekrar okur. Temiz başlamak için:

```powershell
# Compose içindeki kafka-producer servisi auto-create yapmasın diye önce durdur
docker stop kafka-producer

# Topic'i sil
docker exec kafka kafka-topics --delete --topic tweets_topic --bootstrap-server localhost:9092

# Silmenin tamamlanmasını bekle
while (docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list | Select-String -Quiet "^tweets_topic$") { Start-Sleep -Seconds 2 }

# Tek partition'lı, replication 1 ile yeniden oluştur
docker exec kafka kafka-topics --create --topic tweets_topic --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

# Doğrulama: offset 0 dönerse topic boştur
docker exec kafka kafka-run-class kafka.tools.GetOffsetShell --broker-list localhost:9092 --topic tweets_topic --time -1
```

### 5. Flink ortamını hazırla

Resmi Flink imajı PyFlink çalıştırmak için gerekli Python, pip ve Kafka konnektör
JAR'ını içermez. Bunlar her iki Flink container'ına da kurulmalıdır.

```powershell
# JobManager
docker exec flink-jobmanager bash -lc "apt-get update -y && apt-get install -y python3 python3-pip curl python-is-python3"
docker exec flink-jobmanager bash -lc "pip3 install -r /opt/flink/usrlib/requirements.txt -q"
docker exec flink-jobmanager bash -lc "test -f /opt/flink/lib/flink-connector-kafka-1.17.1.jar || curl -L -o /opt/flink/lib/flink-connector-kafka-1.17.1.jar https://repo1.maven.org/maven2/org/apache/flink/flink-connector-kafka/1.17.1/flink-connector-kafka-1.17.1.jar"
docker exec flink-jobmanager bash -lc "test -f /opt/flink/lib/kafka-clients-3.4.0.jar || curl -L -o /opt/flink/lib/kafka-clients-3.4.0.jar https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.0/kafka-clients-3.4.0.jar"

# TaskManager (aynı kurulum)
docker exec flink-taskmanager bash -lc "apt-get update -y && apt-get install -y python3 python3-pip curl python-is-python3"
docker exec flink-taskmanager bash -lc "pip3 install -r /opt/flink/usrlib/requirements.txt -q"
docker exec flink-taskmanager bash -lc "test -f /opt/flink/lib/flink-connector-kafka-1.17.1.jar || curl -L -o /opt/flink/lib/flink-connector-kafka-1.17.1.jar https://repo1.maven.org/maven2/org/apache/flink/flink-connector-kafka/1.17.1/flink-connector-kafka-1.17.1.jar"
docker exec flink-taskmanager bash -lc "test -f /opt/flink/lib/kafka-clients-3.4.0.jar || curl -L -o /opt/flink/lib/kafka-clients-3.4.0.jar https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.0/kafka-clients-3.4.0.jar"

# Yeni JAR ve Python ortamının yüklenmesi için restart
docker-compose restart flink-jobmanager flink-taskmanager
```

JAR sürümleri Flink 1.17.1 ile uyumlu olacak şekilde sabit tutulmuştur.

### 6. Terminal 1 - Producer'ı başlat

Producer container'ı her çalıştırmada izole bir şekilde Tweets.csv'yi okur ve
`tweets_topic` topic'ine 0.1 saniyede bir tweet (~10 tweet/sn) basar.

```powershell
cd C:\Users\nebi\Desktop\baskadocker

# Producer imajını derle (Dockerfile değiştiyse veya ilk kurulumdaysan)
docker-compose build kafka-producer

# Producer'ı tek seferlik çalıştır (Ctrl+C ile durdurulabilir)
docker run --rm --network baskadocker_bigdata `
  -v "C:\Users\nebi\Desktop\baskadocker\data:/data" `
  -v "C:\Users\nebi\Desktop\baskadocker\kafka-producer:/app" `
  -w /app baskadocker-kafka-producer python -u /app/producer.py
```

Parametreler:
- `--rm` container çıkışta silinir.
- `--network baskadocker_bigdata` compose ağına bağlanır, böylece `kafka:29092`'ye
  ulaşabilir.
- `-v ...:/data` ve `-v ...:/app` host'tan veriyi ve script'i mount eder.
- `python -u` stdout buffer'lamayı kapatır, mesajlar anında akar.

Tam veri setini göndermek ~25 dakika sürer (14.837 / 10).

### 7. Terminal 2 - Flink job'u submit et

```powershell
docker exec flink-jobmanager /opt/flink/bin/flink run -py /opt/flink/usrlib/streaming_job.py
```

`flink run -py` PyFlink job'unu gerçek bir Flink job'u olarak cluster'a submit eder, bu
sayede `http://localhost:8082` üzerindeki Flink dashboard'unda "Running Jobs" altında
görünür.

Job iki çıktı üretir:
1. Negatif sentimentli her tweet için konsola uyarı satırı (TaskManager log'una düşer).
2. Her 50 tweet'te bir HDFS'e WebHDFS üzerinden Avro dosyası yazar; yol
   `/project/streamed_tweets_avro/dt=YYYY-MM-DD/tweets_HHMMSS.avro`.

WebHDFS kullanıldığı için Flink container'ına Hadoop client kurmaya gerek yoktur; sadece
`http://namenode:9870`'in container ağından erişilebilir olması yeterlidir.

Son batch (50'nin katı olmayan kalan tweet'ler) ancak job durdurulduğunda diske yazılır.
Producer bitince Flink terminalinde Ctrl+C ile job'u durdur; final batch otomatik flush
edilir.

### 8. Stream çıktısını doğrula

```powershell
# Negatif tweet uyarılarını anlık takip et
docker logs -f flink-taskmanager | Select-String "ALERT"

# HDFS'teki Avro dosyalarını listele
docker exec namenode hdfs dfs -ls -R /project/streamed_tweets_avro/

# Hive'a yeni partition'ları tanıt
docker exec -i hive-server /opt/hive/bin/beeline -u "jdbc:hive2://localhost:10000" -e "USE twitter_project; MSCK REPAIR TABLE tweets_stream_avro;"

# Avro içeriğini SQL ile oku
docker exec -i hive-server /opt/hive/bin/beeline -u "jdbc:hive2://localhost:10000" -e "USE twitter_project; SELECT * FROM tweets_stream_avro LIMIT 10;"
```

`MSCK REPAIR TABLE` external partition'lı tabloda yeni eklenen `dt=...` klasörlerini
Hive metastore'a kaydeder; bu adım atılmazsa Hive yeni partition'ları görmez.

## Beklenen sonuçlar

| Bileşen | Çıktı | Konum |
|---------|-------|-------|
| Batch işi | 6 havayolu için sentiment istatistikleri | `/project/batch_results_parquet/` |
| Batch örnek | US Airways %77.69 negative, Virgin America %35.91 negative | Hive `batch_airline_sentiment` |
| Stream alert | Negatif tweet başına bir konsol satırı | TaskManager log |
| Stream Avro | 50 tweet başına bir Avro dosyası | `/project/streamed_tweets_avro/dt=YYYY-MM-DD/` |
| Kafka mesaj | Producer ne kadar gönderdiyse o kadar offset | `tweets_topic` |

Tam veri seti için ~297 Avro dosyası (296 × 50 + 1 × 37 = 14.837) beklenir.

## Sorun giderme

### HDFS safe mode'da takılırsa

```powershell
docker exec namenode hdfs dfsadmin -safemode get
docker exec namenode hdfs dfsadmin -safemode leave
docker exec namenode hdfs dfsadmin -report
```

### Hive metastore "Version information not found"

Postgres volume'u bozulmuştur. Sadece metastore volume'unu sil:

```powershell
docker-compose down
docker volume rm baskadocker_hive_postgresql
docker-compose up -d
```

### Kafka bağlanılamıyor

```powershell
docker logs kafka --tail 50
docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092
docker-compose restart zookeeper kafka
```

### Spark HDFS'e yazarken Permission denied

```powershell
docker exec namenode hdfs dfs -chmod -R 777 /project
docker exec namenode hdfs dfs -chown -R root:supergroup /project
```

### Flink job HDFS'e yazmıyor

Önce TaskManager log'larına bak: `docker logs flink-taskmanager --tail 200`. En sık
sebepler: Kafka connector JAR eksik (Bölüm 5'i tekrar çalıştır), WebHDFS'e erişilemiyor,
veya henüz 50 tweet birikmediği için flush olmamış.

### Port çakışması

```powershell
netstat -ano | findstr :9870
taskkill /PID <PID> /F
```

Çakışan port'u kullanmak istemiyorsan `docker-compose.yaml` içinde port mapping'i değiştir
(örn. `9870:9870` yerine `19870:9870`) ve `docker-compose up -d` ile yeniden kalk.

## Stack'i durdurma

```powershell
# Container'ları durdur, volume'lar (yani HDFS verisi, Hive metastore) korunur
docker-compose down

# Volume'ları da sil (tam temizlik)
docker-compose down -v
```

## Notlar

- `baskadocker_bigdata` ağı compose tarafından otomatik oluşturulur. Manuel `docker run`
  komutlarında container'ın bu ağa katılması için `--network baskadocker_bigdata` zorunlu.
- `./data`, `./spark-jobs`, `./flink-jobs`, `./kafka-producer`, `./hive-init` klasörleri
  ilgili container'lara volume olarak bağlanır; host'taki değişiklik anında container içinde
  görünür, imaj yeniden derlemeye gerek yoktur (Python kodu için).
- Volume bağlama yolları `docker-compose.yaml` içindeki göreceli yollardır
  (`./data:/data` gibi); bu yüzden komutları her zaman proje kökünden çalıştır.
