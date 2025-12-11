# MQTT 3-Axis Data Processor

BLE Gateway'lerden gelen raw data'yı işleyip X,Y,Z eksen değerlerini hesaplayan Python ara servisi.

## Özellikler

- MQTT'den BLE gateway verilerini dinler
- Raw data'dan X,Y,Z eksen değerlerini hesaplar
- İşlenen verileri başka bir MQTT topic'ine yayınlar
- Scala kodundan çevrilen 3-axis hesaplama algoritması
- Environment variable ile konfigürasyon desteği

## Kurulum

1. Gerekli paketleri yükleyin:
```bash
pip install -r requirements.txt
```

**Not:** `.env` dosyası desteği için `python-dotenv` paketi otomatik olarak yüklenir.

2. Environment variable'ları ayarlayın (opsiyonel):

**Seçenek 1: .env dosyası oluşturun**
```bash
# Template dosyasını kopyalayın
cp env_template.txt .env

# Veya manuel olarak oluşturun
cat > .env << 'EOF'
# MQTT Input Settings
INPUT_MQTT_HOST=navbea.com
INPUT_MQTT_PORT=1883
INPUT_MQTT_TOPIC_PATTERN=navbea/gw/kg01/+

# MQTT Output Settings
OUTPUT_MQTT_HOST=navbea.com
OUTPUT_MQTT_PORT=1883
OUTPUT_MQTT_TOPIC=processed/3axis/data

# MQTT Authentication (Optional)
# Input MQTT Authentication
INPUT_MQTT_USERNAME=
INPUT_MQTT_PASSWORD=

# Output MQTT Authentication
OUTPUT_MQTT_USERNAME=
OUTPUT_MQTT_PASSWORD=

# Performance Settings
MAX_WORKERS=20
QUEUE_SIZE=10000
BATCH_SIZE=100

# Logging Settings
LOG_LEVEL=INFO
EOF
```

**Seçenek 2: Environment variables export edin**
```bash
export INPUT_MQTT_HOST="navbea.com"
export INPUT_MQTT_PORT="1883"
export INPUT_MQTT_TOPIC_PATTERN="navbea/gw/kg01/+"
export OUTPUT_MQTT_HOST="navbea.com"
export OUTPUT_MQTT_PORT="1883"
export OUTPUT_MQTT_TOPIC="processed/3axis/data"
export INPUT_MQTT_USERNAME="input_username"
export INPUT_MQTT_PASSWORD="input_password"
export OUTPUT_MQTT_USERNAME="output_username"
export OUTPUT_MQTT_PASSWORD="output_password"
export MAX_WORKERS="20"
export QUEUE_SIZE="10000"
export BATCH_SIZE="100"
```

## Kullanım

### Standart Kullanım
```bash
python mqtt_3axis_processor.py
```

### Docker ile Kullanım
```bash
# Tüm servisleri başlat
docker-compose up -d

# Sadece processor'ı başlat
docker-compose up mqtt-processor

# Performance test çalıştır
docker-compose --profile test up performance-test
```

### Yüksek Performans Ayarları
```bash
# Environment variables ile optimize et
export MAX_WORKERS=50
export QUEUE_SIZE=20000
export BATCH_SIZE=200
python mqtt_3axis_processor.py
```

## Veri Formatı

### Giriş Verisi (Input)
```json
{
  "msg": "advData",
  "gmac": "4CA38FACA804",
  "obj": [
    {
      "type": 64,
      "dmac": "D149AF439669",
      "rssi": -68,
      "time": "2025-10-09 20:29:19.932",
      "data1": "181600EA00000050FFD0FF2803D4013D00005DD149AF439669020A00"
    }
  ]
}
```

### Çıkış Verisi (Output) - Toplu Array Format
```json
{
  "timestamp": "2025-10-09 20:29:19.932",
  "count": 3,
  "devices": [
    {
      "gmac": "4CA38FACA804",
      "dmac": "D149AF439669",
      "rssi": -68,
      "timestamp": "2025-10-09 20:29:19.932",
      "battery": 93,
      "axis": {
        "x": 1280,
        "y": -48,
        "z": 808
      },
      "gateway_mac_suffix": "A804",
      "source_topic": "navbea/gw/kg01/A804"
    },
    {
      "gmac": "4CA38FACA805",
      "dmac": "D149AF439670",
      "rssi": -65,
      "timestamp": "2025-10-09 20:29:19.933",
      "battery": 87,
      "axis": {
        "x": 1200,
        "y": -30,
        "z": 750
      },
      "gateway_mac_suffix": "A805",
      "source_topic": "navbea/gw/kg01/A805"
    }
  ]
}
```

## Konfigürasyon

Servis aşağıdaki environment variable'ları destekler:

- `INPUT_MQTT_HOST`: Giriş MQTT host (varsayılan: localhost)
- `INPUT_MQTT_PORT`: Giriş MQTT port (varsayılan: 1883)
- `INPUT_MQTT_TOPIC_PATTERN`: Dinlenecek topic pattern (varsayılan: navbea/gw/kg01/+)
- `OUTPUT_MQTT_HOST`: Çıkış MQTT host (varsayılan: localhost)
- `OUTPUT_MQTT_PORT`: Çıkış MQTT port (varsayılan: 1883)
- `OUTPUT_MQTT_TOPIC`: Yayınlanacak topic (varsayılan: processed/3axis/data)
- `INPUT_MQTT_USERNAME`: Input MQTT kullanıcı adı (opsiyonel)
- `INPUT_MQTT_PASSWORD`: Input MQTT şifresi (opsiyonel)
- `OUTPUT_MQTT_USERNAME`: Output MQTT kullanıcı adı (opsiyonel)
- `OUTPUT_MQTT_PASSWORD`: Output MQTT şifresi (opsiyonel)
- `MAX_WORKERS`: Worker thread sayısı (varsayılan: 20)
- `QUEUE_SIZE`: Queue boyutu (varsayılan: 10000)
- `BATCH_SIZE`: Batch boyutu (varsayılan: 100)
- `BATCH_INTERVAL`: Batch gönderme aralığı saniye (varsayılan: 1.0)
- `ENABLE_DMAC_FILTER`: DMAC filtreleme aktif/pasif (varsayılan: true)
- `MAX_FILTERED_DEVICES`: Maksimum filtrelenebilir cihaz sayısı (varsayılan: 5)
- `INITIAL_DMAC_LIST`: Başlangıç DMAC listesi (virgülle ayrılmış)
- `ENABLE_GATEWAY_FILTER`: Gateway filtreleme aktif/pasif (varsayılan: false)
- `MAX_FILTERED_GATEWAYS`: Maksimum filtrelenebilir gateway sayısı (varsayılan: 10)
- `INITIAL_GATEWAY_LIST`: Başlangıç Gateway listesi (virgülle ayrılmış)
- `ENABLE_DATASET_COLLECTION`: Dataset toplama aktif/pasif (varsayılan: false)
- `DATASET_OUTPUT_DIR`: Dataset dosyalarının kaydedileceği dizin (varsayılan: datasets)
- `DATASET_MAX_FILE_SIZE_MB`: Maksimum dosya boyutu MB (varsayılan: 100)

## Raw Data Parsing

Servis, BLE cihazlarından gelen raw data'yı aşağıdaki pattern ile parse eder:

```
181600EA00[0-9A-F]{6}([0-9A-F]{4})([0-9A-F]{4})([0-9A-F]{4})[0-9A-F]{6}([0-9A-F]{4})[0-9A-F]{18}
```

- İlk 4 hex: X ekseni değeri
- İkinci 4 hex: Y ekseni değeri  
- Üçüncü 4 hex: Z ekseni değeri
- Son 4 hex: Batarya yüzdesi

## 3-Axis Hesaplama

Scala kodundan çevrilen algoritma:

1. Hex değerleri integer'a çevir
2. Threshold kontrolü (0x8000)
3. Bit shift işlemi (>> 4)
4. İki's complement düzeltmesi
5. Scale faktörü uygulama
6. Device ID 23 için özel dönüşüm (mg'ye çevirme)

## Test Araçları

### MQTT Bağlantı Testi
```bash
python test_mqtt_connection.py
```

### DMAC Filter Yönetimi
```bash
python dmac_manager.py
```

### Performance Test
```bash
python performance_test.py
```

Test seçenekleri:
- MQTT Bağlantı Testi: Bağlantı sorunlarını tespit et
- DMAC Filter Yönetimi: Dinamik DMAC filtreleme
- Performance Test: 100 gateway, 10 cihaz/gateway
- Stress Test: Farklı yük seviyeleri
- Processor Test: Processor'ı test et

## Loglama

Servis detaylı loglama yapar:
- MQTT bağlantı durumu
- Performance istatistikleri (30 saniyede bir)
- Parse edilen veriler
- Hesaplanan X,Y,Z değerleri
- Hata mesajları
- Thread bilgileri

## 🔍 DMAC Filtreleme Sistemi

### DMAC Filtreleme
- **Aktif/Pasif**: `ENABLE_DMAC_FILTER` ile kontrol edilir
- **Maksimum Cihaz**: `MAX_FILTERED_DEVICES` ile sınırlanır (varsayılan: 5)
- **Yönetim**: .env dosyası ile başlangıç ayarları

### Gateway Filtreleme
- **Aktif/Pasif**: `ENABLE_GATEWAY_FILTER` ile kontrol edilir
- **Maksimum Gateway**: `MAX_FILTERED_GATEWAYS` ile sınırlanır (varsayılan: 10)
- **Yönetim**: .env dosyası ile başlangıç ayarları

### Filtre Yönetimi

**DMAC Filtreleme:**
```bash
# .env dosyasında
INITIAL_DMAC_LIST=D149AF439669,D149AF439670,D149AF439671

# Uygulamayı başlat
python mqtt_3axis_processor.py
```

**Gateway Filtreleme:**
```bash
# .env dosyasında
ENABLE_GATEWAY_FILTER=true
INITIAL_GATEWAY_LIST=A810,A811,A812

# Uygulamayı başlat
python mqtt_3axis_processor.py
```

**Örnek Kullanım:**
- `A810` gateway'i → `navbea/gw/kg01/A810` topic'inden gelen veriler işlenir
- `A811` gateway'i → `navbea/gw/kg01/A811` topic'inden gelen veriler işlenir
- Diğer gateway'ler → Filtrelenir, işlenmez

## 📁 Dataset Collection Sistemi

### **JSONL Format Dataset**
Parse edilen BLE verileri JSONL formatında dataset olarak toplanır:

```json
{"date": "2025-01-09 10:30:45.123", "ble_mac": "D149AF439669", "x": 100, "y": 200, "z": 300}
{"date": "2025-01-09 10:30:45.456", "ble_mac": "D149AF439670", "x": 150, "y": 250, "z": 350}
```

### **Özellikler:**
- ✅ **JSONL Format**: Her satırda bir BLE cihazının verisi
- ✅ **Otomatik Dosya Rotasyonu**: Dosya boyutu sınırına göre yeni dosya oluşturur
- ✅ **Thread-Safe**: Çoklu thread ortamında güvenli
- ✅ **Performans Optimizasyonu**: Queue tabanlı asenkron yazma
- ✅ **Sıkıştırma Desteği**: Gzip sıkıştırma (opsiyonel)

### **Kullanım:**
```bash
# .env dosyasında dataset collection'ı aktif et
ENABLE_DATASET_COLLECTION=true
DATASET_OUTPUT_DIR=datasets
DATASET_MAX_FILE_SIZE_MB=100

# Uygulamayı başlat
python mqtt_3axis_processor.py
```

### **Test:**
```bash
# Dataset collection sistemini test et
python test_dataset_collection.py
```


## 📊 Veri Akışı

1. **Input:** BLE Gateway → MQTT Topic Pattern (`navbea/gw/kg01/+`)
   - Dinamik topic'ler: `navbea/gw/kg01/A804`, `navbea/gw/kg01/B123`, vb.
   - Her gateway'in MAC son 4 hanesi topic'te yer alır
2. **Filtreleme:** 
   - Gateway filtreleme → Sadece filtrelenmiş gateway'ler
   - DMAC filtreleme → Sadece filtrelenmiş cihazlar
3. **İşleme:** Raw data parse → 3-axis hesaplama → Gateway bilgisi ekleme
4. **Dataset Collection:** BLE verileri → JSONL dosyaları (opsiyonel)
   - Format: `{"date": "timestamp", "ble_mac": "MAC", "x": 100, "y": 200, "z": 300}`
   - Dosya boyutu sınırına göre otomatik dosya rotasyonu
5. **Batch:** 1 saniye boyunca dataları biriktir → Toplu array oluştur
6. **Output:** Toplu array → MQTT Topic (`processed/3axis/data`)

## Lisans

Bu proje MIT lisansı altında lisanslanmıştır.
