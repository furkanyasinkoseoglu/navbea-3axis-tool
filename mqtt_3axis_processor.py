#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
MQTT 3-Axis Data Processor - High Performance Version
BLE Gateway'lerden gelen raw data'yı işleyip X,Y,Z eksen değerlerini hesaplayan ara servis
Optimized for 100+ gateways and 1000+ BLE devices
"""

import json
import re
import paho.mqtt.client as mqtt
import logging
import asyncio
import threading
import time
from dataset_collector import DatasetCollector
from concurrent.futures import ThreadPoolExecutor, as_completed
from queue import Queue, Empty
from typing import Dict, List, Optional, Tuple
from datetime import datetime
import os
from collections import defaultdict, deque
import weakref

# .env dosyası desteği
try:
    from dotenv import load_dotenv
    load_dotenv()
    print("✅ .env dosyası yüklendi")
except ImportError:
    print("⚠️ python-dotenv yüklü değil, .env dosyası yüklenemedi")
except Exception as e:
    print(f"❌ .env dosyası yükleme hatası: {e}")

# Logging konfigürasyonu
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - [%(threadName)s] - %(message)s'
)
logger = logging.getLogger(__name__)

# Performance metrics
class PerformanceMetrics:
    def __init__(self):
        self.processed_messages = 0
        self.processed_devices = 0
        self.failed_parses = 0
        self.start_time = time.time()
        self.gateway_stats = defaultdict(int)
        self.last_reset = time.time()
        
    def reset(self):
        self.processed_messages = 0
        self.processed_devices = 0
        self.failed_parses = 0
        self.start_time = time.time()
        self.gateway_stats.clear()
        self.last_reset = time.time()
        
    def get_stats(self):
        elapsed = time.time() - self.start_time
        return {
            "elapsed_time": elapsed,
            "messages_per_second": self.processed_messages / elapsed if elapsed > 0 else 0,
            "devices_per_second": self.processed_devices / elapsed if elapsed > 0 else 0,
            "total_messages": self.processed_messages,
            "total_devices": self.processed_devices,
            "failed_parses": self.failed_parses,
            "gateway_stats": dict(self.gateway_stats)
        }

class MQTT3AxisProcessor:
    def __init__(self, 
                 input_mqtt_host: str = "localhost",
                 input_mqtt_port: int = 1883,
                 input_mqtt_topic_pattern: str = "navbea/gw/kg01/+",
                 input_mqtt_username: Optional[str] = None,
                 input_mqtt_password: Optional[str] = None,
                 output_mqtt_host: str = "localhost", 
                 output_mqtt_port: int = 1883,
                 output_mqtt_topic: str = "processed/3axis/data",
                 output_mqtt_username: Optional[str] = None,
                 output_mqtt_password: Optional[str] = None,
                 max_workers: int = 20,
                 queue_size: int = 10000,
                 batch_size: int = 100,
                 batch_interval: float = 1.0,
                 enable_dmac_filter: bool = True,
                 max_filtered_devices: int = 5,
                 enable_gateway_filter: bool = False,
                 max_filtered_gateways: int = 10,
                 enable_dataset_collection: bool = False,
                 dataset_output_dir: str = "datasets",
                 dataset_max_file_size_mb: int = 100):
        
        self.input_mqtt_host = input_mqtt_host
        self.input_mqtt_port = input_mqtt_port
        self.input_mqtt_topic_pattern = input_mqtt_topic_pattern
        self.input_mqtt_username = input_mqtt_username
        self.input_mqtt_password = input_mqtt_password
        self.output_mqtt_host = output_mqtt_host
        self.output_mqtt_port = output_mqtt_port
        self.output_mqtt_topic = output_mqtt_topic
        self.output_mqtt_username = output_mqtt_username
        self.output_mqtt_password = output_mqtt_password
        
        # Performance settings
        self.max_workers = max_workers
        self.queue_size = queue_size
        self.batch_size = batch_size
        self.batch_interval = batch_interval
        
        # DMAC Filter settings
        self.enable_dmac_filter = enable_dmac_filter
        self.max_filtered_devices = max_filtered_devices
        self.filtered_dmacs = set()  # Dinamik DMAC filtre listesi
        self.dmac_lock = threading.Lock()  # Thread-safe erişim için
        
        # Gateway Filter settings
        self.enable_gateway_filter = enable_gateway_filter
        self.max_filtered_gateways = max_filtered_gateways
        self.filtered_gateways = set()  # Dinamik Gateway filtre listesi
        self.gateway_lock = threading.Lock()  # Thread-safe erişim için
        
        # Dataset collection settings
        self.enable_dataset_collection = enable_dataset_collection
        self.dataset_output_dir = dataset_output_dir
        self.dataset_max_file_size_mb = dataset_max_file_size_mb
        self.dataset_collector = None
        
        # Threading and queues
        self.input_queue = Queue(maxsize=queue_size)
        self.output_queue = Queue(maxsize=queue_size)
        self.executor = ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="Worker")
        
        # Performance metrics
        self.metrics = PerformanceMetrics()
        
        # Threading control
        self.running = False
        self.threads = []
        
        # Connection retry settings
        self.max_retries = 5
        self.retry_delay = 1
        
        # Raw data pattern (Scala kodundan çevrildi)
        self.scan_response_pattern = re.compile(
            r"^181600EA00[0-9A-F]{6}([0-9A-F]{4})([0-9A-F]{4})([0-9A-F]{4})[0-9A-F]{6}([0-9A-F]{4})[0-9A-F]{18}$"
        )
        
        # MQTT client'ları
        self.input_client = None
        self.output_client = None
        
    def calculate_3axis_v2(self, x_hex: str, y_hex: str, z_hex: str, device_id: int = 23) -> Tuple[int, int, int]:
        """
        Scala kodundan çevrilen 3-axis hesaplama fonksiyonu
        """
        x = int(x_hex, 16)
        y = int(y_hex, 16)
        z = int(z_hex, 16)
        
        threshold = int("8000", 16)
        scale_val = 1
        
        # X ekseni hesaplama
        if x >= threshold:
            x = ((x >> 4) - 0x1000) * scale_val
        else:
            x = (x >> 4) * scale_val
            
        # Y ekseni hesaplama
        if y >= threshold:
            y = ((y >> 4) - 0x1000) * scale_val
        else:
            y = (y >> 4) * scale_val
            
        # Z ekseni hesaplama
        if z >= threshold:
            z = ((z >> 4) - 0x1000) * scale_val
        else:
            z = (z >> 4) * scale_val
        
        # Device ID 23 için özel dönüşüm (B2 için counter'dan mg'ye)
        if device_id == 23:
            x = x * 16
            y = y * 16
            z = z * 16
            
        return (x, y, z)
    
    def parse_raw_data(self, raw_data: str) -> Optional[Dict]:
        """
        Raw data'yı parse edip X,Y,Z değerlerini çıkarır
        """
        try:
            match = self.scan_response_pattern.match(raw_data)
            if match:
                x_hex, y_hex, z_hex, battery_hex = match.groups()
                
                # Battery yüzdesini hesapla
                battery_pct = int(battery_hex, 16)
                
                # 3-axis değerlerini hesapla
                x, y, z = self.calculate_3axis_v2(x_hex, y_hex, z_hex, 23)
                
                return {
                    "battery": battery_pct,
                    "axis": {
                        "x": x,
                        "y": y,
                        "z": z
                    }
                }
            else:
                logger.warning(f"Raw data pattern eşleşmedi: {raw_data}")
                return None
                
        except Exception as e:
            logger.error(f"Raw data parse hatası: {e}")
            return None
    
    def process_ble_data(self, data: Dict, gateway_mac_suffix: str, source_topic: str) -> List[Dict]:
        """
        BLE gateway'den gelen JSON data'yı işler - DMAC ve Gateway filtreleme ile
        """
        processed_devices = []
        
        try:
            # Gateway filtreleme kontrolü
            if self.enable_gateway_filter:
                with self.gateway_lock:
                    # Eğer Gateway filtrelenmiş listesinde yoksa atla
                    if self.filtered_gateways and gateway_mac_suffix not in self.filtered_gateways:
                        return processed_devices  # Boş liste döndür
            
            if "obj" in data:
                # Batch processing için obj listesini optimize et
                raw_data_objects = [obj for obj in data["obj"] if obj.get("type") == 64 and "data1" in obj]
                
                for obj in raw_data_objects:
                    dmac = obj.get("dmac")
                    
                    # DMAC filtreleme kontrolü
                    if self.enable_dmac_filter and dmac:
                        with self.dmac_lock:
                            # Eğer DMAC filtrelenmiş listesinde yoksa atla
                            if self.filtered_dmacs and dmac not in self.filtered_dmacs:
                                continue
                    
                    raw_data = obj["data1"]
                    parsed_data = self.parse_raw_data(raw_data)
                    
                    if parsed_data:
                        device_info = {
                            "gmac": data.get("gmac"),
                            "dmac": dmac,
                            "rssi": obj.get("rssi"),
                            "timestamp": obj.get("time"),
                            "battery": parsed_data["battery"],
                            "axis": parsed_data["axis"],
                            "gateway_mac_suffix": gateway_mac_suffix,
                            "source_topic": source_topic
                        }
                        processed_devices.append(device_info)
                        
                        # Dataset collection'a ekle
                        if self.dataset_collector and parsed_data["axis"]:
                            axis_data = parsed_data["axis"]
                            if isinstance(axis_data, dict):
                                x = axis_data.get("x")
                                y = axis_data.get("y")
                                z = axis_data.get("z")
                                self.dataset_collector.add_data(
                                    ble_mac=dmac,
                                    x=x,
                                    y=y,
                                    z=z,
                                    timestamp=obj.get("time")
                                )
                        
                        # Metrics güncelle
                        self.metrics.processed_devices += 1
                        self.metrics.gateway_stats[gateway_mac_suffix] += 1
                        
        except Exception as e:
            logger.error(f"BLE data işleme hatası: {e}")
            self.metrics.failed_parses += 1
            
        return processed_devices
    
    def on_input_connect(self, client, userdata, flags, rc):
        """Input MQTT bağlantı callback'i"""
        if rc == 0:
            logger.info(f"Input MQTT'ye bağlandı: {self.input_mqtt_host}:{self.input_mqtt_port}")
            client.subscribe(self.input_mqtt_topic_pattern)
            logger.info(f"Topic pattern dinleniyor: {self.input_mqtt_topic_pattern}")
            logger.info("Tüm gateway'lerin MAC son 4 hanesi dinlenecek (örn: navbea/gw/kg01/A804)")
        else:
            error_messages = {
                1: "Connection refused - incorrect protocol version",
                2: "Connection refused - invalid client identifier", 
                3: "Connection refused - server unavailable",
                4: "Connection refused - bad username or password",
                5: "Connection refused - not authorised"
            }
            error_msg = error_messages.get(rc, f"Unknown error code: {rc}")
            logger.error(f"Input MQTT bağlantı hatası {rc}: {error_msg}")
            if rc == 4:
                logger.error("Kullanıcı adı veya şifre hatalı! INPUT_MQTT_USERNAME ve INPUT_MQTT_PASSWORD kontrol edin.")
    
    def on_input_message(self, client, userdata, msg):
        """Input MQTT mesaj callback'i - Optimized for high throughput"""
        try:
            # Topic'ten gateway MAC son 4 hanesini çıkar
            topic_parts = msg.topic.split('/')
            gateway_mac_suffix = topic_parts[-1] if topic_parts else "unknown"
            
            # JSON data'yı parse et
            data = json.loads(msg.payload.decode('utf-8'))
            
            # Metrics güncelle
            self.metrics.processed_messages += 1
            
            # Queue'ya ekle (non-blocking)
            try:
                self.input_queue.put_nowait({
                    'data': data,
                    'gateway_mac_suffix': gateway_mac_suffix,
                    'source_topic': msg.topic
                })
            except:
                logger.warning(f"Input queue dolu, mesaj atlandı: {gateway_mac_suffix}")
                self.metrics.failed_parses += 1
                
        except json.JSONDecodeError as e:
            logger.error(f"JSON parse hatası: {e}")
            self.metrics.failed_parses += 1
        except Exception as e:
            logger.error(f"Mesaj işleme hatası: {e}")
            self.metrics.failed_parses += 1
    
    def publish_processed_data(self, device_data: Dict):
        """İşlenen data'yı output MQTT'ye yayınlar - Optimized version"""
        try:
            if self.output_client and self.output_client.is_connected():
                message = json.dumps(device_data, ensure_ascii=False)
                result = self.output_client.publish(self.output_mqtt_topic, message)
                
                if result.rc == mqtt.MQTT_ERR_SUCCESS:
                    # Sadece her 100 mesajda bir log (performance için)
                    if self.metrics.processed_devices % 100 == 0:
                        logger.info(f"Data yayınlandı: Gateway {device_data.get('gateway_mac_suffix', 'unknown')} - Device {device_data['dmac']} - X:{device_data['axis']['x']}, Y:{device_data['axis']['y']}, Z:{device_data['axis']['z']}")
                else:
                    logger.error(f"Data yayınlama hatası: {result.rc}")
            else:
                logger.warning("Output MQTT bağlantısı yok")
                
        except Exception as e:
            logger.error(f"Data yayınlama hatası: {e}")
    
    def publish_batch_data(self, device_batch: List[Dict]):
        """Batch olarak işlenen data'ları output MQTT'ye toplu array olarak yayınlar"""
        try:
            if self.output_client and self.output_client.is_connected():
                # Tüm dataları tek bir array olarak paketle
                batch_payload = {
                    "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
                    "count": len(device_batch),
                    "devices": device_batch
                }
                
                # JSON olarak serialize et
                message = json.dumps(batch_payload, ensure_ascii=False)
                
                # MQTT'ye gönder
                result = self.output_client.publish(self.output_mqtt_topic, message)
                
                if result.rc == mqtt.MQTT_ERR_SUCCESS:
                    logger.info(f"✅ Toplu batch yayınlandı: {len(device_batch)} cihaz, {len(message)} bytes")
                else:
                    logger.error(f"❌ Batch data yayınlama hatası: {result.rc}")
            else:
                logger.warning("⚠️ Output MQTT bağlantısı yok")
                
        except Exception as e:
            logger.error(f"❌ Batch data yayınlama hatası: {e}")
    
    def on_output_connect(self, client, userdata, flags, rc):
        """Output MQTT bağlantı callback'i"""
        if rc == 0:
            logger.info(f"Output MQTT'ye bağlandı: {self.output_mqtt_host}:{self.output_mqtt_port}")
        else:
            error_messages = {
                1: "Connection refused - incorrect protocol version",
                2: "Connection refused - invalid client identifier", 
                3: "Connection refused - server unavailable",
                4: "Connection refused - bad username or password",
                5: "Connection refused - not authorised"
            }
            error_msg = error_messages.get(rc, f"Unknown error code: {rc}")
            logger.error(f"Output MQTT bağlantı hatası {rc}: {error_msg}")
            if rc == 4:
                logger.error("Kullanıcı adı veya şifre hatalı! OUTPUT_MQTT_USERNAME ve OUTPUT_MQTT_PASSWORD kontrol edin.")
    
    
    def worker_thread(self):
        """Worker thread - Input queue'dan mesajları işler"""
        while self.running:
            try:
                # Queue'dan mesaj al (timeout ile)
                message_data = self.input_queue.get(timeout=1)
                
                # BLE data'yı işle
                processed_devices = self.process_ble_data(
                    message_data['data'],
                    message_data['gateway_mac_suffix'],
                    message_data['source_topic']
                )
                
                # İşlenen cihazları output queue'ya ekle
                for device in processed_devices:
                    try:
                        self.output_queue.put_nowait(device)
                    except:
                        logger.warning("Output queue dolu, cihaz atlandı")
                        
                self.input_queue.task_done()
                
            except Empty:
                continue
            except Exception as e:
                logger.error(f"Worker thread hatası: {e}")
                
    def output_thread(self):
        """Output thread - Belirlenen süre boyunca dataları biriktirip toplu gönderir"""
        batch = []
        last_send_time = time.time()
        batch_interval = self.batch_interval
        
        while self.running:
            try:
                current_time = time.time()
                
                # Queue'dan mesaj al (non-blocking)
                try:
                    device = self.output_queue.get(timeout=0.1)
                    batch.append(device)
                except Empty:
                    pass
                
                # Belirlenen süre geçtiyse veya batch doluysa gönder
                if (current_time - last_send_time >= batch_interval and batch) or len(batch) >= self.batch_size:
                    if batch:
                        self.publish_batch_data(batch)
                        batch.clear()
                        last_send_time = current_time
                    
            except Exception as e:
                logger.error(f"Output thread hatası: {e}")
                
    def metrics_thread(self):
        """Metrics thread - Performance istatistiklerini loglar"""
        while self.running:
            try:
                time.sleep(30)  # Her 30 saniyede bir
                stats = self.metrics.get_stats()
                logger.info(f"Performance Stats: {stats['messages_per_second']:.2f} msg/s, {stats['devices_per_second']:.2f} devices/s, Total: {stats['total_messages']} msgs, {stats['total_devices']} devices")
            except Exception as e:
                logger.error(f"Metrics thread hatası: {e}")

    def setup_mqtt_clients(self):
        """MQTT client'larını kurar - Optimized with retry"""
        # Input MQTT client
        self.input_client = mqtt.Client()
        if self.input_mqtt_username and self.input_mqtt_password:
            logger.info(f"Input MQTT kimlik doğrulama: {self.input_mqtt_username}")
            self.input_client.username_pw_set(self.input_mqtt_username, self.input_mqtt_password)
        else:
            logger.info("Input MQTT kimlik doğrulama yok")
        self.input_client.on_connect = self.on_input_connect
        self.input_client.on_message = self.on_input_message
        
        # Output MQTT client
        self.output_client = mqtt.Client()
        if self.output_mqtt_username and self.output_mqtt_password:
            logger.info(f"Output MQTT kimlik doğrulama: {self.output_mqtt_username}")
            self.output_client.username_pw_set(self.output_mqtt_username, self.output_mqtt_password)
        else:
            logger.info("Output MQTT kimlik doğrulama yok")
        self.output_client.on_connect = self.on_output_connect
        
    
    def start(self):
        """Servisi başlatır - Optimized for high performance"""
        try:
            self.running = True
            self.setup_mqtt_clients()
            
            # Input MQTT'ye bağlan (retry ile)
            logger.info("Input MQTT'ye bağlanılıyor...")
            self._connect_with_retry(self.input_client, self.input_mqtt_host, self.input_mqtt_port, "Input MQTT")
            
            # Output MQTT'ye bağlan (retry ile)
            logger.info("Output MQTT'ye bağlanılıyor...")
            self._connect_with_retry(self.output_client, self.output_mqtt_host, self.output_mqtt_port, "Output MQTT")
            
            
            # Client'ları başlat
            self.input_client.loop_start()
            self.output_client.loop_start()
            
            # Worker thread'leri başlat
            for i in range(self.max_workers):
                worker = threading.Thread(target=self.worker_thread, name=f"Worker-{i}")
                worker.daemon = True
                worker.start()
                self.threads.append(worker)
            
            # Output thread başlat
            output_thread = threading.Thread(target=self.output_thread, name="Output")
            output_thread.daemon = True
            output_thread.start()
            self.threads.append(output_thread)
            
            # Metrics thread başlat
            metrics_thread = threading.Thread(target=self.metrics_thread, name="Metrics")
            metrics_thread.daemon = True
            metrics_thread.start()
            self.threads.append(metrics_thread)
            
            logger.info("MQTT 3-Axis Processor başlatıldı!")
            logger.info(f"Input: {self.input_mqtt_host}:{self.input_mqtt_port} -> {self.input_mqtt_topic_pattern}")
            logger.info(f"Output: {self.output_mqtt_host}:{self.output_mqtt_port} -> {self.output_mqtt_topic}")
            logger.info(f"Workers: {self.max_workers}, Queue Size: {self.queue_size}, Batch Size: {self.batch_size}, Batch Interval: {self.batch_interval}s")
            logger.info(f"DMAC Filter: {'Aktif' if self.enable_dmac_filter else 'Pasif'}, Max Devices: {self.max_filtered_devices}")
            logger.info(f"Gateway Filter: {'Aktif' if self.enable_gateway_filter else 'Pasif'}, Max Gateways: {self.max_filtered_gateways}")
            
            # Dataset collection başlat
            if self.enable_dataset_collection:
                self.dataset_collector = DatasetCollector(
                    output_dir=self.dataset_output_dir,
                    max_file_size_mb=self.dataset_max_file_size_mb
                )
                self.dataset_collector.start()
                logger.info(f"Dataset Collection: Aktif, Output: {self.dataset_output_dir}")
            else:
                logger.info("Dataset Collection: Pasif")
            
        except Exception as e:
            logger.error(f"Servis başlatma hatası: {e}")
            self.running = False
            raise
    
    def _connect_with_retry(self, client, host, port, client_type="MQTT"):
        """MQTT bağlantısı retry ile"""
        for attempt in range(self.max_retries):
            try:
                client.connect(host, port, 60)
                return
            except Exception as e:
                if attempt < self.max_retries - 1:
                    logger.warning(f"{client_type} bağlantı hatası (deneme {attempt + 1}/{self.max_retries}): {e}")
                    time.sleep(self.retry_delay * (2 ** attempt))  # Exponential backoff
                else:
                    logger.error(f"{client_type} bağlantı başarısız: {e}")
                    raise
    
    def stop(self):
        """Servisi durdurur - Optimized shutdown"""
        try:
            logger.info("Servis durduruluyor...")
            self.running = False
            
            # Thread'leri bekle
            for thread in self.threads:
                if thread.is_alive():
                    thread.join(timeout=5)
            
            # MQTT client'larını kapat
            if self.input_client:
                self.input_client.loop_stop()
                self.input_client.disconnect()
            if self.output_client:
                self.output_client.loop_stop()
                self.output_client.disconnect()
            
            # Dataset collector'ı durdur
            if self.dataset_collector:
                self.dataset_collector.stop()
            
            # Executor'ı kapat
            self.executor.shutdown(wait=True)
            
            # Final stats
            final_stats = self.metrics.get_stats()
            logger.info(f"Final Stats: {final_stats['total_messages']} messages, {final_stats['total_devices']} devices processed")
            logger.info("Servis durduruldu")
            
        except Exception as e:
            logger.error(f"Servis durdurma hatası: {e}")
    
    def get_performance_stats(self):
        """Performance istatistiklerini döndürür"""
        return self.metrics.get_stats()
    
    def set_dmac_filters(self, dmac_list: List[str]):
        """DMAC filtre listesini ayarlar"""
        try:
            with self.dmac_lock:
                if len(dmac_list) > self.max_filtered_devices:
                    logger.warning(f"Çok fazla DMAC ({len(dmac_list)}), maksimum {self.max_filtered_devices}")
                    dmac_list = dmac_list[:self.max_filtered_devices]
                
                self.filtered_dmacs = {dmac.upper() for dmac in dmac_list}
                logger.info(f"📋 DMAC filtre listesi güncellendi: {list(self.filtered_dmacs)}")
        except Exception as e:
            logger.error(f"DMAC filtre ayarlama hatası: {e}")
    
    def set_gateway_filters(self, gateway_list: List[str]):
        """Gateway filtre listesini ayarlar"""
        try:
            with self.gateway_lock:
                if len(gateway_list) > self.max_filtered_gateways:
                    logger.warning(f"Çok fazla Gateway ({len(gateway_list)}), maksimum {self.max_filtered_gateways}")
                    gateway_list = gateway_list[:self.max_filtered_gateways]
                
                self.filtered_gateways = {gateway.upper() for gateway in gateway_list}
                logger.info(f"🏢 Gateway filtre listesi güncellendi: {list(self.filtered_gateways)}")
        except Exception as e:
            logger.error(f"Gateway filtre ayarlama hatası: {e}")
    
    def add_gateway_filter(self, gateway: str) -> bool:
        """Gateway filtre listesine ekler"""
        try:
            with self.gateway_lock:
                if len(self.filtered_gateways) >= self.max_filtered_gateways:
                    logger.warning(f"Gateway filtre listesi dolu ({self.max_filtered_gateways}), {gateway} eklenemedi")
                    return False
                
                self.filtered_gateways.add(gateway.upper())
                logger.info(f"✅ Gateway filtreyi eklendi: {gateway.upper()}")
                logger.info(f"🏢 Aktif gateway filtre listesi: {list(self.filtered_gateways)}")
                return True
        except Exception as e:
            logger.error(f"Gateway ekleme hatası: {e}")
            return False
    
    def remove_gateway_filter(self, gateway: str) -> bool:
        """Gateway filtre listesinden çıkarır"""
        try:
            with self.gateway_lock:
                if gateway.upper() in self.filtered_gateways:
                    self.filtered_gateways.remove(gateway.upper())
                    logger.info(f"❌ Gateway filtreden çıkarıldı: {gateway.upper()}")
                    logger.info(f"🏢 Aktif gateway filtre listesi: {list(self.filtered_gateways)}")
                    return True
                else:
                    logger.warning(f"Gateway bulunamadı: {gateway.upper()}")
                    return False
        except Exception as e:
            logger.error(f"Gateway çıkarma hatası: {e}")
            return False
    
    def clear_gateway_filters(self):
        """Tüm Gateway filtrelerini temizler"""
        try:
            with self.gateway_lock:
                self.filtered_gateways.clear()
                logger.info("🧹 Tüm Gateway filtreleri temizlendi")
        except Exception as e:
            logger.error(f"Gateway filtre temizleme hatası: {e}")
    
    def get_gateway_filters(self) -> List[str]:
        """Aktif Gateway filtre listesini döndürür"""
        with self.gateway_lock:
            return list(self.filtered_gateways)
    
    def is_gateway_filtered(self, gateway: str) -> bool:
        """Gateway'in filtrelenip filtrelenmediğini kontrol eder"""
        with self.gateway_lock:
            return gateway.upper() in self.filtered_gateways

def main():
    """Ana fonksiyon - High Performance Version"""
    # Environment variables'dan konfigürasyon al
    input_host = os.getenv("INPUT_MQTT_HOST", "navbea.com")
    input_port = int(os.getenv("INPUT_MQTT_PORT", "1883"))
    input_topic_pattern = os.getenv("INPUT_MQTT_TOPIC_PATTERN", "navbea/gw/kg01/+")
    input_username = os.getenv("INPUT_MQTT_USERNAME")
    input_password = os.getenv("INPUT_MQTT_PASSWORD")
    
    output_host = os.getenv("OUTPUT_MQTT_HOST", "navbea.com")
    output_port = int(os.getenv("OUTPUT_MQTT_PORT", "1883"))
    output_topic = os.getenv("OUTPUT_MQTT_TOPIC", "processed/3axis/data")
    output_username = os.getenv("OUTPUT_MQTT_USERNAME")
    output_password = os.getenv("OUTPUT_MQTT_PASSWORD")
    
    # Performance settings
    max_workers = int(os.getenv("MAX_WORKERS", "20"))
    queue_size = int(os.getenv("QUEUE_SIZE", "10000"))
    batch_size = int(os.getenv("BATCH_SIZE", "100"))
    batch_interval = float(os.getenv("BATCH_INTERVAL", "1.0"))
    
    # DMAC Filter settings
    enable_dmac_filter = os.getenv("ENABLE_DMAC_FILTER", "true").lower() == "true"
    max_filtered_devices = int(os.getenv("MAX_FILTERED_DEVICES", "5"))
    
    # Gateway Filter settings
    enable_gateway_filter = os.getenv("ENABLE_GATEWAY_FILTER", "false").lower() == "true"
    max_filtered_gateways = int(os.getenv("MAX_FILTERED_GATEWAYS", "10"))
    
    # Dataset Collection settings
    enable_dataset_collection = os.getenv("ENABLE_DATASET_COLLECTION", "false").lower() == "true"
    dataset_output_dir = os.getenv("DATASET_OUTPUT_DIR", "datasets")
    dataset_max_file_size_mb = int(os.getenv("DATASET_MAX_FILE_SIZE_MB", "100"))
    
    # DMAC listesini .env'den oku
    initial_dmac_list = os.getenv("INITIAL_DMAC_LIST", "")
    if initial_dmac_list:
        initial_dmac_list = [dmac.strip().upper() for dmac in initial_dmac_list.split(",") if dmac.strip()]
    else:
        initial_dmac_list = []
    
    # Gateway listesini .env'den oku
    initial_gateway_list = os.getenv("INITIAL_GATEWAY_LIST", "")
    if initial_gateway_list:
        initial_gateway_list = [gateway.strip().upper() for gateway in initial_gateway_list.split(",") if gateway.strip()]
    else:
        initial_gateway_list = []
    
    # Processor'ı oluştur ve başlat
    processor = MQTT3AxisProcessor(
        input_mqtt_host=input_host,
        input_mqtt_port=input_port,
        input_mqtt_topic_pattern=input_topic_pattern,
        input_mqtt_username=input_username,
        input_mqtt_password=input_password,
        output_mqtt_host=output_host,
        output_mqtt_port=output_port,
        output_mqtt_topic=output_topic,
        output_mqtt_username=output_username,
        output_mqtt_password=output_password,
        max_workers=max_workers,
        queue_size=queue_size,
        batch_size=batch_size,
        batch_interval=batch_interval,
        enable_dmac_filter=enable_dmac_filter,
        max_filtered_devices=max_filtered_devices,
        enable_gateway_filter=enable_gateway_filter,
        max_filtered_gateways=max_filtered_gateways,
        enable_dataset_collection=enable_dataset_collection,
        dataset_output_dir=dataset_output_dir,
        dataset_max_file_size_mb=dataset_max_file_size_mb
    )
    
    # Başlangıç DMAC listesini ayarla
    if initial_dmac_list:
        processor.set_dmac_filters(initial_dmac_list)
    
    # Başlangıç Gateway listesini ayarla
    if initial_gateway_list:
        processor.set_gateway_filters(initial_gateway_list)
    
    try:
        processor.start()
        
        # Servisi çalışır durumda tut
        import time
        while True:
            time.sleep(1)
            
    except KeyboardInterrupt:
        logger.info("Kullanıcı tarafından durduruldu")
    except Exception as e:
        logger.error(f"Uygulama hatası: {e}")
    finally:
        processor.stop()

if __name__ == "__main__":
    main()
