"""
Dataset Collector - JSONL formatında BLE verilerini toplar
Format: {date, ble_mac, x, y, z}
"""

import json
import os
import threading
import time
from datetime import datetime
from typing import Dict, Any, Optional
from queue import Queue, Empty
import logging

logger = logging.getLogger(__name__)

class DatasetCollector:
    """BLE verilerini JSONL formatında dataset olarak toplar"""
    
    def __init__(self, 
                 output_dir: str = "datasets",
                 max_file_size_mb: int = 100,
                 enable_compression: bool = False,
                 flush_interval: int = 10):
        """
        Dataset Collector'ı başlatır
        
        Args:
            output_dir: Dataset dosyalarının kaydedileceği dizin
            max_file_size_mb: Maksimum dosya boyutu (MB)
            enable_compression: Gzip sıkıştırma aktif/pasif
            flush_interval: Dosyaya yazma aralığı (saniye)
        """
        self.output_dir = output_dir
        self.max_file_size_mb = max_file_size_mb
        self.enable_compression = enable_compression
        self.flush_interval = flush_interval
        
        # Dataset dosya yönetimi
        self.current_file = None
        self.current_file_size = 0
        self.file_counter = 0
        self.file_lock = threading.Lock()
        
        # Veri toplama
        self.data_queue = Queue()
        self.running = False
        self.writer_thread = None
        
        # İstatistikler
        self.total_records = 0
        self.total_files = 0
        self.stats_lock = threading.Lock()
        
        # Output dizinini oluştur
        os.makedirs(self.output_dir, exist_ok=True)
        
        logger.info(f"Dataset Collector başlatıldı: {self.output_dir}")
        logger.info(f"Max dosya boyutu: {max_file_size_mb}MB, Sıkıştırma: {enable_compression}")
    
    def start(self):
        """Dataset collector'ı başlatır"""
        if self.running:
            return
            
        self.running = True
        self.writer_thread = threading.Thread(target=self._writer_thread, name="DatasetWriter")
        self.writer_thread.daemon = True
        self.writer_thread.start()
        
        logger.info("Dataset Collector başlatıldı")
    
    def stop(self):
        """Dataset collector'ı durdurur"""
        if not self.running:
            return
            
        self.running = False
        
        # Kalan verileri yaz
        self._flush_remaining_data()
        
        # Writer thread'i bekle
        if self.writer_thread and self.writer_thread.is_alive():
            self.writer_thread.join(timeout=5)
        
        # Mevcut dosyayı kapat
        self._close_current_file()
        
        logger.info("Dataset Collector durduruldu")
    
    def add_data(self, ble_mac: str, x: int, y: int, z: int, timestamp: Optional[str] = None):
        """
        BLE verisini dataset'e ekler
        
        Args:
            ble_mac: BLE cihaz MAC adresi
            x, y, z: 3-axis değerleri
            timestamp: Zaman damgası (opsiyonel)
        """
        if not self.running:
            return
            
        # Timestamp oluştur
        if timestamp is None:
            timestamp = datetime.now().isoformat()
        
        # Dataset kaydı oluştur
        record = {
            "date": timestamp,
            "ble_mac": ble_mac.upper(),
            "x": x,
            "y": y,
            "z": z
        }
        
        # Queue'ya ekle
        try:
            self.data_queue.put(record, timeout=1)
        except:
            logger.warning("Dataset queue dolu, veri atlandı")
    
    def _writer_thread(self):
        """Writer thread - Queue'dan verileri alıp dosyaya yazar"""
        last_flush = time.time()
        
        while self.running:
            try:
                # Queue'dan veri al
                try:
                    record = self.data_queue.get(timeout=1)
                except Empty:
                    continue
                
                # Dosyaya yaz
                self._write_record(record)
                
                # İstatistikleri güncelle
                with self.stats_lock:
                    self.total_records += 1
                
                # Periyodik flush
                if time.time() - last_flush >= self.flush_interval:
                    self._flush_current_file()
                    last_flush = time.time()
                
            except Exception as e:
                logger.error(f"Dataset writer hatası: {e}")
                time.sleep(1)
    
    def _write_record(self, record: Dict[str, Any]):
        """Tek kaydı dosyaya yazar"""
        with self.file_lock:
            # Yeni dosya gerekli mi kontrol et
            if self._should_create_new_file():
                self._create_new_file()
            
            # JSONL formatında yaz
            json_line = json.dumps(record, ensure_ascii=False) + '\n'
            
            try:
                self.current_file.write(json_line)
                self.current_file_size += len(json_line.encode('utf-8'))
            except Exception as e:
                logger.error(f"Dosya yazma hatası: {e}")
    
    def _should_create_new_file(self) -> bool:
        """Yeni dosya oluşturulması gerekip gerekmediğini kontrol eder"""
        if self.current_file is None:
            return True
        
        # Dosya boyutu kontrolü
        max_size_bytes = self.max_file_size_mb * 1024 * 1024
        return self.current_file_size >= max_size_bytes
    
    def _create_new_file(self):
        """Yeni dataset dosyası oluşturur"""
        self._close_current_file()
        
        # Dosya adı oluştur
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = f"ble_dataset_{timestamp}_{self.file_counter:04d}.jsonl"
        
        if self.enable_compression:
            filename += ".gz"
        
        filepath = os.path.join(self.output_dir, filename)
        
        try:
            if self.enable_compression:
                import gzip
                self.current_file = gzip.open(filepath, 'wt', encoding='utf-8')
            else:
                self.current_file = open(filepath, 'w', encoding='utf-8')
            
            self.current_file_size = 0
            self.file_counter += 1
            
            with self.stats_lock:
                self.total_files += 1
            
            logger.info(f"Yeni dataset dosyası oluşturuldu: {filename}")
            
        except Exception as e:
            logger.error(f"Dosya oluşturma hatası: {e}")
            self.current_file = None
    
    def _close_current_file(self):
        """Mevcut dosyayı kapatır"""
        if self.current_file:
            try:
                self.current_file.close()
                logger.info(f"Dataset dosyası kapatıldı, boyut: {self.current_file_size / 1024 / 1024:.2f}MB")
            except Exception as e:
                logger.error(f"Dosya kapatma hatası: {e}")
            finally:
                self.current_file = None
                self.current_file_size = 0
    
    def _flush_current_file(self):
        """Mevcut dosyayı flush eder"""
        if self.current_file:
            try:
                self.current_file.flush()
            except Exception as e:
                logger.error(f"Dosya flush hatası: {e}")
    
    def _flush_remaining_data(self):
        """Kalan tüm verileri yazar"""
        logger.info("Kalan veriler yazılıyor...")
        
        # Queue'daki tüm verileri yaz
        while not self.data_queue.empty():
            try:
                record = self.data_queue.get_nowait()
                self._write_record(record)
            except Empty:
                break
        
        # Dosyayı flush et
        self._flush_current_file()
    
    def get_stats(self) -> Dict[str, Any]:
        """Dataset istatistiklerini döndürür"""
        with self.stats_lock:
            return {
                "total_records": self.total_records,
                "total_files": self.total_files,
                "current_file_size_mb": self.current_file_size / 1024 / 1024 if self.current_file_size else 0,
                "queue_size": self.data_queue.qsize(),
                "output_dir": self.output_dir
            }
    
    def list_datasets(self) -> list:
        """Mevcut dataset dosyalarını listeler"""
        try:
            files = []
            for filename in os.listdir(self.output_dir):
                if filename.endswith('.jsonl') or filename.endswith('.jsonl.gz'):
                    filepath = os.path.join(self.output_dir, filename)
                    stat = os.stat(filepath)
                    files.append({
                        "filename": filename,
                        "size_mb": stat.st_size / 1024 / 1024,
                        "created": datetime.fromtimestamp(stat.st_ctime).isoformat(),
                        "modified": datetime.fromtimestamp(stat.st_mtime).isoformat()
                    })
            
            # Tarihe göre sırala (yeni önce)
            files.sort(key=lambda x: x['modified'], reverse=True)
            return files
            
        except Exception as e:
            logger.error(f"Dataset listesi alınamadı: {e}")
            return []
    
    def cleanup_old_files(self, days_to_keep: int = 30):
        """Eski dataset dosyalarını temizler"""
        try:
            cutoff_time = time.time() - (days_to_keep * 24 * 60 * 60)
            deleted_count = 0
            
            for filename in os.listdir(self.output_dir):
                if filename.endswith('.jsonl') or filename.endswith('.jsonl.gz'):
                    filepath = os.path.join(self.output_dir, filename)
                    if os.path.getmtime(filepath) < cutoff_time:
                        os.remove(filepath)
                        deleted_count += 1
                        logger.info(f"Eski dosya silindi: {filename}")
            
            logger.info(f"{deleted_count} eski dataset dosyası silindi")
            return deleted_count
            
        except Exception as e:
            logger.error(f"Dosya temizleme hatası: {e}")
            return 0


