#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Konfigürasyon dosyası - MQTT 3-Axis Data Processor
"""

import os
from typing import Optional

class Config:
    """Uygulama konfigürasyon sınıfı"""
    
    # MQTT Input Ayarları
    INPUT_MQTT_HOST = os.getenv("INPUT_MQTT_HOST", "navbea.com")
    INPUT_MQTT_PORT = int(os.getenv("INPUT_MQTT_PORT", "1883"))
    INPUT_MQTT_TOPIC_PATTERN = os.getenv("INPUT_MQTT_TOPIC_PATTERN", "navbea/gw/kg01/+")
    
    # MQTT Output Ayarları
    OUTPUT_MQTT_HOST = os.getenv("OUTPUT_MQTT_HOST", "navbea.com")
    OUTPUT_MQTT_PORT = int(os.getenv("OUTPUT_MQTT_PORT", "1883"))
    OUTPUT_MQTT_TOPIC = os.getenv("OUTPUT_MQTT_TOPIC", "processed/3axis/data")
    
    # MQTT Kimlik Doğrulama
    MQTT_USERNAME = os.getenv("MQTT_USERNAME")
    MQTT_PASSWORD = os.getenv("MQTT_PASSWORD")
    
    # Loglama Ayarları
    LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
    LOG_FORMAT = "%(asctime)s - %(levelname)s - %(message)s"
    
    # 3-Axis Hesaplama Ayarları
    DEFAULT_DEVICE_ID = 23
    THRESHOLD_HEX = "8000"
    SCALE_VAL = 1
    
    @classmethod
    def get_mqtt_config(cls) -> dict:
        """MQTT konfigürasyonunu dictionary olarak döndürür"""
        return {
            "input": {
                "host": cls.INPUT_MQTT_HOST,
                "port": cls.INPUT_MQTT_PORT,
                "topic_pattern": cls.INPUT_MQTT_TOPIC_PATTERN
            },
            "output": {
                "host": cls.OUTPUT_MQTT_HOST,
                "port": cls.OUTPUT_MQTT_PORT,
                "topic": cls.OUTPUT_MQTT_TOPIC
            },
            "auth": {
                "username": cls.MQTT_USERNAME,
                "password": cls.MQTT_PASSWORD
            }
        }
    
    @classmethod
    def print_config(cls):
        """Mevcut konfigürasyonu yazdırır"""
        print("=== MQTT 3-Axis Processor Konfigürasyonu ===")
        print(f"Input MQTT: {cls.INPUT_MQTT_HOST}:{cls.INPUT_MQTT_PORT} -> {cls.INPUT_MQTT_TOPIC_PATTERN}")
        print(f"Output MQTT: {cls.OUTPUT_MQTT_HOST}:{cls.OUTPUT_MQTT_PORT} -> {cls.OUTPUT_MQTT_TOPIC}")
        print(f"Log Level: {cls.LOG_LEVEL}")
        print(f"Device ID: {cls.DEFAULT_DEVICE_ID}")
        print("=" * 50)
