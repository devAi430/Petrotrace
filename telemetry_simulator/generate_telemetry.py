"""
Enhanced telemetry simulator with improved error handling, logging, and Azure integration.
"""
import asyncio
import json
import logging
import os
import random
import socket
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Any
from dataclasses import dataclass, asdict

import yaml
from pydantic import BaseModel, Field, validator
from datadog import initialize, statsd
from kafka import KafkaProducer
from kafka.errors import KafkaError
from azure.eventhub.aio import EventHubProducerClient
from azure.eventhub import EventData

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler('telemetry_simulator.log')
    ]
)
logger = logging.getLogger(__name__)

@dataclass
class Config:
    dd_agent_host: Optional[str] = os.getenv("DD_AGENT_HOST")
    dd_dogstatsd_port: int = int(os.getenv("DD_DOGSTATSD_PORT", "8125"))
    dd_env: str = os.getenv("DD_ENV", "dev")
    dd_service: str = os.getenv("DD_SERVICE", "og-telemetry")
    dd_version: str = os.getenv("DD_VERSION", "0.1.0")
    kafka_broker: str = os.getenv("KAFKA_BROKER", "localhost:9092")
    kafka_topic: str = os.getenv("KAFKA_TOPIC", "telemetry.raw")
    azure_eventhub_connection_string: Optional[str] = os.getenv("AZURE_EVENTHUB_CONNECTION_STRING")
    azure_eventhub_name: Optional[str] = os.getenv("AZURE_EVENTHUB_NAME")
    publish_hz: int = int(os.getenv("PUBLISH_HZ", "5"))
    anomaly_rate: float = float(os.getenv("ANOMALY_RATE", "0.01"))

config = Config()

if config.dd_agent_host:
    try:
        initialize(statsd_host=config.dd_agent_host, statsd_port=config.dd_dogstatsd_port)
        TAGS = [
            f"env:{config.dd_env}",
            f"service:{config.dd_service}",
            f"version:{config.dd_version}",
            f"host:{socket.gethostname()}"
        ]
        logger.info("DataDog initialized successfully")
    except Exception as e:
        logger.error(f"Failed to initialize DataDog: {e}")
        TAGS = []
else:
    TAGS = []

try:
    cfg_path = Path(__file__).parent / "config.yml"
    with open(cfg_path, 'r') as f:
        cfg = yaml.safe_load(f)
    SITES = cfg["sites"]
    ASSETS = cfg["assets"]
    logger.info(f"Loaded configuration: {len(SITES)} sites, {len(ASSETS)} assets")
except Exception as e:
    logger.error(f"Failed to load configuration: {e}")
    raise

class TelemetryEvent(BaseModel):
    ts: str = Field(..., description="ISO timestamp UTC")
    site_id: str = Field(..., min_length=1)
    asset_id: str = Field(..., min_length=1)
    metric: str = Field(..., min_length=1)
    value: float = Field(..., ge=0)
    unit: str = Field(default="")
    quality: str = Field(default="good")  # good, bad, uncertain
    source: str = Field(default="simulator")
    
    @validator('value')
    def validate_value(cls, v):
        if not isinstance(v, (int, float)) or v < 0:
            raise ValueError('Value must be a non-negative number')
        return round(float(v), 3)

class MetricGenerator:
    UNITS = {
        "pressure": "psi",
        "temperature": "C",
        "flow": "bbl/min",
        "vibration": "mm/s",
        "power": "kW",
        "efficiency": "%"
    }
    
    BASE_VALUES = {
        "pressure": (650, 20),
        "temperature": (60, 5),
        "flow": (1200, 100),
        "vibration": (2.0, 0.5),
        "power": (500, 50),
        "efficiency": (85, 5)
    }
    
    @classmethod
    def generate_base_value(cls, metric: str) -> float:
        """Generate realistic base values with seasonal/daily patterns."""
        if metric not in cls.BASE_VALUES:
            return random.random() * 100
            
        mean, std = cls.BASE_VALUES[metric]
        
        hour = datetime.now().hour
        day_factor = 1 + 0.1 * math.sin(2 * math.pi * hour / 24)  # Daily cycle
        
        base_val = random.gauss(mean * day_factor, std)
        return max(0, base_val)  # Ensure non-negative
    
    @classmethod
    def inject_anomaly(cls, metric: str, value: float, anomaly_rate: float) -> tuple[float, str]:
        """Inject realistic anomalies based on metric type."""
        if random.random() >= anomaly_rate:
            return value, "good"
            
        anomaly_type = random.choice(["spike", "drop", "drift"])
        
        if anomaly_type == "spike":
            if metric in ("pressure", "flow", "power"):
                return value * random.uniform(1.5, 2.0), "bad"
            elif metric == "temperature":
                return value + random.uniform(15, 30), "bad"
            elif metric == "vibration":
                return value * random.uniform(2.5, 4.0), "bad"
        elif anomaly_type == "drop":
            if metric in ("pressure", "flow", "power", "efficiency"):
                return value * random.uniform(0.3, 0.6), "bad"
            elif metric == "temperature":
                return value - random.uniform(10, 20), "bad"
        elif anomaly_type == "drift":
            return value * random.uniform(0.8, 1.2), "uncertain"
            
        return value, "good"

class TelemetryProducer:
    def __init__(self):
        self.kafka_producer = None
        self.azure_producer = None
        self._initialize_producers()
    
    def _initialize_producers(self):
        """Initialize Kafka and Azure Event Hub producers."""
        try:
            self.kafka_producer = KafkaProducer(
                bootstrap_servers=[config.kafka_broker],
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                retries=3,
                retry_backoff_ms=1000,
                request_timeout_ms=30000
            )
            logger.info("Kafka producer initialized")
        except Exception as e:
            logger.error(f"Failed to initialize Kafka producer: {e}")
        
        if config.azure_eventhub_connection_string and config.azure_eventhub_name:
            try:
                self.azure_producer = EventHubProducerClient.from_connection_string(
                    config.azure_eventhub_connection_string,
                    eventhub_name=config.azure_eventhub_name
                )
                logger.info("Azure Event Hub producer initialized")
            except Exception as e:
                logger.error(f"Failed to initialize Azure Event Hub producer: {e}")
    
    async def send_event(self, event: Dict[str, Any]) -> bool:
        """Send event to both Kafka and Azure Event Hub."""
        success = False
        
        # Send to Kafka
        if self.kafka_producer:
            try:
                future = self.kafka_producer.send(config.kafka_topic, value=event)
                future.get(timeout=10)  # Wait for confirmation
                success = True
            except KafkaError as e:
                logger.error(f"Failed to send to Kafka: {e}")
        
        # Send to Azure Event Hub
        if self.azure_producer:
            try:
                event_data = EventData(json.dumps(event))
                async with self.azure_producer:
                    await self.azure_producer.send_batch([event_data])
                success = True
            except Exception as e:
                logger.error(f"Failed to send to Azure Event Hub: {e}")
        
        return success

class TelemetrySimulator:
    def __init__(self):
        self.producer = TelemetryProducer()
        self.metric_generator = MetricGenerator()
        self.running = False
        self.stats = {
            "events_sent": 0,
            "anomalies_generated": 0,
            "errors": 0
        }
    
    async def generate_event(self) -> TelemetryEvent:
        """Generate a single telemetry event."""
        site = random.choice(SITES)
        asset = random.choice(ASSETS)
        metric = random.choice(asset["metrics"])
        
        base_value = self.metric_generator.generate_base_value(metric)
        final_value, quality = self.metric_generator.inject_anomaly(
            metric, base_value, config.anomaly_rate
        )
        
        if quality != "good":
            self.stats["anomalies_generated"] += 1
        
        return TelemetryEvent(
            ts=datetime.now(timezone.utc).isoformat(),
            site_id=site["id"],
            asset_id=asset["id"],
            metric=metric,
            value=final_value,
            unit=self.metric_generator.UNITS.get(metric, ""),
            quality=quality,
            source="simulator"
        )
    
    async def run(self):
        """Main simulation loop."""
        logger.info(f"Starting telemetry simulation at {config.publish_hz} events/sec")
        self.running = True
        sleep_interval = 1.0 / max(config.publish_hz, 1)
        
        while self.running:
            try:
                event = await self.generate_event()
                event_dict = event.dict()
                
                success = await self.producer.send_event(event_dict)
                
                if success:
                    self.stats["events_sent"] += 1
                    
                    # Send metrics to DataDog
                    if config.dd_agent_host:
                        tags = TAGS + [
                            f"site:{event.site_id}",
                            f"metric:{event.metric}",
                            f"quality:{event.quality}"
                        ]
                        statsd.increment("pipeline.ingest.records", tags=tags)
                        if event.quality != "good":
                            statsd.increment("pipeline.anomalies.generated", tags=tags)
                else:
                    self.stats["errors"] += 1
                
                # Log stats periodically
                if self.stats["events_sent"] % 100 == 0:
                    logger.info(f"Stats: {self.stats}")
                
                await asyncio.sleep(sleep_interval)
                
            except Exception as e:
                logger.error(f"Error in simulation loop: {e}")
                self.stats["errors"] += 1
                await asyncio.sleep(1)  # Brief pause on error
    
    def stop(self):
        """Stop the simulation."""
        self.running = False
        logger.info(f"Simulation stopped. Final stats: {self.stats}")

async def main():
    """Main entry point."""
    simulator = TelemetrySimulator()
    
    try:
        await simulator.run()
    except KeyboardInterrupt:
        logger.info("Received interrupt signal")
    finally:
        simulator.stop()

if __name__ == "__main__":
    import math
    asyncio.run(main())
