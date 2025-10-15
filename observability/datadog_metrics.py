import os, socket
from datadog import initialize, statsd

DD_AGENT_HOST = os.getenv("DD_AGENT_HOST")
DD_DOGSTATSD_PORT = int(os.getenv("DD_DOGSTATSD_PORT", "8125"))
DD_ENV = os.getenv("DD_ENV", "dev")
DD_SERVICE = os.getenv("DD_SERVICE", "og-telemetry")
DD_VERSION = os.getenv("DD_VERSION", "0.1.0")

TAGS_BASE = [f"env:{DD_ENV}", f"service:{DD_SERVICE}", f"version:{DD_VERSION}", f"host:{socket.gethostname()}"]

def init():
    if DD_AGENT_HOST:
        initialize(statsd_host=DD_AGENT_HOST, statsd_port=DD_DOGSTATSD_PORT)
        return True
    return False

def incr(metric, tags=None, value=1):
    if not DD_AGENT_HOST: 
        return
    statsd.increment(metric, value=value, tags=(TAGS_BASE + (tags or [])))

def gauge(metric, value, tags=None):
    if not DD_AGENT_HOST: 
        return
    statsd.gauge(metric, value, tags=(TAGS_BASE + (tags or [])))
