"""Turns Python dicts into Avro bytes and back, using Schema Registry.

Each message starts with a small schema id, so a consumer can always look up the
exact schema the producer used. The registry refuses incompatible schema changes.
"""

from pathlib import Path

from confluent_kafka.schema_registry import SchemaRegistryClient, SchemaRegistryError
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext, SerializationError

from . import config

try:  # the HTTP library that this version of the Schema Registry client uses
    import httpx2 as http_client
except ImportError:
    import httpx as http_client

SCHEMA_DIR = Path(__file__).parent / "schemas"
TOPIC_SCHEMAS = {
    config.REQUESTED: "payment_event",
    config.RESERVED: "payment_event",
    config.DECISIONS: "fraud_decision",
    config.COMPLETED: "payment_completed",
}


class PoisonMessage(Exception):
    """The bytes can't be decoded. Retrying will never help."""


# Schema Registry is unreachable. Services stop on this and get restarted, losing nothing.
REGISTRY_DOWN = (http_client.TransportError, SchemaRegistryError)


class Codec:
    def __init__(self, registry_url: str = config.REGISTRY_URL):
        client = SchemaRegistryClient({"url": registry_url})
        self._encoders = {
            topic: AvroSerializer(client, (SCHEMA_DIR / f"{name}.avsc").read_text())
            for topic, name in TOPIC_SCHEMAS.items()
        }
        self._decoder = AvroDeserializer(client)

    def encode(self, topic: str, value: dict) -> bytes:
        return self._encoders[topic](value, SerializationContext(topic, MessageField.VALUE))

    def decode(self, topic: str, data: bytes | None) -> dict:
        # Garbage is recognised here, before any network call, so that a registry
        # outage (which is worth waiting for) is never mistaken for a bad message.
        if data is None or len(data) < 6 or data[0] != 0:
            raise PoisonMessage("not an Avro message in Schema Registry format")
        try:
            return self._decoder(data, SerializationContext(topic, MessageField.VALUE))
        except SchemaRegistryError as exc:
            if exc.http_status_code == 404:
                raise PoisonMessage(f"unknown schema id: {exc}") from exc
            raise
        except (SerializationError, EOFError, ValueError, IndexError, TypeError) as exc:
            raise PoisonMessage(f"cannot decode: {exc}") from exc
