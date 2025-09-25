import asyncio
import argparse
import random
import signal
import string
import time
from io import BytesIO
from typing import Dict, Any, Optional

from aiokafka import AIOKafkaProducer
from fastavro import schemaless_writer

AVRO_SCHEMA = {
    "type": "record",
    "name": "HsuEvent",
    "namespace": "lab.hsu",
    "fields": [
        {"name": "user",   "type": "string"},
        {"name": "event",  "type": "string"},
        {"name": "amount", "type": "double"},
        {"name": "ts",     "type": "long"},
    ],
}

def now_millis() -> int:
    return int(time.time() * 1000)

def rand_user(n: int = 6) -> str:
    letters = string.ascii_lowercase + string.digits
    return "u_" + "".join(random.choice(letters) for _ in range(n))

def make_event() -> Dict[str, Any]:
    return {
        "user": rand_user(),
        "event": random.choice(["click", "view", "purchase", "add_to_cart", "login"]),
        "amount": round(max(0.0, random.gauss(10.0, 5.0)), 2),
        "ts": now_millis(),
    }

def avro_serialize(record: Dict[str, Any]) -> bytes:
    """
    Serialize a Python dict to Avro binary without a schema registry using fastavro.schemaless_writer.
    """
    buf = BytesIO()
    schemaless_writer(buf, AVRO_SCHEMA, record)
    return buf.getvalue()

async def produce_forever(bootstrap: str, topic: str, rps: int, key_by_user: bool):
    producer = AIOKafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer=lambda v: avro_serialize(v),
        key_serializer=(lambda k: k.encode("utf-8")) if key_by_user else None,
        linger_ms=5,
        acks="all",
        enable_idempotence=True,
    )
    await producer.start()
    print(f"[producer] started, topic='{topic}', bootstrap='{bootstrap}', rps={rps}")
    try:
        delay = 1.0 / max(1, rps)
        while True:
            evt = make_event()
            key: Optional[str] = evt["user"] if key_by_user else None
            md = await producer.send_and_wait(topic, value=evt, key=key)
            print(f"sent: partition={md.partition} offset={md.offset} key={key} value={evt}")
            await asyncio.sleep(delay)
    finally:
        print("[producer] stopping…")
        await producer.stop()
        print("[producer] stopped.")

def main():
    ap = argparse.ArgumentParser(description="aiokafka Avro producer for topic hsudemo")
    ap.add_argument("--bootstrap", default="localhost:9092", help="Kafka bootstrap servers")
    ap.add_argument("--topic", default="hsudemo", help="Kafka topic name")
    ap.add_argument("--rps", type=int, default=20, help="messages per second")
    ap.add_argument("--seed", type=int, default=None, help="random seed")
    ap.add_argument("--key-by-user", action="store_true", help="use 'user' field as Kafka key")
    args = ap.parse_args()

    if args.seed is not None:
        random.seed(args.seed)

    loop = asyncio.get_event_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, loop.stop)
        except NotImplementedError:
            pass

    task = loop.create_task(produce_forever(args.bootstrap, args.topic, args.rps, args.key_by_user))
    try:
        loop.run_forever()
    finally:
        if not task.done():
            task.cancel()
            try:
                loop.run_until_complete(task)
            except asyncio.CancelledError:
                pass
        loop.close()

if __name__ == "__main__":
    main()