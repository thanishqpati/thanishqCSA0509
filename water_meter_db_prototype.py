"""
Metropolitan Water Supply Board – Smart Meter Database Prototype
Demonstrates:
  - Extendible hashing with separate chaining for ConnectionID
  - Monthly sequential partitions
  - B+-tree style lookup simulation (via sorted dict)
  - Concurrent-safe bill generation and payment posting
"""

from collections import defaultdict
from datetime import datetime, timedelta
import threading
import random
import time

# ---------------------------------------------------------------------------
# 1. Storage Layer
# ---------------------------------------------------------------------------

class HashBucket:
    def __init__(self):
        self.chain = []  # list of (conn_id, partition_key, offset)

class ExtendibleHash:
    """Simple extendible-hash simulation with separate chaining."""
    def __init__(self, global_depth=4):
        self.global_depth = global_depth
        self.directory = [HashBucket() for _ in range(2 ** global_depth)]
        self.split_threshold = 8

    def _hash(self, conn_id: int) -> int:
        return conn_id % (2 ** self.global_depth)

    def insert(self, conn_id: int, partition_key: str, offset: int):
        idx = self._hash(conn_id)
        bucket = self.directory[idx]
        for i, (c, p, o) in enumerate(bucket.chain):
            if c == conn_id:
                bucket.chain[i] = (conn_id, partition_key, offset)
                return
        bucket.chain.append((conn_id, partition_key, offset))
        if len(bucket.chain) > self.split_threshold:
            self._split(idx)

    def lookup(self, conn_id: int):
        idx = self._hash(conn_id)
        for c, p, o in self.directory[idx].chain:
            if c == conn_id:
                return (p, o)
        return None

    def _split(self, idx: int):
        # Very simplified split: just increase global depth once in a while
        if self.global_depth >= 16:
            return
        self.global_depth += 1
        new_dir = []
        for b in self.directory:
            new_dir.append(b)
            new_dir.append(HashBucket())  # naive; real extendible hash is more careful
        self.directory = new_dir

class MonthlyPartition:
    """Ordered sequential file for one (zone, year-month)."""
    def __init__(self, zone: str, year_month: str):
        self.zone = zone
        self.year_month = year_month
        self.records = []  # list of (conn_id, timestamp, litres)

    def append(self, conn_id: int, ts: datetime, litres: float) -> int:
        offset = len(self.records)
        self.records.append((conn_id, ts, litres))
        return offset

class ConsumptionStore:
    def __init__(self):
        self.partitions = {}          # key = "zone|YYYY-MM" -> MonthlyPartition
        self.hash_index = ExtendibleHash()
        self.conn_index = defaultdict(list)  # conn_id -> list of (partition_key, offset)

    def insert_reading(self, conn_id: int, zone: str, ts: datetime, litres: float):
        key = f"{zone}|{ts.strftime('%Y-%m')}"
        if key not in self.partitions:
            self.partitions[key] = MonthlyPartition(zone, ts.strftime('%Y-%m'))
        part = self.partitions[key]
        offset = part.append(conn_id, ts, litres)
        self.hash_index.insert(conn_id, key, offset)
        self.conn_index[conn_id].append((key, offset))

    def get_history(self, conn_id: int, months: int = 6):
        cutoff = datetime.now() - timedelta(days=30 * months)
        result = []
        for key, offset in self.conn_index.get(conn_id, []):
            part = self.partitions[key]
            rec = part.records[offset]
            if rec[1] >= cutoff:
                result.append(rec)
        result.sort(key=lambda r: r[1])
        return result

    def high_consumption(self, zone: str, year_month: str, threshold: float):
        key = f"{zone}|{year_month}"
        part = self.partitions.get(key)
        if not part:
            return []
        return [(c, litres) for c, ts, litres in part.records if litres > threshold]

# ---------------------------------------------------------------------------
# 2. Billing / Payment with concurrency control
# ---------------------------------------------------------------------------

class Bill:
    def __init__(self, bill_id, conn_id, bill_month, amount):
        self.bill_id = bill_id
        self.conn_id = conn_id
        self.bill_month = bill_month
        self.amount = amount
        self.status = "UNPAID"
        self.version = 1

class BillingSystem:
    def __init__(self):
        self.bills = {}          # (conn_id, bill_month) -> Bill
        self.payments = []
        self.lock = threading.RLock()
        self.next_bill_id = 1

    def generate_bill(self, conn_id: int, bill_month: str, amount: float) -> str:
        with self.lock:
            key = (conn_id, bill_month)
            if key in self.bills:
                return "ERROR: Bill already exists"
            bill = Bill(self.next_bill_id, conn_id, bill_month, amount)
            self.next_bill_id += 1
            self.bills[key] = bill
            return f"OK: Bill {bill.bill_id} created for {conn_id}"

    def post_payment(self, conn_id: int, bill_month: str, pay_amount: float) -> str:
        # Optimistic concurrency using version
        key = (conn_id, bill_month)
        with self.lock:
            bill = self.bills.get(key)
            if bill is None:
                return "ERROR: No bill found"
            if bill.status == "PAID":
                return "ERROR: Already paid"
            expected_version = bill.version
            # simulate some work
            time.sleep(0.001)
            if bill.version != expected_version:
                return "ERROR: Concurrent update – retry"
            bill.status = "PAID"
            bill.version += 1
            self.payments.append((bill.bill_id, pay_amount, datetime.now()))
            return f"OK: Payment recorded for bill {bill.bill_id}"

# ---------------------------------------------------------------------------
# 3. Demo / Test harness
# ---------------------------------------------------------------------------

def run_demo():
    print("=" * 60)
    print("Water Supply Board – Database Prototype Demo")
    print("=" * 60)

    store = ConsumptionStore()
    billing = BillingSystem()

    # Generate synthetic data (small scale for demo)
    print("\n[1] Inserting sample hourly readings …")
    zones = ["North", "South", "East", "West"]
    base = datetime(2026, 8, 1)
    for day in range(7):
        for hour in range(24):
            ts = base + timedelta(days=day, hours=hour)
            for i in range(200):  # 200 connections
                conn = 100000 + i
                zone = zones[i % 4]
                litres = random.uniform(5, 80)
                store.insert_reading(conn, zone, ts, litres)
    print(f"    Total partitions : {len(store.partitions)}")
    print(f"    Hash depth       : {store.hash_index.global_depth}")
    print(f"    Sample lookup    : {store.hash_index.lookup(100042)}")

    print("\n[2] History query for connection 100042 (last 6 months) …")
    t0 = time.time()
    hist = store.get_history(100042, months=1)
    t1 = time.time()
    print(f"    Records returned : {len(hist)}")
    print(f"    Elapsed          : {(t1-t0)*1000:.1f} ms")

    print("\n[3] High-consumption scan (North, Aug 2026, >70 L) …")
    t0 = time.time()
    high = store.high_consumption("North", "2026-08", 70.0)
    t1 = time.time()
    print(f"    Suspect connections : {len(high)}")
    print(f"    Elapsed             : {(t1-t0)*1000:.1f} ms")

    print("\n[4] Concurrent bill generation + payment test …")
    def worker(cid):
        msg1 = billing.generate_bill(cid, "2026-08", 450.0)
        msg2 = billing.post_payment(cid, "2026-08", 450.0)
        return msg1, msg2

    threads = []
    results = []
    def run_and_collect(cid):
        results.append(worker(cid))

    for i in range(50):
        t = threading.Thread(target=run_and_collect, args=(200000 + i,))
        threads.append(t)
        t.start()
    for t in threads:
        t.join()

    errors = [r for r in results if "ERROR" in r[0] or "ERROR" in r[1]]
    print(f"    Threads executed  : {len(results)}")
    print(f"    Anomalies         : {len(errors)}")
    print(f"    Successful bills  : {sum(1 for b in billing.bills.values() if b.status == 'PAID')}")

    print("\nDemo completed successfully.")
    print("=" * 60)

if __name__ == "__main__":
    run_demo()
