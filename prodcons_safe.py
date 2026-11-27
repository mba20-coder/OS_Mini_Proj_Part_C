# Part C - Producer-Consumer WITH semaphores and a mutex (safe)
# Run: python prodcons_safe.py
# Output is saved to safe_output.txt

import sys
import threading
import time
import random

sys.stdout = open("safe_output.txt", "w")  # send all output to safe_output.txt

BUFFER_SIZE = 5
ITEMS = 20  # items each thread produces or consumes

buffer = [None] * BUFFER_SIZE  # shared circular buffer
in_index = 0                   # next slot to insert into
out_index = 0                  # next slot to remove from
total_produced = 0
total_consumed = 0

empty = threading.Semaphore(BUFFER_SIZE)  # counts empty slots, starts at 5
full = threading.Semaphore(0)             # counts full slots, starts at 0
lock = threading.Lock()                   # mutex protecting the buffer and indices


def producer(pid):
    global in_index, total_produced
    for i in range(ITEMS):
        item = pid * 100 + i
        time.sleep(random.random() / 10)
        empty.acquire()      # wait for an empty slot
        lock.acquire()       # lock the buffer
        slot = in_index
        buffer[slot] = item
        in_index = (slot + 1) % BUFFER_SIZE
        total_produced += 1
        print(f"Producer {pid} inserted {item} at slot {slot}")
        lock.release()       # unlock the buffer
        full.release()       # signal a full slot


def consumer(cid):
    global out_index, total_consumed
    for i in range(ITEMS):
        time.sleep(random.random() / 10)
        full.acquire()       # wait for a full slot
        lock.acquire()       # lock the buffer
        slot = out_index
        item = buffer[slot]
        buffer[slot] = None
        out_index = (slot + 1) % BUFFER_SIZE
        total_consumed += 1
        print(f"Consumer {cid} removed {item} from slot {slot}")
        lock.release()       # unlock the buffer
        empty.release()      # signal an empty slot


# Create 2 producers and 2 consumers
threads = []
for n in (1, 2):
    threads.append(threading.Thread(target=producer, args=(n,)))
    threads.append(threading.Thread(target=consumer, args=(n,)))

for t in threads:
    t.start()
for t in threads:
    t.join()

print()
print(f"Total produced: {total_produced}")
print(f"Total consumed: {total_consumed}")
