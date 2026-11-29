# Part C - Producer-Consumer WITHOUT synchronization (unsafe)
# Run: python prodcons_unsafe.py
# Output is saved to unsafe_output.txt

import sys
import threading
import time
import random

sys.stdout = open("unsafe_output.txt", "w")

BUFFER_SIZE = 5
ITEMS = 20

buffer = [None] * BUFFER_SIZE
in_index = 0
out_index = 0
produced = []
consumed = []


def producer(pid):
    global in_index
    for i in range(ITEMS):
        item = pid * 100 + i
        slot = in_index
        time.sleep(random.random() / 10)
        buffer[slot] = item
        in_index = (slot + 1) % BUFFER_SIZE
        produced.append(item)
        print(f"Producer {pid} inserted {item} at slot {slot}")


def consumer(cid):
    global out_index
    for i in range(ITEMS):
        slot = out_index
        time.sleep(random.random() / 10)
        item = buffer[slot]
        buffer[slot] = None
        out_index = (slot + 1) % BUFFER_SIZE
        consumed.append(item)
        if item is None:
            print(f"Consumer {cid} read an EMPTY slot {slot}")
        else:
            print(f"Consumer {cid} removed {item} from slot {slot}")

threads = []
for n in (1, 2):
    threads.append(threading.Thread(target=producer, args=(n,)))
    threads.append(threading.Thread(target=consumer, args=(n,)))

for t in threads:
    t.start()
for t in threads:
    t.join()

real_items = [x for x in consumed if x is not None]
lost = [x for x in produced if x not in real_items]
dupes = sorted(set(x for x in real_items if real_items.count(x) > 1))

print()
print(f"Total produced: {len(produced)}")
print(f"Total consumed (real items): {len(real_items)}")
print(f"Empty slots read: {consumed.count(None)}")
print(f"Lost items: {len(lost)} {lost}")
print(f"Duplicated items: {dupes}")
