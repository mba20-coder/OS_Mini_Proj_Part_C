# Part C - Producer-Consumer WITH semaphores and a mutex (safe)
# Run: python prodcons_safe.py
# Output is saved to safe_output.txt

import sys
import threading
import time
import random

sys.stdout = open("safe_output.txt", "w")  

BUFFER_SIZE = 5
ITEMS = 20  

buffer = [None] * BUFFER_SIZE  
in_index = 0                   
out_index = 0                  
total_produced = 0
total_consumed = 0

empty = threading.Semaphore(BUFFER_SIZE)  
full = threading.Semaphore(0)             
lock = threading.Lock()                  


def producer(pid):
    global in_index, total_produced
    for i in range(ITEMS):
        item = pid * 100 + i
        time.sleep(random.random() / 10)
        empty.acquire()    
        lock.acquire()    
        slot = in_index
        buffer[slot] = item
        in_index = (slot + 1) % BUFFER_SIZE
        total_produced += 1
        print(f"Producer {pid} inserted {item} at slot {slot}")
        lock.release()
        full.release()


def consumer(cid):
    global out_index, total_consumed
    for i in range(ITEMS):
        time.sleep(random.random() / 10)
        full.acquire()
        lock.acquire()
        slot = out_index
        item = buffer[slot]
        buffer[slot] = None
        out_index = (slot + 1) % BUFFER_SIZE
        total_consumed += 1
        print(f"Consumer {cid} removed {item} from slot {slot}")
        lock.release()
        empty.release()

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
