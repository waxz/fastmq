# 1. Build all targets
cmake -B build
cmake --build build

# --- SCENARIO A: Crash Mid-Write & Lock-Free Recovery ---
# 2. Run crashed_node (commits Slot #0 & #1, leaves Slot #2 dirty/torn, dies via SIGKILL)
./build/crashed_node

# 3. Run recovery_read (drains Slot #0 & #1 cleanly, flags Slot #2 as torn without blocking)
./build/recovery_read

# 4. Run recovery_write (detects dead writer & dirty Slot #2, overwrites with valid data)
./build/recovery_write

# 5. Run recovery_read again (consumes newly repaired Slot #2, confirms ring is clean)
./build/recovery_read

# --- SCENARIO B: Cleanup & Automatic Segment Recreation ---
# 6. Unlink the segment completely
./build/recovery_write --cleanup
ls -la /dev/shm   # Confirm /dev/shm/demo_lockfree_ring is gone

# 7. Run recovery_write when segment does NOT exist -> automatically recreates & initializes it!
./build/recovery_write
./build/recovery_read
./build/fastmq_node

./build/bench_imu
./build/bench_lidar


# 1. Cross-Process 1000 Hz IMU (Busy-Spin vs Hybrid)
taskset -c 0 ./build/xproc_imu --pub &
taskset -c 1 ./build/xproc_imu --sub
wait

taskset -c 0 ./build/xproc_imu --pub &
taskset -c 1 ./build/xproc_imu --sub --hybrid
wait

# 2. Cross-Process 30 Hz 1.2 MB PointCloud (Hybrid)
taskset -c 2 ./build/xproc_lidar --pub &
taskset -c 3 ./build/xproc_lidar --sub --hybrid
wait