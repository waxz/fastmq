


```bash
# 1. Build all three targets
cmake -B build
cmake --build build

# 2. Run crashed_node (leaves mutex locked + torn data in /dev/shm/demo_robust_shm)
./build/crashed_node

# 3. Run recovery_read (recovers EOWNERDEAD lock, catches CRC mismatch, refuses torn read)
./build/recovery_read

# 4. Run recovery_write (re-establishes valid invariant + updates CRC32)
./build/recovery_write

# 5. Run recovery_read again (verifies integrity is now OK and reads clean state)
./build/recovery_read

# 6. Run recovery_write with --cleanup to unlink and destroy the segment
./build/recovery_write --cleanup
ls -la /dev/shm   # Confirm /dev/shm/demo_robust_shm is removed

```